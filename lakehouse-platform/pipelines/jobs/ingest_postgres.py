"""Ingest the core-banking OLTP database into the BRONZE layer.

* transactions : incremental, high-water mark on transaction_id (append-only ledger)
* customers    : full snapshot per run, appended with a batch id (keeps history;
                 silver picks the latest version of every customer)
* products     : full snapshot per run, same as customers

Bronze keeps source values exactly as delivered (no cleaning) plus audit columns,
so every downstream number can be traced back to a batch and a source row.
"""
import os

from pyspark.sql import functions as F

from common import batch_id, emit_metrics, spark_session, table_exists

JDBC_URL = os.environ.get("SOURCE_JDBC_URL", "jdbc:postgresql://source-db:5432/corebank")
JDBC_USER = os.environ.get("SOURCE_DB_READER_USER", "lakehouse_reader")
JDBC_PASSWORD = os.environ["SOURCE_DB_READER_PASSWORD"]

AUDIT_COLUMNS = """
    _batch_id        STRING    COMMENT 'Airflow run that loaded the row',
    _ingested_at     TIMESTAMP COMMENT 'UTC time the row landed in the lakehouse',
    _source_system   STRING    COMMENT 'Upstream system of record'
"""

DDL = {
    "customers": f"""
        CREATE TABLE IF NOT EXISTS lakehouse.bronze.customers (
            customer_id       STRING    COMMENT 'Customer business key',
            full_name         STRING    COMMENT 'PII - customer full name',
            email             STRING    COMMENT 'PII - e-mail address',
            phone             STRING    COMMENT 'PII - mobile number',
            national_id       STRING    COMMENT 'PII - national identity number',
            date_of_birth     DATE      COMMENT 'PII - date of birth',
            city              STRING    COMMENT 'Home city as captured at onboarding',
            segment           STRING    COMMENT 'Customer segment (MASS, AFFLUENT, SME)',
            registration_date DATE      COMMENT 'Date the customer opened the relationship',
            updated_at        TIMESTAMP COMMENT 'Last update time in the source system',
            {AUDIT_COLUMNS})
        USING iceberg
        PARTITIONED BY (days(_ingested_at))
        COMMENT 'Raw customer snapshots from corebank.core.customers'
        TBLPROPERTIES ('format-version'='2', 'write.metadata.delete-after-commit.enabled'='true')
    """,
    "products": f"""
        CREATE TABLE IF NOT EXISTS lakehouse.bronze.products (
            product_id        STRING        COMMENT 'Product business key',
            product_name      STRING        COMMENT 'Product display name',
            product_category  STRING        COMMENT 'TRANSFER, PAYMENT or CASH',
            fee_rate          DECIMAL(6,4)  COMMENT 'Fee charged as a fraction of the amount',
            updated_at        TIMESTAMP     COMMENT 'Last update time in the source system',
            {AUDIT_COLUMNS})
        USING iceberg
        COMMENT 'Raw product snapshots from corebank.core.products'
        TBLPROPERTIES ('format-version'='2', 'write.metadata.delete-after-commit.enabled'='true')
    """,
    "transactions": f"""
        CREATE TABLE IF NOT EXISTS lakehouse.bronze.transactions (
            transaction_id  BIGINT        COMMENT 'Source surrogate key (monotonic) - used as ingestion watermark',
            txn_ref         STRING        COMMENT 'Business reference of the transaction',
            customer_id     STRING        COMMENT 'Customer business key (not validated in source)',
            product_id      STRING        COMMENT 'Product business key',
            amount          DECIMAL(14,2) COMMENT 'Amount in the original currency, as delivered',
            currency        STRING        COMMENT 'ISO currency code, as delivered (unclean)',
            channel         STRING        COMMENT 'MOBILE, WEB, ATM or BRANCH, as delivered',
            status          STRING        COMMENT 'SUCCESS, FAILED or PENDING, as delivered',
            transaction_ts  TIMESTAMP     COMMENT 'When the transaction happened (UTC)',
            created_at      TIMESTAMP     COMMENT 'When the row was written in the source',
            {AUDIT_COLUMNS})
        USING iceberg
        PARTITIONED BY (months(transaction_ts))
        COMMENT 'Raw transaction ledger from corebank.core.transactions (incremental)'
        TBLPROPERTIES ('format-version'='2', 'write.metadata.delete-after-commit.enabled'='true')
    """,
}


def read_source(spark, query: str):
    return (spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("user", JDBC_USER)
            .option("password", JDBC_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .option("query", query)
            .option("fetchsize", 10000)
            .load())


def add_audit(df, run_id):
    return (df.withColumn("_batch_id", F.lit(run_id))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_system", F.lit("corebank")))


def main():
    spark = spark_session("ingest_postgres_to_bronze")
    run_id = batch_id()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    for ddl in DDL.values():
        spark.sql(ddl)

    metrics = {"batch_id": run_id}

    # --- snapshot tables ------------------------------------------------------
    for table, cols in {
        "customers": "customer_id, full_name, email, phone, national_id, date_of_birth, city, "
                     "segment, registration_date, updated_at",
        "products": "product_id, product_name, product_category, fee_rate, updated_at",
    }.items():
        df = add_audit(read_source(spark, f"SELECT {cols} FROM core.{table}"), run_id)
        df.writeTo(f"lakehouse.bronze.{table}").append()
        metrics[f"{table}_rows"] = spark.table(f"lakehouse.bronze.{table}") \
            .where(F.col("_batch_id") == run_id).count()

    # --- incremental ledger ---------------------------------------------------
    target = "lakehouse.bronze.transactions"
    watermark = spark.table(target).agg(F.max("transaction_id")).first()[0] or 0
    df = read_source(spark, f"""
        SELECT transaction_id, txn_ref, customer_id, product_id, amount, currency, channel,
               status, transaction_ts, created_at
        FROM core.transactions
        WHERE transaction_id > {int(watermark)}
    """)
    add_audit(df, run_id).writeTo(target).append()
    new_rows = spark.table(target).where(F.col("_batch_id") == run_id).count()
    metrics.update(transactions_watermark_before=watermark, transactions_new_rows=new_rows)

    emit_metrics(**metrics)
    spark.stop()


if __name__ == "__main__":
    main()
