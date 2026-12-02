"""Ingest file deliveries from the object-storage LANDING zone into BRONZE.

Upstream partners drop CSV files in s3://landing/fx_rates/. Each run loads only
files that are not yet in bronze (file-level idempotency via _source_file), so
re-running the task never duplicates data.
"""
from pyspark.sql import functions as F

from common import batch_id, emit_metrics, spark_session

LANDING_PATH = "s3a://landing/fx_rates/"
TARGET = "lakehouse.bronze.fx_rates"


def main():
    spark = spark_session("ingest_landing_files_to_bronze")
    run_id = batch_id()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET} (
            rate_date      STRING    COMMENT 'Rate date as delivered (yyyy-MM-dd)',
            currency       STRING    COMMENT 'ISO currency code',
            usd_per_unit   STRING    COMMENT 'USD value of one unit of the currency, as delivered',
            source         STRING    COMMENT 'Feed identifier supplied in the file',
            _source_file   STRING    COMMENT 'Object-storage path of the delivered file',
            _batch_id      STRING    COMMENT 'Airflow run that loaded the row',
            _ingested_at   TIMESTAMP COMMENT 'UTC time the row landed in the lakehouse'
        )
        USING iceberg
        COMMENT 'Daily FX reference rates delivered as CSV files to the landing bucket'
        TBLPROPERTIES ('format-version'='2')
    """)

    # Everything is read as string in bronze: typing happens in silver.
    delivered = (spark.read.option("header", True).option("inferSchema", False)
                 .csv(LANDING_PATH)
                 .select("rate_date", "currency", "usd_per_unit", "source",
                         F.col("_metadata.file_path").alias("_source_file")))

    already_loaded = spark.table(TARGET).select("_source_file").distinct()
    new_rows = (delivered.join(already_loaded, "_source_file", "left_anti")
                .withColumn("_batch_id", F.lit(run_id))
                .withColumn("_ingested_at", F.current_timestamp()))

    new_rows.writeTo(TARGET).append()
    loaded = spark.table(TARGET).where(F.col("_batch_id") == run_id)
    emit_metrics(batch_id=run_id,
                 new_files=[r[0] for r in loaded.select("_source_file").distinct().collect()],
                 new_rows=loaded.count())
    spark.stop()


if __name__ == "__main__":
    main()
