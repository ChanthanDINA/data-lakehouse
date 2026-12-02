from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, trim, upper, when, count, sum as _sum, round as _round

spark = SparkSession.builder.appName("Week8-Lakehouse-Build").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

base = "/workspace/data/generated"
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

# Read source data as received (CSV and newline-delimited JSON).
tx_raw = spark.read.option("header", True).csv(f"{base}/transactions.csv")
customers_raw = spark.read.json(f"{base}/customers.json")
products_raw = spark.read.option("header", True).csv(f"{base}/products.csv")

# Bronze tables preserve source-level values with minimal type conversion.
tx_raw.writeTo("lake.bronze.transactions_raw").using("iceberg").createOrReplace()
customers_raw.writeTo("lake.bronze.customers_raw").using("iceberg").createOrReplace()
products_raw.writeTo("lake.bronze.products_raw").using("iceberg").createOrReplace()

# Silver: standardize strings, cast types, reject invalid rows and deduplicate.
tx = (tx_raw
      .select(
          trim(col("transaction_id")).alias("transaction_id"),
          trim(col("customer_id")).alias("customer_id"),
          trim(col("product_id")).alias("product_id"),
          col("amount").cast("double").alias("amount"),
          upper(trim(col("currency"))).alias("currency"),
          to_date(col("transaction_date")).alias("transaction_date"),
          upper(trim(col("status"))).alias("status")
      )
      .filter(col("transaction_id").isNotNull())
      .filter(col("customer_id").isNotNull())
      .filter(col("amount").isNotNull() & (col("amount") > 0))
      .filter(col("transaction_date").isNotNull())
      .dropDuplicates(["transaction_id"]))

customers = (customers_raw
             .select("customer_id", "customer_name", "city",
                     to_date("registration_date").alias("registration_date"))
             .dropDuplicates(["customer_id"]))

products = products_raw.select("product_id", "product_name", "product_category").dropDuplicates(["product_id"])

tx.createOrReplaceTempView("clean_transactions")
customers.createOrReplaceTempView("clean_customers")
products.createOrReplaceTempView("clean_products")

spark.sql("""
CREATE OR REPLACE TABLE lake.silver.transactions
USING iceberg
PARTITIONED BY (days(transaction_date))
AS SELECT * FROM clean_transactions
""")
spark.sql("""
CREATE OR REPLACE TABLE lake.silver.customers
USING iceberg
AS SELECT * FROM clean_customers
""")
spark.sql("""
CREATE OR REPLACE TABLE lake.silver.products
USING iceberg
AS SELECT * FROM clean_products
""")

# Gold: curated daily and city-level transaction performance.
spark.sql("""
CREATE OR REPLACE TABLE lake.gold.daily_transaction_summary
USING iceberg
AS
SELECT transaction_date, currency,
       COUNT(*) AS transaction_count,
       ROUND(SUM(amount), 2) AS total_amount,
       SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_count,
       SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_count
FROM lake.silver.transactions
GROUP BY transaction_date, currency
""")

spark.sql("""
CREATE OR REPLACE TABLE lake.gold.city_transaction_summary
USING iceberg
AS
SELECT c.city, t.currency,
       COUNT(*) AS transaction_count,
       ROUND(SUM(t.amount), 2) AS total_amount
FROM lake.silver.transactions t
JOIN lake.silver.customers c ON t.customer_id = c.customer_id
GROUP BY c.city, t.currency
""")

print("\n=== Row counts ===")
for table in ["lake.bronze.transactions_raw", "lake.silver.transactions",
              "lake.silver.customers", "lake.gold.daily_transaction_summary",
              "lake.gold.city_transaction_summary"]:
    print(table, spark.table(table).count())

print("\n=== Gold daily summary ===")
spark.table("lake.gold.daily_transaction_summary").orderBy("transaction_date").show(40, False)

spark.stop()
