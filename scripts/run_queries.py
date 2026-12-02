from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Week8-Student-Queries").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
queries = [
("Q1 - Transactions by status", """SELECT status, COUNT(*) AS total FROM lake.silver.transactions GROUP BY status ORDER BY total DESC"""),
("Q2 - Daily transaction summary", """SELECT transaction_date, currency, COUNT(*) AS txn_count, ROUND(SUM(amount),2) AS total_amount FROM lake.silver.transactions GROUP BY transaction_date,currency ORDER BY transaction_date,currency"""),
("Q3 - City transaction value", """SELECT c.city,t.currency,ROUND(SUM(t.amount),2) AS total_amount FROM lake.silver.transactions t JOIN lake.silver.customers c ON t.customer_id=c.customer_id GROUP BY c.city,t.currency ORDER BY total_amount DESC"""),
("Q4 - Top customers", """SELECT c.customer_id,c.customer_name,c.city,t.currency,ROUND(SUM(t.amount),2) AS total_amount FROM lake.silver.transactions t JOIN lake.silver.customers c ON t.customer_id=c.customer_id GROUP BY c.customer_id,c.customer_name,c.city,t.currency ORDER BY total_amount DESC LIMIT 10"""),
("Q5 - Bronze vs Silver", """SELECT 'bronze_raw' layer,COUNT(*) row_count FROM lake.bronze.transactions_raw UNION ALL SELECT 'silver_clean',COUNT(*) FROM lake.silver.transactions""")
]
for title, query in queries:
    print("\n" + title)
    spark.sql(query).show(30, False)
spark.stop()
