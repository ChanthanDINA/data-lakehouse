-- Run with spark-sql after completing the build.
-- Q1: Count transactions by status.
SELECT status, COUNT(*) AS total
FROM lake.silver.transactions
GROUP BY status ORDER BY total DESC;

-- Q2: Daily transaction count and value by currency.
SELECT transaction_date, currency, COUNT(*) AS txn_count,
       ROUND(SUM(amount), 2) AS total_amount
FROM lake.silver.transactions
GROUP BY transaction_date, currency
ORDER BY transaction_date, currency;

-- Q3: Which city has the largest transaction value?
SELECT c.city, t.currency, ROUND(SUM(t.amount), 2) AS total_amount
FROM lake.silver.transactions t
JOIN lake.silver.customers c ON t.customer_id = c.customer_id
GROUP BY c.city, t.currency
ORDER BY total_amount DESC;

-- Q4: Top 10 customers by total transaction value.
SELECT c.customer_id, c.customer_name, c.city, t.currency,
       ROUND(SUM(t.amount), 2) AS total_amount
FROM lake.silver.transactions t
JOIN lake.silver.customers c ON t.customer_id = c.customer_id
GROUP BY c.customer_id, c.customer_name, c.city, t.currency
ORDER BY total_amount DESC
LIMIT 10;

-- Q5: Compare raw and deduplicated row counts.
SELECT 'bronze_raw' AS layer, COUNT(*) AS row_count FROM lake.bronze.transactions_raw
UNION ALL
SELECT 'silver_clean' AS layer, COUNT(*) AS row_count FROM lake.silver.transactions;
