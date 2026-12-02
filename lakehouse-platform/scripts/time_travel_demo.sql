-- Iceberg + Nessie features to try in Trino (as admin or svc_dbt):
--   docker compose exec trino trino --server https://trino:8443 --truststore-path /certs/ca.pem --user admin --password

-- 1. Every ingestion batch is an Iceberg snapshot
SELECT snapshot_id, operation, committed_at, summary['added-records'] AS added
FROM lakehouse.bronze."transactions$snapshots" ORDER BY committed_at;

-- 2. Time travel: the ledger as it was before the latest batch
SELECT count(*) FROM lakehouse.bronze.transactions
FOR VERSION AS OF <first_snapshot_id_from_query_1>;

-- 3. Per-file and per-partition metadata (used for pruning)
SELECT partition, record_count, file_count FROM lakehouse.bronze."transactions$partitions";

-- 4. Customer history kept in bronze (one snapshot row per batch)
SELECT customer_id, segment, updated_at, _batch_id
FROM lakehouse.bronze.customers WHERE customer_id = 'C0001' ORDER BY _ingested_at;

-- 5. Federated query: compare the live source with the lakehouse (admins only)
SELECT (SELECT count(*) FROM corebank.core.transactions)       AS source_rows,
       (SELECT count(*) FROM lakehouse.bronze.transactions)    AS bronze_rows;

-- 6. Table maintenance (run periodically in production)
ALTER TABLE lakehouse.bronze.transactions EXECUTE optimize;
ALTER TABLE lakehouse.bronze.transactions EXECUTE expire_snapshots(retention_threshold => '7d');
