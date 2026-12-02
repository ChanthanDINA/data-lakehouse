# Architecture Notes

```text
CSV transactions ─┐
JSON customers ───┼──> Spark (local[2]) ──> Iceberg HadoopCatalog
CSV products ─────┘                           |
                                              v
                                     Local warehouse directory
                                     ├── Bronze (raw tables)
                                     ├── Silver (clean tables)
                                     └── Gold (aggregates)
                                              |
                                              v
                                       Spark SQL analytics
```

## Why this design for 8 GB laptops?

A multi-service enterprise stack with object storage, catalog, Spark, Trino, Kafka and Airflow would consume too much memory and setup time for a 3-hour class. This lab isolates the central learning outcomes: raw-to-curated data engineering, Iceberg-managed tables, and analytical SQL.

## Production evolution

1. Replace local filesystem storage with S3-compatible object storage.
2. Replace the local HadoopCatalog with a shared catalog such as an Iceberg REST catalog / Polaris deployment.
3. Run Spark on a cluster or managed compute platform.
4. Add Trino for independent SQL query serving.
5. Add Airflow for scheduled orchestration.
6. Add Kafka and streaming ingestion in a separate lab.
7. Add governance, access controls, encryption, lineage, monitoring and data quality gates.
