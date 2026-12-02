# Instructor Runbook – Week 8 Data Lakehouse
## Three-hour delivery plan

### Class constraints
- 3 hours total.
- Teams of 3–4.
- One laptop per team, 8 GB RAM.
- Recommended: pre-pull/build the container and pre-download Spark's Iceberg package before class.

### Teaching position

This is a deliberately small, single-node implementation for teaching. It demonstrates the lakehouse pattern, not a production-ready distributed deployment. The data lake folder is local filesystem storage, not S3 object storage. The catalog is a local HadoopCatalog. Spark runs in local mode. Trino, Airflow, Kafka, access-control services and a remote object store are excluded to protect the 8 GB memory budget and the 3-hour learning objective.

### Before class (30–45 minutes, instructor preparation)

1. Test on a representative 8 GB laptop.
2. Install Docker Desktop and ensure Docker has at least 4 GB memory available.
3. Build the image: `docker compose build`.
4. Start once, generate data, and run `bash /workspace/scripts/run_lab.sh`.
5. Confirm expected counts: Bronze transactions = 1,205; Silver transactions = 1,200; customers = 80.
6. Keep a known-good copy of the generated `warehouse` directory as a fallback.
7. Ask teams to nominate one laptop as the execution host.

### Three-hour agenda

| Time | Segment | Instructor action |
|---|---|---|
| 00:00–00:10 | Briefing | Explain business scenario, roles and target architecture |
| 00:10–00:30 | Environment | Help teams start Docker and generate data |
| 00:30–01:15 | Build | Teams run Spark + Iceberg pipeline |
| 01:15–01:25 | Break / checkpoint | Confirm row counts and resolve blockers |
| 01:25–02:00 | Analytics | Teams run SQL questions and interpret results |
| 02:00–02:25 | Iceberg metadata | Inspect snapshots/history/files |
| 02:25–02:50 | Team demos | 2-minute demo per team; adapt to class size |
| 02:50–03:00 | Wrap-up | Connect lab to production architecture and collect evidence |

### Instructor explanation

- **Bronze:** raw source data is retained with minimal changes.
- **Silver:** data is standardized, typed, validated and deduplicated.
- **Gold:** business-oriented aggregates support reporting and analysis.
- **Parquet:** columnar file format used for efficient analytical storage.
- **Iceberg:** table format that tracks schemas, manifests, snapshots and table metadata.
- **Spark:** distributed processing engine; here it runs in local mode.
- **Catalog:** resolves table names to table metadata and storage locations.

### Expected checkpoints

| Checkpoint | Expected |
|---|---:|
| Generated transaction rows | 1,205 |
| Bronze transaction rows | 1,205 |
| Silver transaction rows | 1,200 |
| Customer rows | 80 |
| Product rows | 4 |
| Duplicate transaction IDs removed | 5 |

### Answer guide

1. **Most frequent status:** the generated data is random but weighted toward SUCCESS (three of five choices), so SUCCESS should normally be the largest category. Exact counts are reproducible with the fixed seed.
2. **Highest-value city:** results are generated deterministically. Students should group by both city and currency; never combine KHR and USD without an explicit conversion policy.
3. **Bronze vs Silver:** five duplicated transaction rows are present in the source; Silver drops duplicate transaction IDs and filters invalid records.
4. **Useful Gold table:** daily summary supports operational trend reporting; city summary supports geographic performance comparisons.
5. **Enterprise additions:** S3-compatible object storage, shared REST catalog, distributed Spark, Trino, orchestration (Airflow), data quality checks, lineage/catalog, IAM/RBAC, secrets, encryption, monitoring, CI/CD, backup and lifecycle management.

### Assessment rubric (100 points)

| Criterion | Marks | Evidence |
|---|---:|---|
| Environment and reproducibility | 10 | Compose runs; team can explain setup |
| Ingestion and Bronze | 15 | CSV/JSON inputs and Bronze tables |
| Spark transformation | 20 | Type casting, standardization, validation, deduplication |
| Iceberg tables | 20 | Silver/Gold tables and metadata inspection |
| Analytics | 20 | Correct SQL and interpretation; currency handled correctly |
| Communication | 15 | Architecture explanation, evidence and team demo |

### Common troubleshooting

- **Maven download failure:** check internet access; pre-run once before class. If class network blocks Maven Central, use a prepared image/cache or distribute a tested offline image.
- **Docker memory pressure:** use one laptop per team, `local[2]`, 2 GB driver heap, and 4 GB container limit. Close IDEs and browser tabs.
- **Build takes too long:** instructor provides a prebuilt warehouse as a fallback, but students must still explain the pipeline and query tables.
- **Iceberg class not found:** verify the package coordinate exactly matches Spark 3.5 / Scala 2.12.
- **Port conflicts:** none expected; no host ports are published.

### Scope boundary

Do not attempt to add Kafka, Trino, Airflow, MinIO/SeaweedFS or a dashboard during this 3-hour session. Present them as next-stage architecture components. A second lab can extend the same data model to S3-compatible storage, Trino and orchestration.
