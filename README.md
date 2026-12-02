# Week 8 – Enterprise Data Lakehouse Lab

**Duration:** 3 hours  
**Team size:** 3–4 students  
**Hardware:** 8 GB RAM per laptop  
**Platform:** Docker Desktop + one lightweight Spark container per team

## What students build

A local, single-node lakehouse using:
- Apache Spark 3.5.6 (local mode) for ingestion and transformation
- Apache Iceberg 1.9.1 for managed analytical tables, snapshots and schema evolution
- Parquet as the columnar data-file format
- A local HadoopCatalog warehouse on the laptop filesystem

This is deliberately a **resource-conscious teaching environment**, not a production deployment. The local warehouse stands in for an object-storage-backed lake. In production, the same architectural concepts are commonly deployed with S3-compatible object storage, a shared catalog, distributed compute, access controls, monitoring and orchestration.

## Quick start (instructor should test before class)

1. Install Docker Desktop and allocate at least 4 GB to Docker; close memory-heavy applications.
2. Extract this ZIP.
3. Open PowerShell/Terminal in the extracted `week8_data_lakehouse_lab` folder.
4. Run:

```powershell
docker compose up -d --build
docker compose exec lakehouse-lab bash
```

5. Inside the container:

```bash
python /workspace/scripts/generate_data.py
bash /workspace/scripts/run_lab.sh
```

6. Run SQL exercises:

```bash
spark-sql \
  --master local[2] \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse \
  -f /workspace/scripts/student_queries.sql
```

If `spark-sql` is not found, use `spark-submit` with the provided `scripts/query_runner.py` or run the SQL through the Spark script:

```bash
spark-submit --master local[2] \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse \
  /workspace/scripts/run_queries.py
```

## Stop and clean up

```bash
docker compose down
```

To remove the local lab data and start over:

```bash
docker compose down
# Delete the ./warehouse and ./data/generated directories from the host.
```

## Troubleshooting

- **First run is slow:** Spark downloads the Iceberg runtime package from Maven Central. Internet access is required on first run.
- **Container exits:** Run `docker compose logs lakehouse-lab`; check Docker Desktop memory allocation.
- **Port conflicts:** This lab exposes no host ports.
- **Out of memory:** Close browsers/IDEs, ensure Docker has 4 GB or more, and keep Spark at `local[2]` with a 2 GB driver heap.
- **PowerShell path:** Run commands from the folder containing `compose.yaml`.
- **Dataset:** `generate_data.py` creates reproducible synthetic data; it contains no real customer information.

## Compatibility note

The package pins Spark 3.5.6 and Iceberg runtime `iceberg-spark-runtime-3.5_2.12:1.9.1` as a matched teaching combination. Do not change only one version. Verify current supported versions before adapting this lab for a future semester.
