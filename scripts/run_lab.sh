#!/usr/bin/env bash
set -euo pipefail

COMMON=(--master "local[2]"
  --driver-memory 2g
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.1
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog
  --conf spark.sql.catalog.lake.type=hadoop
  --conf spark.sql.catalog.lake.warehouse=file:///workspace/warehouse)

spark-submit "${COMMON[@]}" /workspace/scripts/build_lakehouse.py
