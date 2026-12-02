#!/bin/sh
# Idempotent object-storage bootstrap: buckets, versioning, service identities, policies.
set -eu
mc alias set lake http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

# Buckets ---------------------------------------------------------------------
mc mb --ignore-existing lake/landing      # raw files as delivered by upstream systems
mc mb --ignore-existing lake/lakehouse    # Iceberg warehouse (bronze/silver/gold)
mc version enable lake/landing            # immutable history of delivered files

# Least-privilege policies ------------------------------------------------------
mc admin policy create lake lakehouse-ingest         /policies/policy-ingest.json
mc admin policy create lake lakehouse-warehouse-rw   /policies/policy-warehouse-rw.json
mc admin policy create lake lakehouse-landing-writer /policies/policy-landing-writer.json

add_user() {  # user secret policy
  mc admin user add lake "$1" "$2" >/dev/null
  mc admin policy attach lake "$3" --user "$1" >/dev/null 2>&1 || true
  echo "identity $1 -> policy $3"
}
add_user "$S3_INGEST_ACCESS_KEY"  "$S3_INGEST_SECRET_KEY"  lakehouse-ingest
add_user "$S3_TRINO_ACCESS_KEY"   "$S3_TRINO_SECRET_KEY"   lakehouse-warehouse-rw
add_user "$S3_CATALOG_ACCESS_KEY" "$S3_CATALOG_SECRET_KEY" lakehouse-warehouse-rw
# The upstream "file drop" (simulated by Airflow) can only write into landing
add_user "$S3_FILEDROP_ACCESS_KEY" "$S3_FILEDROP_SECRET_KEY" lakehouse-landing-writer

# Seed the first file deliveries ----------------------------------------------
mc cp --recursive /seed/fx_rates/ lake/landing/fx_rates/
echo "object storage ready"
