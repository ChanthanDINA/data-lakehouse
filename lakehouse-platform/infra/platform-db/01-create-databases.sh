#!/bin/bash
# Creates one database + owner role per platform service.
# Runs once, on the first start of an empty platform-db volume.
set -euo pipefail

create_db() {
  local db="$1" user="$2"
  echo "creating database ${db} owned by ${user}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<-SQL
    CREATE ROLE ${user} LOGIN PASSWORD '${PLATFORM_DB_PASSWORD}';
    CREATE DATABASE ${db} OWNER ${user};
    REVOKE ALL ON DATABASE ${db} FROM PUBLIC;
SQL
}

create_db nessie          nessie
create_db airflow         airflow
create_db superset        superset
create_db openmetadata_db openmetadata_user
