#!/bin/bash
# One-shot: migrate Superset's metadata DB, create the admin, sync default roles.
set -euo pipefail
superset db upgrade
superset fab create-admin \
  --username "$SUPERSET_ADMIN_USER" --password "$SUPERSET_ADMIN_PASSWORD" \
  --firstname Platform --lastname Admin --email admin@lakehouse.local || true
superset init
echo "superset metadata ready"
