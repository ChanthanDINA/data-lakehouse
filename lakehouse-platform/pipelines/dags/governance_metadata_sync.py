"""Publish lakehouse metadata to OpenMetadata (data catalog + governance).

  bootstrap  -> teams, glossary, domain, pipeline & storage entities
  ingest     -> source DB, lakehouse tables (Trino), dbt docs/tests/lineage, Superset dashboards
  apply      -> PII classification, tiers, owners, glossary links, data product,
                source->bronze lineage through the Airflow pipeline
  profile    -> column statistics for silver + gold (PII read through Trino masks)

Triggered at the end of every `lakehouse_daily` run; can also be run on its own.
"""
from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

GOV = "/opt/venvs/om/bin/python /opt/lakehouse/governance/governance.py"

with DAG(
    dag_id="governance_metadata_sync",
    description="Catalog, classify, link and profile lakehouse assets in OpenMetadata",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-governance", "retries": 1, "retry_delay": pendulum.duration(minutes=1)},
    tags=["governance", "openmetadata", "lineage"],
    doc_md=__doc__,
) as dag:
    wait_for_catalog = BashOperator(
        task_id="wait_for_openmetadata",
        bash_command="until curl -fs http://openmetadata-server:8585/api/v1/system/version >/dev/null; "
                     "do echo 'waiting for OpenMetadata...'; sleep 15; done",
        execution_timeout=pendulum.duration(minutes=30),
    )
    bootstrap = BashOperator(task_id="bootstrap_governance_model", bash_command=f"{GOV} bootstrap")
    ingest_source = BashOperator(task_id="catalog_corebank_source", bash_command=f"{GOV} ingest corebank_postgres")
    ingest_lake = BashOperator(task_id="catalog_lakehouse_tables", bash_command=f"{GOV} ingest lakehouse_trino")
    ingest_dbt = BashOperator(task_id="catalog_dbt_models_tests_lineage", bash_command=f"{GOV} ingest dbt")
    ingest_bi = BashOperator(task_id="catalog_superset_dashboards", bash_command=f"{GOV} ingest superset")
    apply = BashOperator(task_id="apply_classification_ownership_lineage", bash_command=f"{GOV} apply")
    profile = BashOperator(task_id="profile_silver_gold", bash_command=f"{GOV} ingest profiler")

    wait_for_catalog >> bootstrap >> [ingest_source, ingest_lake]
    ingest_lake >> ingest_dbt >> ingest_bi
    [ingest_source, ingest_bi] >> apply >> profile
