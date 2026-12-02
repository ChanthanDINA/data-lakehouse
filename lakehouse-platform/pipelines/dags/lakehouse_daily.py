"""End-to-end lakehouse pipeline.

    ingest (Spark Connect)          transform + test (dbt on Trino)         publish
  ┌──────────────────────┐   ┌──────────────────────────────────────┐   ┌──────────────┐
  │ postgres -> bronze   │──▶│ silver (+quarantine) ─▶ gold ─▶ docs │──▶│ dashboards + │
  │ landing  -> bronze   │   │   dbt build = run models + run tests │   │ governance   │
  └──────────────────────┘   └──────────────────────────────────────┘   └──────────────┘

A failing dbt test stops the run before gold is rebuilt, so dashboards never
show data that broke a quality rule (a simple write-audit-publish gate).
"""
from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, TaskGroup

JOBS = "/opt/lakehouse/jobs"
DBT = "cd /opt/lakehouse/dbt && /opt/venvs/dbt/bin/dbt"
ARTIFACTS = "/opt/lakehouse/dbt-artifacts"
DBT_FLAGS = f"--profiles-dir /opt/lakehouse/dbt --target-path {ARTIFACTS} --log-path /tmp/dbt-logs"
DOCS_FLAGS = f"--profiles-dir /opt/lakehouse/dbt --target-path {ARTIFACTS}/docs --log-path /tmp/dbt-logs"

default_args = {
    "owner": "data-platform-team",
    "retries": 1,
    "retry_delay": pendulum.duration(minutes=2),
}

with DAG(
    dag_id="lakehouse_daily",
    description="Ingest sources to bronze, build silver/gold with dbt, publish metadata",
    schedule="0 1 * * *",            # 01:00 UTC = 08:00 Phnom Penh
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "bronze", "silver", "gold"],
    doc_md=__doc__,
) as dag:

    with TaskGroup("ingest_bronze", tooltip="Spark Connect jobs writing Iceberg bronze tables"):
        spark_env = {"BATCH_ID": "{{ run_id }}"}
        ingest_postgres = BashOperator(
            task_id="corebank_postgres_to_bronze",
            bash_command=f"cd {JOBS} && /opt/venvs/spark/bin/python ingest_postgres.py",
            env=spark_env, append_env=True,
        )
        ingest_files = BashOperator(
            task_id="landing_files_to_bronze",
            bash_command=f"cd {JOBS} && /opt/venvs/spark/bin/python ingest_landing_files.py",
            env=spark_env, append_env=True,
        )

    with TaskGroup("transform", tooltip="dbt on Trino: models + data tests"):
        source_freshness = BashOperator(
            task_id="check_source_freshness",
            bash_command=f"{DBT} source freshness {DBT_FLAGS}",
        )
        # "cautious": only run tests whose parents are all selected, so cross-layer
        # reconciliation tests wait for the full test step instead of running early
        build_silver = BashOperator(
            task_id="dbt_build_silver",
            bash_command=f"{DBT} build --select tag:silver tag:quarantine --indirect-selection cautious {DBT_FLAGS}",
        )
        build_gold = BashOperator(
            task_id="dbt_build_gold",
            bash_command=f"{DBT} build --select tag:gold --indirect-selection cautious {DBT_FLAGS}",
        )
        # Full test suite incl. reconciliation controls; its run_results.json is
        # what OpenMetadata reads to show test outcomes next to each table.
        quality_gate = BashOperator(
            task_id="data_quality_and_reconciliation_tests",
            bash_command=f"{DBT} test {DBT_FLAGS}",
        )
        # Separate target path so docs generation does not overwrite the test results
        docs = BashOperator(
            task_id="dbt_docs_generate",
            bash_command=f"{DBT} docs generate {DOCS_FLAGS}",
        )
        source_freshness >> build_silver >> build_gold >> quality_gate >> docs

    # Superset connection, datasets, charts and dashboard - created as code, idempotent
    publish_dashboards = BashOperator(
        task_id="publish_dashboards",
        bash_command="python /opt/lakehouse/bi/superset_provision.py",
    )

    publish_metadata = TriggerDagRunOperator(
        task_id="publish_metadata_to_catalog",
        trigger_dag_id="governance_metadata_sync",
        wait_for_completion=False,
    )

    [ingest_postgres, ingest_files] >> source_freshness
    docs >> publish_dashboards >> publish_metadata
