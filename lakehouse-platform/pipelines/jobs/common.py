"""Shared helpers for Spark ingestion jobs (run through Spark Connect)."""
import datetime as dt
import json
import os
import uuid

from pyspark.sql import SparkSession


def spark_session(app_name: str) -> SparkSession:
    remote = os.environ.get("SPARK_REMOTE", "sc://spark:15002")
    spark = SparkSession.builder.remote(remote).appName(app_name).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def batch_id() -> str:
    """Airflow passes its run id; fall back to a timestamped uuid for ad-hoc runs."""
    return os.environ.get("BATCH_ID") or f"manual__{dt.datetime.utcnow():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


def table_exists(spark: SparkSession, fqn: str) -> bool:
    return spark.catalog.tableExists(fqn)


def emit_metrics(**metrics) -> None:
    """Print one JSON line that Airflow keeps as the task's XCom/return value."""
    print("METRICS " + json.dumps(metrics, default=str))
