# Airflow 3 orchestrator. Each tool family gets its own virtualenv so their
# dependency trees never fight with Airflow's own pinned constraints:
#   /opt/venvs/spark  -> pyspark-client (Spark Connect, no JVM needed)
#   /opt/venvs/dbt    -> dbt-core + dbt-trino
#   /opt/venvs/om     -> openmetadata-ingestion (catalog, lineage, profiler)
FROM apache/airflow:3.4.0-python3.12

ARG PYSPARK_CLIENT_VERSION=4.1.4
ARG DBT_CORE_VERSION=1.12.8
ARG DBT_TRINO_VERSION=1.12.0
ARG OM_INGESTION_VERSION=2.1.1.0

USER root
RUN mkdir -p /opt/venvs /opt/lakehouse && chown -R airflow:0 /opt/venvs /opt/lakehouse
USER airflow

RUN python -m venv /opt/venvs/spark \
 && /opt/venvs/spark/bin/pip install --no-cache-dir "pyspark-client==${PYSPARK_CLIENT_VERSION}"

RUN python -m venv /opt/venvs/dbt \
 && /opt/venvs/dbt/bin/pip install --no-cache-dir "dbt-core==${DBT_CORE_VERSION}" "dbt-trino==${DBT_TRINO_VERSION}"

RUN python -m venv /opt/venvs/om \
 && /opt/venvs/om/bin/pip install --no-cache-dir \
      "openmetadata-ingestion[trino,postgres,dbt]==${OM_INGESTION_VERSION}"

ENV PATH="${PATH}:/opt/venvs/dbt/bin"
