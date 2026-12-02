FROM apache/superset:6.1.0
USER root
# Trino SQLAlchemy dialect + Postgres driver for Superset's own metadata DB
RUN uv pip install --no-cache --python /app/.venv/bin/python "trino[sqlalchemy]==0.340.0" "psycopg2-binary==2.9.13" "requests>=2.32"
COPY --chown=superset:superset superset_config.py /app/pythonpath/superset_config.py
COPY --chown=superset:superset init.sh /app/lakehouse/init.sh
USER superset
