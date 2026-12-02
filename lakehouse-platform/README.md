# Open-Source Data Lakehouse Platform

An end-to-end lakehouse built only from open-source components. It covers ingestion,
object storage, open table format, a versioned catalog, SQL serving, BI, and
governance (catalog, classification, lineage, data quality and access control).
Everything runs on one machine with `docker compose`.

```
 corebank Postgres ─┐   Spark 4 (Connect)    Iceberg tables on MinIO, catalogued by Nessie      Trino ──▶ Superset
 landing/*.csv ─────┴──▶  ingest  ──▶  bronze ──dbt──▶ silver (+quarantine) ──dbt──▶ gold ──▶  (TLS, authn,   dashboards
 (MinIO bucket)                                                                                 masks, RLS)
                        └──────────── orchestrated by Airflow 3 ────────────┘        catalogued, tagged, profiled
                                                                                     and lineage-traced in OpenMetadata
```

| Layer | Tool | Version |
|---|---|---|
| Object storage | MinIO-compatible server ("silo" community build) | RELEASE.2026-11-12 |
| Table format | Apache Iceberg (Parquet) | 1.12.0 |
| Catalog | Project Nessie (Iceberg REST, git-like commits) | 0.110.1 |
| Ingestion compute | Apache Spark (Spark Connect server) | 4.1.4 |
| Transformation + data tests | dbt-core + dbt-trino | 1.12 |
| SQL engine / access control | Trino | 484 |
| Orchestration | Apache Airflow | 3.4.0 |
| Visualisation | Apache Superset | 6.1.0 |
| Catalog, glossary, lineage, profiling | OpenMetadata (+ Elasticsearch) | 2.1.1 |
| Metadata DB / source system | PostgreSQL | 17 |

Design rationale, data flow, the security model and the path to production are in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## Quick start

**Requirements:** Docker Desktop with ~12 GB of RAM allocated to Docker (the stack
uses about 10.5 GB at steady state), ~15 GB of disk, and internet access for the first build.

```powershell
cd lakehouse-platform
Copy-Item .env.example .env          # then change the passwords in .env
docker compose up -d --build         # first build: 20-40 min (images + Python envs)
```

That is all. Once the containers are healthy (OpenMetadata takes the longest, ~5 min):

1. Airflow schedules **`lakehouse_daily`** straight away:
   ingest → silver/quarantine → gold → tests → docs → dashboards.
2. Its last task triggers **`governance_metadata_sync`**:
   catalog → dbt lineage & tests → Superset lineage → PII tags/owners/glossary → profiling.
3. About 10 minutes after the containers are healthy, the dashboard and the catalog are populated.

To watch it happen, open Airflow and look at the two DAG runs.

### URLs and logins (all bound to 127.0.0.1)

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:18080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Superset dashboard | http://localhost:18088/superset/dashboard/retail-banking/ | `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD` |
| OpenMetadata | http://localhost:18585 | `admin@open-metadata.org` / `admin` (change after first login) |
| Trino (HTTPS) | https://localhost:18443 | users below, CA cert = `certs` volume `ca.pem` |
| MinIO console | http://localhost:19001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Nessie API | http://localhost:19120/api/v2/trees | no auth (internal network only) |
| Spark UI | http://localhost:14040 | - |
| Source Postgres | localhost:15432, db `corebank` | `SOURCE_DB_USER` / `SOURCE_DB_PASSWORD` |

Trino users (passwords in `.env`):

| User | Group | Can see |
|---|---|---|
| `admin` | platform_admins | everything, incl. federated `corebank` source |
| `svc_dbt` | data_engineers | all lakehouse layers, raw PII; writes silver/gold |
| `analyst` | analysts | silver + gold, PII **masked**; no bronze or quarantine |
| `svc_superset` | bi_tools | gold only, names masked |
| `pp_branch_manager` | branch_managers | 3 gold tables, **rows filtered to Phnom Penh** |
| `svc_openmetadata` | metadata_crawlers | all layers read-only, PII masked so profiles never leak it |

---

## Walkthrough: try each capability

**1. Simulate a new business day, then re-run the pipeline (incremental ingestion)**

In Airflow, trigger `simulate_source_activity`. It inserts about 150 transactions,
2 bad rows, 2 new customers and 3 profile changes into Postgres, and drops a new
FX file into the landing bucket. Then trigger `lakehouse_daily`. Only the new rows
are ingested (watermark), the bad rows land in `quarantine.transactions_rejected`,
and the new day appears on the dashboard.

**2. Check the security policies**

```powershell
powershell -ExecutionPolicy Bypass -File scripts\verify_security.ps1
```

The same query run as each user returns raw PII, masked PII, access denied, or a
row-filtered result.

**3. Time travel, snapshots and federation.** See [scripts/time_travel_demo.sql](scripts/time_travel_demo.sql).
Open a Trino shell with:

```powershell
docker compose exec trino trino --server https://trino:8443 --truststore-path /certs/ca.pem --user admin --password
```

**4. Governance in OpenMetadata**
- *Explore → Tables*: `lakehouse_trino` has bronze, silver, gold and quarantine. Each table has dbt
  descriptions, a tier, an owner team, the RetailBanking domain, and PII tags on personal columns.
- Open `corebank_source.corebank.core.transactions` and click **Lineage**. The graph runs
  source → bronze (via the Airflow pipeline) → silver / quarantine → gold → Superset
  datasets → dashboard → charts.
- *Data Quality*: the 41 dbt tests with their latest results.
- *Glossary → RetailBanking*: business terms linked to the KPI columns.
- *Domains → Retail Banking → Data Products → Transaction Analytics*: the certified gold tables.
- Table *Profiler* tab: column statistics for silver and gold.

**5. Object storage.** In the MinIO console, the `landing` bucket is versioned. The
`lakehouse/warehouse` prefix holds Iceberg `metadata/` and `data/` Parquet files
for each table.

---

## Repository layout

```
lakehouse-platform/
├── docker-compose.yml          all services, health-checked and ordered
├── .env.example                every secret/port in one place (copy to .env)
├── infra/
│   ├── init/                   one-shot: internal CA, Trino TLS cert, bcrypt password file
│   ├── platform-db/            Postgres DBs for Nessie, Airflow, Superset, OpenMetadata
│   ├── source-db/              simulated core-banking OLTP schema + seed (with bad rows)
│   ├── minio/                  buckets, versioning, per-service identities + IAM policies
│   ├── spark/                  Spark Connect image (Iceberg, S3, JDBC jars)
│   ├── trino/etc/              TLS, password auth, groups, rules.json (masks + row filters), catalogs
│   ├── airflow/                Airflow image with isolated venvs (spark-client, dbt, OpenMetadata)
│   └── superset/               Superset image (Trino driver) + config
├── pipelines/
│   ├── dags/                   lakehouse_daily, governance_metadata_sync, simulate_source_activity
│   └── jobs/                   Spark ingestion jobs (Postgres → bronze, landing files → bronze)
├── transform/dbt/              silver, quarantine and gold models; tests; docs
├── bi/superset_provision.py    connection, datasets, charts, dashboard as code
├── governance/                 OpenMetadata workflows + governance-as-code (tags, owners, lineage)
├── scripts/                    security verification, time-travel examples
└── docs/ARCHITECTURE.md
```

## Operations

| Task | Command |
|---|---|
| Stop (keep data) | `docker compose stop` |
| Start again | `docker compose up -d` |
| Remove everything incl. data | `docker compose down -v` |
| Change a Trino password | edit `.env`, then `docker compose run --rm platform-init` (Trino re-reads the password file within seconds) |
| Change access rules | edit `infra/trino/etc/rules.json` (reloaded every 30 s, no restart) |
| Re-apply governance only | trigger `governance_metadata_sync` in Airflow |
| Run dbt by hand | `docker compose exec airflow-scheduler bash -c "cd /opt/lakehouse/dbt && dbt build --profiles-dir . --target-path /tmp/t"` |
| Logs of one service | `docker compose logs -f trino` |

## Troubleshooting

- **First run of `lakehouse_daily` fails at ingestion.** Spark or Trino was still starting.
  The scheduler waits for both to be healthy, and tasks retry once. Otherwise *Clear* the task in Airflow.
- **`governance_metadata_sync` sits on `wait_for_openmetadata`.** OpenMetadata is still migrating or
  indexing. It continues on its own; check with `docker compose logs openmetadata-server`.
- **Port already in use.** Change the `PORT_*` values in `.env`.
- **Out of memory / containers restarting.** Give Docker Desktop at least 12 GB. Elasticsearch,
  Trino and the Airflow scheduler are the largest consumers.
- **Image pulls fail with "no such host".** Docker Desktop DNS hiccup. Re-run
  `docker compose up -d --build`; it resumes where it stopped.

All data is synthetic. This is a single-node lab deployment; see the production
checklist in the architecture document before exposing any of it beyond localhost.
