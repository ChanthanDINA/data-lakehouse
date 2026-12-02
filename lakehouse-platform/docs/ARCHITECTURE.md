# Lakehouse Platform: Architecture and Design

## 1. Goals

Build a working, end-to-end lakehouse from open-source parts that demonstrates:

1. **Ingestion** from an operational database (incremental) and from file deliveries.
2. **Object storage** as the single source of truth, with an **open table format**.
3. **Layered modelling** (bronze → silver → gold) with automated **data quality gates**.
4. **Serving and visualisation** through a SQL engine and a BI tool.
5. **Governance**: data catalog, business glossary, PII classification, ownership,
   end-to-end lineage, profiling, authentication, authorisation (RBAC, column masking,
   row-level security), encryption in transit and least-privilege service identities.

## 2. Component view

```mermaid
flowchart LR
  subgraph Sources
    PG[(corebank Postgres<br/>OLTP)]
    LZ[[landing bucket<br/>CSV file drops]]
  end

  subgraph Storage["Object storage (MinIO-compatible)"]
    WH[(lakehouse bucket<br/>Iceberg data + metadata)]
  end

  NES[Nessie<br/>Iceberg REST catalog]
  SPK[Spark 4<br/>Spark Connect]
  TRN[Trino<br/>HTTPS + authn + rules]
  DBT[dbt-trino]
  AF[Airflow 3]
  SS[Superset]
  OM[OpenMetadata<br/>+ Elasticsearch]

  PG -- JDBC, watermark --> SPK
  LZ -- s3a, new files only --> SPK
  SPK -- bronze commits --> NES
  SPK -- Parquet --> WH
  NES -- metadata.json --> WH
  DBT -- SQL --> TRN
  TRN -- silver/gold commits --> NES
  TRN -- Parquet --> WH
  SS -- svc_superset --> TRN
  AF -. orchestrates .-> SPK & DBT & SS & OM
  OM -- svc_openmetadata, masked --> TRN
  OM -- crawl --> PG & SS
```

### Why these components

| Decision | Choice | Reasoning |
|---|---|---|
| Table format | **Iceberg** | ACID commits, schema/partition evolution, time travel, hidden partitioning. Read and written natively by Spark and Trino, so there is no engine lock-in. |
| Catalog | **Nessie** via the Iceberg REST API | A standard REST catalog that every engine speaks. Every commit is versioned like git, which gives an audit trail and enables branch-based write-audit-publish later. It stores its state in Postgres. |
| Object storage | **MinIO-compatible "silo" build** | S3 API, IAM-style policies and bucket versioning. Upstream MinIO stopped publishing community images in 2025, so this uses a maintained community build. Any S3 endpoint (Ceph RGW, SeaweedFS, AWS S3) can replace it by changing the endpoint. |
| Ingestion compute | **Spark Connect** | Spark is the standard for heavy and parallel ingestion (JDBC partitioning, file formats). With Spark Connect, Airflow tasks ship only a logical plan over gRPC, so Airflow workers need no JVM and no Spark install, and compute scales separately. |
| Transformation | **dbt on Trino** | SQL models versioned in git, with declarative tests, documentation and a dependency graph. dbt artifacts feed lineage and test results into the catalog for free. |
| Serving and security | **Trino** | One SQL endpoint for every consumer, with a central policy point: authentication, catalog/schema/table rules, column masks and row filters. It can also federate the live source DB. |
| Orchestration | **Airflow 3** | Dependency-aware scheduling, retries and run history. Tool-specific virtualenvs keep dbt and OpenMetadata dependencies out of Airflow's constraints. |
| BI | **Superset** | Open-source BI with REST-provisionable content, row-level-secure through Trino because it connects as a restricted service account. |
| Governance | **OpenMetadata** | Catalog, glossary, classification, ownership, domains and data products, lineage UI, data-quality results and a profiler in one tool, with connectors for every component here. |

## 3. Data flow and layers

| Layer | Namespace | Written by | Contents | Rules |
|---|---|---|---|---|
| Landing | `s3://landing/` | upstream partners (identity `svc-file-drop`, write-only) | raw CSV files | versioned bucket, never modified |
| Bronze | `lakehouse.bronze` | Spark (`svc-ingest`) | source rows **as delivered** + `_batch_id`, `_ingested_at`, `_source_system` | append-only, explicit DDL with column comments, PII flagged |
| Silver | `lakehouse.silver` | dbt (`svc_dbt`) | typed, trimmed, upper-cased, de-duplicated, latest version per key, FX validity windows | every row passes validation or goes to quarantine |
| Quarantine | `lakehouse.quarantine` | dbt | rejected rows + `reject_reason` | engineers only |
| Gold | `lakehouse.gold` | dbt | `dim_customers`, `dim_products`, `fct_transactions` (USD-converted), `agg_daily_kpis`, `agg_city_channel_performance` | data minimisation (no contact data / national id) |

### Ingestion patterns

- **Incremental ledger:** `transactions` is read with `transaction_id > max(bronze.transaction_id)`.
  Re-running a batch is safe because the watermark only moves after a successful commit.
- **Snapshot dimensions:** `customers` and `products` are appended as a full snapshot per batch.
  Bronze therefore keeps the full change history, and silver takes the latest version.
  At larger volumes, change this to CDC (Debezium → Kafka → Spark/Flink); the bronze contract stays the same.
- **File drops:** only files whose path is not yet in `bronze.fx_rates._source_file` are loaded,
  which makes the load idempotent at file level.

### Data-quality gates (write-audit-publish)

`dbt build` runs each model's tests right after building it, and skips downstream models when a test fails.
The DAG builds silver (+ quarantine) first and gold only if silver passed. Then the full test suite runs,
including two reconciliation controls:

- `assert_no_transactions_lost`: bronze = silver + quarantine
- `assert_gold_reconciles_with_silver`: every valid silver transaction reaches gold exactly once.

A failure stops the run before dashboards are refreshed or metadata is published. Tests cover
uniqueness, not-null, accepted values, referential integrity, positive amounts and source freshness.

Validation rules applied in silver (first match wins): `MISSING_AMOUNT`, `NON_POSITIVE_AMOUNT`,
`UNSUPPORTED_CURRENCY`, `INVALID_STATUS`, `UNKNOWN_CUSTOMER`, `UNKNOWN_PRODUCT`, `DUPLICATE_TXN_REF`.
The seed data contains one of each, so the quarantine is populated on the first run.

## 4. Security model

### Identities: one per service, least privilege

| Identity | Where | Permissions |
|---|---|---|
| `svc-ingest` | object storage | read `landing`, read/write `lakehouse` |
| `svc-trino` | object storage | read/write `lakehouse` only |
| `svc-catalog` (Nessie) | object storage | read/write `lakehouse` only |
| `svc-file-drop` | object storage | **put-only** into `landing` |
| `lakehouse_reader` | source Postgres | `SELECT` on `core` schema only |
| `svc_dbt`, `svc_superset`, `svc_openmetadata`, `analyst`, `pp_branch_manager`, `admin` | Trino | see the authorisation matrix below |

Spark gets object-storage credentials from environment variables through the AWS SDK default
chain, never on the command line. Command lines appear in logs and in `ps`.

### Authentication and transport

- Trino accepts client connections **only over HTTPS** (port 8443) with a certificate from an
  internal CA that `platform-init` generates at first start. Every client (dbt, Superset,
  OpenMetadata, the CLI) verifies against `ca.pem`.
- Users authenticate with **bcrypt-hashed passwords**. The hashes are generated from `.env` at
  every start, so no plaintext passwords are stored in Trino's config.
- Trino internal communication is protected by a shared secret.
- All host ports are bound to `127.0.0.1`.

### Authorisation (Trino file-based access control, `infra/trino/etc/rules.json`)

| Group | bronze | silver | quarantine | gold | corebank (federated) | PII columns |
|---|---|---|---|---|---|---|
| platform_admins | ✔ | ✔ | ✔ | ✔ | ✔ | raw |
| data_engineers | ✔ rw | ✔ rw | ✔ rw | ✔ rw | read | raw |
| analysts | ✘ | ✔ | ✘ | ✔ | ✘ | **masked** |
| bi_tools | ✘ | ✘ | ✘ | ✔ | ✘ | names masked |
| branch_managers | ✘ | ✘ | ✘ | 3 tables, **row filter `city = 'Phnom Penh'`** | ✘ | n/a |
| metadata_crawlers | read | read | read | read | ✘ | **masked** |

Rules reload every 30 seconds. The masking functions keep values useful: analysts keep the
e-mail domain, the last three digits of the phone and the birth year.

## 5. Governance model (OpenMetadata)

Applied by the `governance_metadata_sync` DAG after every pipeline run. Everything is
idempotent and lives in git (`governance/`).

| Capability | How it is produced |
|---|---|
| **Technical catalog** | metadata ingestion of `corebank_source` (Postgres) and `lakehouse_trino` (Iceberg via Trino) |
| **Descriptions and column docs** | Iceberg column comments (bronze DDL) + dbt `schema.yml` (silver/gold) |
| **Table and column lineage** | dbt manifest (bronze → silver → gold); Superset connector (gold → datasets → dashboard → charts); governance-as-code edges (source/landing → bronze), each attributed to the Airflow pipeline task that moves the data |
| **Data quality results** | dbt `run_results.json` → 41 test cases with history |
| **Classification** | `PII.Sensitive` + `PersonalData.Personal` on personal columns in every layer, plus dbt `pii` tags |
| **Tiering** | Tier1 = gold, Tier2 = silver, Tier3 = bronze/quarantine |
| **Ownership** | teams `DataPlatform` (source, bronze, silver, quarantine) and `Analytics` (gold) |
| **Business glossary** | `RetailBanking` terms (Success Rate, Fee Revenue, Business Date …) linked to the KPI columns |
| **Domains and data products** | domain `RetailBanking`, data product `TransactionAnalytics` = certified gold tables |
| **Profiling** | row counts, nulls, distinct counts and distributions for silver and gold, computed through masked Trino access |

## 6. Operating characteristics (measured on the reference machine)

- Steady-state memory: about **10.5 GB** in total (Elasticsearch 2.2, Trino 2.1, Airflow scheduler 1.8,
  OpenMetadata 1.7, Spark 1.0, others < 0.6 each).
- Cold start from empty volumes to a populated dashboard and catalog: about 15 minutes once images are built.
- `lakehouse_daily`: about 2.5 minutes. `governance_metadata_sync`: about 5 minutes (profiling is most of it).

## 7. From lab to production: checklist

| Area | Lab | Production |
|---|---|---|
| Identity | local users / basic auth in each tool | SSO with OIDC (Keycloak or corporate IdP) for Trino, Superset, Airflow, OpenMetadata and Nessie; groups from LDAP/IdP |
| Authorisation | Trino `rules.json` | Policy engine with audit: Trino's OPA plugin or Apache Ranger; manage policies as code and generate them from OpenMetadata tags (tag-based masking) |
| Secrets | `.env` file | Vault / cloud secret manager; rotate service credentials |
| TLS | Trino only | TLS on every endpoint (MinIO, Nessie, Superset, Airflow, OpenMetadata) via a reverse proxy or service mesh |
| Encryption at rest | none | MinIO SSE-KMS (KES) or cloud KMS; encrypted volumes for databases |
| Storage | single MinIO node | erasure-coded multi-node cluster or cloud object storage; replication, lifecycle rules |
| Compute | single Spark driver, single Trino node | Spark on Kubernetes; Trino coordinator + autoscaling workers; resource groups |
| Catalog | Nessie, auth disabled on the internal network | Nessie with OIDC + authorisation rules, or Apache Polaris / Lakekeeper with credential vending |
| Ingestion | JDBC snapshots + watermark | CDC with Debezium + Kafka, schema registry, exactly-once streaming into bronze |
| Data quality | dbt tests | add anomaly/volume monitoring (OpenMetadata DQ, Great Expectations, Soda); alert data owners on failure |
| Table maintenance | none | scheduled `optimize`, `expire_snapshots`, `remove_orphan_files` |
| Observability | container logs | Prometheus + Grafana (Trino, Spark, Airflow, MinIO metrics), central logs, Trino query-event audit logging |
| Release process | edit and reload | CI for dbt (`dbt build` on a Nessie branch, then merge) and for policies; promote through environments |
| Backup | none | Postgres PITR; object storage versioning and replication; Nessie export |
