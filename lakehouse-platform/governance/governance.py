"""Governance as code for the lakehouse, applied to OpenMetadata.

    python governance.py ingest <workflow>   run an OpenMetadata ingestion workflow
    python governance.py bootstrap           teams, glossary, domain, pipeline + storage entities
    python governance.py apply               PII tags, tiers, owners, glossary links, domain, lineage

All steps are idempotent: running them again converges to the same state.
"""
from __future__ import annotations

import base64
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import requests

OM = os.environ.get("OM_SERVER_URL", "http://openmetadata-server:8585/api")
HERE = Path(__file__).parent
TRINO = "lakehouse_trino.lakehouse"
SOURCE = "corebank_source.corebank.core"

# --------------------------------------------------------------------------- #
# Policy definitions (edit these, re-run `apply`)
# --------------------------------------------------------------------------- #
PII_COLUMNS = {"full_name", "email", "phone", "national_id", "date_of_birth"}

TIERS = {  # table FQN suffix pattern -> tier
    "bronze": "Tier.Tier3",
    "silver": "Tier.Tier2",
    "quarantine": "Tier.Tier3",
    "gold": "Tier.Tier1",
}

OWNERS = {"bronze": "DataPlatform", "silver": "DataPlatform", "quarantine": "DataPlatform",
          "gold": "Analytics"}

GLOSSARY = "RetailBanking"
GLOSSARY_TERMS = {
    "Transaction": "A customer-initiated movement of money through any channel "
                   "(mobile, web, ATM, branch). One row in gold.fct_transactions.",
    "SuccessfulTransaction": "A transaction whose processing status is SUCCESS. Only successful "
                             "transactions count towards volume and fee revenue.",
    "SuccessRate": "Successful transactions divided by all transactions in the period.",
    "FeeRevenue": "Fees earned: successful amount in USD multiplied by the product fee rate.",
    "ActiveCustomer": "A customer with at least one transaction (any status) in the period.",
    "BusinessDate": "Calendar date of the transaction in Asia/Phnom_Penh time (UTC+7).",
    "CustomerSegment": "Commercial segment of a customer: MASS, AFFLUENT or SME.",
    "UsdEquivalent": "Amount converted to USD using the FX reference rate valid on the business date.",
}
GLOSSARY_COLUMN_LINKS = {  # column name -> glossary term
    "success_rate": "SuccessRate",
    "fee_usd": "FeeRevenue",
    "fee_revenue_usd": "FeeRevenue",
    "active_customers": "ActiveCustomer",
    "transaction_date": "BusinessDate",
    "segment": "CustomerSegment",
    "amount_usd": "UsdEquivalent",
    "successful_amount_usd": "UsdEquivalent",
    "is_successful": "SuccessfulTransaction",
}
GLOSSARY_TABLE_LINKS = {f"{TRINO}.gold.fct_transactions": "Transaction"}

DOMAIN = "RetailBanking"
DATA_PRODUCT = "TransactionAnalytics"

PIPELINE_SERVICE = "lakehouse_airflow"
STORAGE_SERVICE = "lakehouse_object_storage"

# Source/landing -> bronze edges produced by the Spark ingestion tasks
INGESTION_LINEAGE = [
    ("table", f"{SOURCE}.customers", f"{TRINO}.bronze.customers", "ingest_bronze.corebank_postgres_to_bronze"),
    ("table", f"{SOURCE}.products", f"{TRINO}.bronze.products", "ingest_bronze.corebank_postgres_to_bronze"),
    ("table", f"{SOURCE}.transactions", f"{TRINO}.bronze.transactions", "ingest_bronze.corebank_postgres_to_bronze"),
    ("container", f"{STORAGE_SERVICE}.landing.fx_rates", f"{TRINO}.bronze.fx_rates", "ingest_bronze.landing_files_to_bronze"),
]


# --------------------------------------------------------------------------- #
# REST helpers
# --------------------------------------------------------------------------- #
class OpenMetadata:
    def __init__(self):
        self.s = requests.Session()
        pw = base64.b64encode(os.environ.get("OM_ADMIN_PASSWORD", "admin").encode()).decode()
        r = self.s.post(f"{OM}/v1/users/login", json={
            "email": os.environ.get("OM_ADMIN_EMAIL", "admin@open-metadata.org"), "password": pw})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['accessToken']}"

    def bot_token(self, bot="ingestion-bot") -> str:
        bot_user = self.get(f"/v1/bots/name/{bot}")["botUser"]["id"]
        return self.get(f"/v1/users/auth-mechanism/{bot_user}")["config"]["JWTToken"]

    def get(self, path, **params):
        r = self.s.get(f"{OM}{path}", params=params)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def put(self, path, body):
        r = self.s.put(f"{OM}{path}", json=body)
        if not r.ok:
            raise RuntimeError(f"PUT {path} -> {r.status_code}: {r.text[:300]}")
        return r.json() if r.content else {}

    def patch(self, path, ops):
        if not ops:
            return None
        r = self.s.patch(f"{OM}{path}", json=ops,
                         headers={"Content-Type": "application/json-patch+json"})
        if not r.ok:
            raise RuntimeError(f"PATCH {path} -> {r.status_code}: {r.text[:300]}")
        return r.json()

    def table(self, fqn):
        return self.get(f"/v1/tables/name/{fqn}", fields="columns,tags,owners,domains")

    def tables_in(self, schema_fqn):
        out, after = [], None
        while True:
            params = {"databaseSchema": schema_fqn, "fields": "columns,tags,owners,domains", "limit": 100}
            if after:
                params["after"] = after
            page = self.get("/v1/tables", **params) or {"data": [], "paging": {}}
            out += page["data"]
            after = page.get("paging", {}).get("after")
            if not after:
                return out


def label(fqn, source="Classification"):
    return {"tagFQN": fqn, "source": source, "labelType": "Manual", "state": "Confirmed"}


# --------------------------------------------------------------------------- #
# Commands
# --------------------------------------------------------------------------- #
def cmd_ingest(workflow: str):
    om = OpenMetadata()
    env = dict(os.environ, OM_SERVER_URL=OM, OM_JWT_TOKEN=om.bot_token())
    text = (HERE / "workflows" / f"{workflow}.yaml").read_text() + "\n" + \
           (HERE / "workflows" / "_server.yaml").read_text()
    # Replace only ${NAME} placeholders (regex '$' anchors stay untouched); fail on missing ones
    rendered = re.sub(r"\$\{([A-Z0-9_]+)\}", lambda m: env[m.group(1)], text)
    verb = "profile" if workflow == "profiler" else "ingest"
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f:
        f.write(rendered)
    try:
        cli = Path(sys.executable).parent / "metadata"
        rc = subprocess.call([str(cli), verb, "-c", f.name], env=env)
    finally:
        os.unlink(f.name)
    sys.exit(rc)


def cmd_bootstrap():
    om = OpenMetadata()
    for name, display, desc in [
        ("DataPlatform", "Data Platform", "Owns ingestion, bronze/silver layers and platform operations."),
        ("Analytics", "Analytics", "Owns gold data products, KPIs and dashboards."),
    ]:
        om.put("/v1/teams", {"name": name, "displayName": display, "teamType": "Group", "description": desc})
    print("teams ready")

    om.put("/v1/glossaries", {"name": GLOSSARY, "displayName": "Retail Banking",
                              "description": "Business vocabulary for retail-banking transaction analytics."})
    for term, desc in GLOSSARY_TERMS.items():
        om.put("/v1/glossaryTerms", {"glossary": GLOSSARY, "name": term, "description": desc})
    print(f"glossary ready ({len(GLOSSARY_TERMS)} terms)")

    try:
        om.put("/v1/domains", {"name": DOMAIN, "displayName": "Retail Banking", "domainType": "Consumer-aligned",
                               "description": "Retail-banking customers, products and transactions."})
        print("domain ready")
    except RuntimeError as e:
        print("WARN domain:", e)

    om.put("/v1/services/pipelineServices", {
        "name": PIPELINE_SERVICE, "serviceType": "Airflow",
        "description": "Airflow 3 orchestrating the lakehouse pipelines",
        "connection": {"config": {"type": "Airflow", "hostPort": "http://localhost:18080",
                                  "connection": {"type": "Backend"}}}})
    om.put("/v1/pipelines", {
        "name": "lakehouse_daily", "service": PIPELINE_SERVICE,
        "displayName": "lakehouse_daily",
        "description": "Spark ingestion to bronze, dbt silver/gold build with quality gates, metadata publish.",
        "sourceUrl": "http://localhost:18080/dags/lakehouse_daily",
        "tasks": [
            {"name": "ingest_bronze.corebank_postgres_to_bronze", "downstreamTasks": ["transform.check_source_freshness"]},
            {"name": "ingest_bronze.landing_files_to_bronze", "downstreamTasks": ["transform.check_source_freshness"]},
            {"name": "transform.check_source_freshness", "downstreamTasks": ["transform.dbt_build_silver"]},
            {"name": "transform.dbt_build_silver", "downstreamTasks": ["transform.dbt_build_gold"]},
            {"name": "transform.dbt_build_gold", "downstreamTasks": ["transform.data_quality_and_reconciliation_tests"]},
            {"name": "transform.data_quality_and_reconciliation_tests", "downstreamTasks": ["transform.dbt_docs_generate"]},
            {"name": "transform.dbt_docs_generate", "downstreamTasks": ["publish_metadata_to_catalog"]},
            {"name": "publish_metadata_to_catalog"},
        ]})
    print("pipeline entity ready")

    om.put("/v1/services/storageServices", {
        "name": STORAGE_SERVICE, "serviceType": "S3",
        "description": "MinIO-compatible object storage: landing zone + Iceberg warehouse",
        "connection": {"config": {"type": "S3", "awsConfig": {
            "awsRegion": os.environ.get("S3_REGION", "us-east-1"), "endPointURL": "http://minio:9000"}}}})
    landing = om.put("/v1/containers", {"name": "landing", "service": STORAGE_SERVICE,
                                        "description": "Raw file deliveries from upstream partners (versioned bucket)"})
    om.put("/v1/containers", {
        "name": "fx_rates", "service": STORAGE_SERVICE,
        "parent": {"id": landing["id"], "type": "container"},
        "prefix": "/fx_rates/", "fileFormats": ["csv"],
        "description": "Daily FX reference-rate CSV files (rate_date, currency, usd_per_unit, source)",
        "dataModel": {"isPartitioned": False, "columns": [
            {"name": "rate_date", "dataType": "STRING"}, {"name": "currency", "dataType": "STRING"},
            {"name": "usd_per_unit", "dataType": "STRING"}, {"name": "source", "dataType": "STRING"}]}})
    print("storage entities ready")


def _column_ops(table):
    ops = []
    for i, col in enumerate(table.get("columns", [])):
        have = {t["tagFQN"] for t in col.get("tags") or []}
        want = []
        if col["name"] in PII_COLUMNS:
            want += [label("PII.Sensitive"), label("PersonalData.Personal")]
        term = GLOSSARY_COLUMN_LINKS.get(col["name"])
        if term:
            want.append(label(f"{GLOSSARY}.{term}", source="Glossary"))
        for t in want:
            if t["tagFQN"] not in have:
                if col.get("tags") is None:
                    ops.append({"op": "add", "path": f"/columns/{i}/tags", "value": []})
                    col["tags"] = []
                ops.append({"op": "add", "path": f"/columns/{i}/tags/-", "value": t})
    return ops


def _table_ops(table, layer, teams, domain_id):
    ops = []
    tags = table.get("tags") or []
    have = {t["tagFQN"] for t in tags}
    want = []
    tier = TIERS.get(layer)
    if tier and not any(t.startswith("Tier.") for t in have):
        want.append(label(tier))
    term = GLOSSARY_TABLE_LINKS.get(table["fullyQualifiedName"])
    if term and f"{GLOSSARY}.{term}" not in have:
        want.append(label(f"{GLOSSARY}.{term}", source="Glossary"))
    if want:
        ops.append({"op": "add", "path": "/tags", "value": tags + want})
    owner = OWNERS.get(layer)
    if owner and not table.get("owners"):
        ops.append({"op": "add", "path": "/owners", "value": [{"id": teams[owner], "type": "team"}]})
    if domain_id and not table.get("domains"):
        ops.append({"op": "add", "path": "/domains", "value": [{"id": domain_id, "type": "domain"}]})
    return ops


def cmd_apply():
    om = OpenMetadata()
    teams = {t: om.get(f"/v1/teams/name/{t}")["id"] for t in ("DataPlatform", "Analytics")}
    domain = om.get(f"/v1/domains/name/{DOMAIN}")
    domain_id = domain["id"] if domain else None

    schemas = {f"{TRINO}.{layer}": layer for layer in TIERS} | {SOURCE: "source"}
    n_tables = n_ops = 0
    for schema_fqn, layer in schemas.items():
        for table in om.tables_in(schema_fqn):
            ops = _column_ops(table) + _table_ops(table, layer, teams,
                                                   domain_id if layer != "source" else None)
            if layer == "source" and not table.get("owners"):
                ops.append({"op": "add", "path": "/owners", "value": [{"id": teams["DataPlatform"], "type": "team"}]})
            try:
                om.patch(f"/v1/tables/{table['id']}", ops)
            except RuntimeError as e:   # e.g. domain field differences between versions
                print("WARN", table["fullyQualifiedName"], e)
                om.patch(f"/v1/tables/{table['id']}", [o for o in ops if o["path"] != "/domains"])
            n_tables += 1
            n_ops += len(ops)
    print(f"governance applied: {n_tables} tables, {n_ops} changes")

    # Data product grouping the certified gold tables
    if domain_id:
        try:
            assets = [{"id": om.table(f"{TRINO}.gold.{t}")["id"], "type": "table"}
                      for t in ("fct_transactions", "agg_daily_kpis", "agg_city_channel_performance",
                                "dim_customers", "dim_products") if om.table(f"{TRINO}.gold.{t}")]
            om.put("/v1/dataProducts", {
                "name": DATA_PRODUCT, "displayName": "Transaction Analytics", "domains": [DOMAIN],
                "description": "Certified gold tables for transaction KPIs, city/channel performance "
                               "and customer analytics.",
                "owners": [{"id": teams["Analytics"], "type": "team"}]})
            om.s.put(f"{OM}/v1/dataProducts/{DATA_PRODUCT}/assets/add", json={"assets": assets})
            print(f"data product ready ({len(assets)} assets)")
        except Exception as e:  # noqa: BLE001 - optional nicety, never fail the pipeline on it
            print("WARN data product:", e)

    # Lineage from operational sources / landing files into bronze, via the Airflow pipeline
    pipeline = om.get(f"/v1/pipelines/name/{PIPELINE_SERVICE}.lakehouse_daily")
    for from_type, from_fqn, to_fqn, task in INGESTION_LINEAGE:
        src = om.get(f"/v1/{'tables' if from_type == 'table' else 'containers'}/name/{from_fqn}")
        dst = om.table(to_fqn)
        if not (src and dst):
            print(f"WARN lineage skipped (missing entity): {from_fqn} -> {to_fqn}")
            continue
        om.put("/v1/lineage", {"edge": {
            "fromEntity": {"id": src["id"], "type": from_type},
            "toEntity": {"id": dst["id"], "type": "table"},
            "lineageDetails": {
                "pipeline": {"id": pipeline["id"], "type": "pipeline"},
                "description": f"Spark Connect job, Airflow task {task}",
                "source": "Manual",
                "columnsLineage": [
                    {"fromColumns": [f"{from_fqn}.{c['name']}"], "toColumn": f"{to_fqn}.{c['name']}"}
                    for c in dst["columns"]
                    if not c["name"].startswith("_") and from_type == "table"
                ]}}})
    print("ingestion lineage ready")


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in {"ingest", "bootstrap", "apply"}:
        sys.exit(__doc__)
    if sys.argv[1] == "ingest":
        cmd_ingest(sys.argv[2])
    elif sys.argv[1] == "bootstrap":
        cmd_bootstrap()
    else:
        cmd_apply()
