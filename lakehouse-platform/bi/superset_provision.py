"""Provision Superset as code through its REST API (idempotent).

Creates the Trino connection (as the least-privileged svc_superset user), the
gold datasets, a set of charts and the "Retail Banking - Transactions" dashboard.
Re-running updates nothing that already exists.
"""
import json
import os
import sys
import time

import requests

BASE = os.environ.get("SUPERSET_URL", "http://superset:8088")
DB_NAME = "Lakehouse (Trino)"
DASHBOARD_TITLE = "Retail Banking - Transactions"
DASHBOARD_SLUG = "retail-banking"

s = requests.Session()


def wait_for_superset():
    for _ in range(90):
        try:
            if s.get(f"{BASE}/health", timeout=5).ok:
                return
        except requests.RequestException:
            pass
        time.sleep(5)
    sys.exit("superset did not become healthy")


def login():
    r = s.post(f"{BASE}/api/v1/security/login", json={
        "username": os.environ["SUPERSET_ADMIN_USER"],
        "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
        "provider": "db", "refresh": True})
    r.raise_for_status()
    s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
    csrf = s.get(f"{BASE}/api/v1/security/csrf_token/")
    csrf.raise_for_status()
    s.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": BASE})


def find(resource, col, value):
    q = json.dumps({"filters": [{"col": col, "opr": "eq", "value": value}]})
    r = s.get(f"{BASE}/api/v1/{resource}/", params={"q": q})
    r.raise_for_status()
    res = r.json()["result"]
    return res[0]["id"] if res else None


def ensure_database():
    db_id = find("database", "database_name", DB_NAME)
    if db_id:
        return db_id
    pw = os.environ["TRINO_SUPERSET_PASSWORD"]
    r = s.post(f"{BASE}/api/v1/database/", json={
        "database_name": DB_NAME,
        "sqlalchemy_uri": f"trino://svc_superset:{pw}@trino:8443/lakehouse",
        "expose_in_sqllab": True,
        "allow_run_async": False,
        "allow_dml": False,
        "allow_file_upload": False,
        "extra": json.dumps({
            "engine_params": {"connect_args": {"http_scheme": "https", "verify": "/certs/ca.pem"}},
            "metadata_params": {}, "schemas_allowed_for_file_upload": [],
        }),
    })
    if not r.ok:
        sys.exit(f"database create failed: {r.status_code} {r.text}")
    print("created database connection", DB_NAME)
    return r.json()["id"]


def ensure_dataset(db_id, table):
    q = json.dumps({"filters": [{"col": "table_name", "opr": "eq", "value": table},
                                {"col": "schema", "opr": "eq", "value": "gold"}]})
    res = s.get(f"{BASE}/api/v1/dataset/", params={"q": q}).json()["result"]
    if res:
        return res[0]["id"]
    r = s.post(f"{BASE}/api/v1/dataset/", json={"database": db_id, "schema": "gold", "table_name": table})
    if not r.ok:
        sys.exit(f"dataset {table} failed: {r.status_code} {r.text}")
    print("created dataset gold." + table)
    return r.json()["id"]


def sql_metric(expr, label):
    return {"expressionType": "SQL", "sqlExpression": expr, "label": label}


def ensure_chart(name, viz, ds_id, params, dash_id):
    cid = find("chart", "slice_name", name)
    if cid:
        return cid
    params = {"viz_type": viz, "datasource": f"{ds_id}__table", **params}
    r = s.post(f"{BASE}/api/v1/chart/", json={
        "slice_name": name, "viz_type": viz, "datasource_id": ds_id, "datasource_type": "table",
        "params": json.dumps(params), "dashboards": [dash_id]})
    if not r.ok:
        sys.exit(f"chart {name} failed: {r.status_code} {r.text}")
    print("created chart", name)
    return r.json()["id"]


def ensure_dashboard():
    dash_id = find("dashboard", "slug", DASHBOARD_SLUG)
    if dash_id:
        return dash_id, False
    r = s.post(f"{BASE}/api/v1/dashboard/", json={
        "dashboard_title": DASHBOARD_TITLE, "slug": DASHBOARD_SLUG, "published": True})
    r.raise_for_status()
    return r.json()["id"], True


def layout(rows):
    """rows: list of lists of (chart_id, name, width, height)."""
    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": DASHBOARD_TITLE}},
    }
    for i, row in enumerate(rows, 1):
        row_id = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for chart_id, name, width, height in row:
            key = f"CHART-{chart_id}"
            pos[row_id]["children"].append(key)
            pos[key] = {"type": "CHART", "id": key, "children": [],
                        "parents": ["ROOT_ID", "GRID_ID", row_id],
                        "meta": {"chartId": chart_id, "width": width, "height": height, "sliceName": name}}
    return pos


def main():
    wait_for_superset()
    login()
    db_id = ensure_database()
    daily = ensure_dataset(db_id, "agg_daily_kpis")
    city = ensure_dataset(db_id, "agg_city_channel_performance")
    fct = ensure_dataset(db_id, "fct_transactions")
    dash_id, created = ensure_dashboard()

    kpi = dict(header_font_size=0.4, subheader_font_size=0.15)
    c1 = ensure_chart("Successful volume (USD)", "big_number_total", daily,
                      {"metric": sql_metric("SUM(successful_amount_usd)", "Successful volume (USD)"),
                       "y_axis_format": "$,.0f", **kpi}, dash_id)
    c2 = ensure_chart("Transactions", "big_number_total", daily,
                      {"metric": sql_metric("SUM(transaction_count)", "Transactions"),
                       "y_axis_format": ",d", **kpi}, dash_id)
    c3 = ensure_chart("Success rate", "big_number_total", daily,
                      {"metric": sql_metric("CAST(SUM(successful_count) AS DOUBLE) / SUM(transaction_count)",
                                            "Success rate"),
                       "y_axis_format": ".1%", **kpi}, dash_id)
    c4 = ensure_chart("Fee revenue (USD)", "big_number_total", daily,
                      {"metric": sql_metric("SUM(fee_revenue_usd)", "Fee revenue (USD)"),
                       "y_axis_format": "$,.0f", **kpi}, dash_id)
    c5 = ensure_chart("Daily successful volume (USD)", "echarts_timeseries_line", daily,
                      {"x_axis": "transaction_date", "time_grain_sqla": "P1D",
                       "metrics": [sql_metric("SUM(successful_amount_usd)", "Successful volume (USD)")],
                       "groupby": [], "row_limit": 10000, "y_axis_format": "$,.0f",
                       "show_legend": False, "rich_tooltip": True}, dash_id)
    c6 = ensure_chart("Volume by city and channel (USD)", "echarts_timeseries_bar", city,
                      {"x_axis": "city", "metrics": [sql_metric("SUM(successful_amount_usd)", "Volume (USD)")],
                       "groupby": ["channel"], "stack": "Stack", "row_limit": 1000,
                       "y_axis_format": "$,.0f", "show_legend": True, "orientation": "vertical",
                       "x_axis_sort_asc": True}, dash_id)
    c7 = ensure_chart("Transactions by channel", "pie", fct,
                      {"groupby": ["channel"], "metric": sql_metric("COUNT(*)", "Transactions"),
                       "row_limit": 100, "show_labels": True, "label_type": "key_percent",
                       "donut": True, "show_legend": True}, dash_id)
    c8 = ensure_chart("City and channel performance", "table", city,
                      {"query_mode": "raw",
                       "all_columns": ["transaction_month", "city", "channel", "transaction_count",
                                       "success_rate", "successful_amount_usd", "avg_amount_usd",
                                       "active_customers"],
                       "order_by_cols": [json.dumps(["successful_amount_usd", False])],
                       "row_limit": 500, "server_page_length": 20}, dash_id)

    if created or os.environ.get("SUPERSET_RESET_LAYOUT") == "1":
        pos = layout([
            [(c1, "Successful volume (USD)", 3, 30), (c2, "Transactions", 3, 30),
             (c3, "Success rate", 3, 30), (c4, "Fee revenue (USD)", 3, 30)],
            [(c5, "Daily successful volume (USD)", 12, 50)],
            [(c6, "Volume by city and channel (USD)", 8, 55), (c7, "Transactions by channel", 4, 55)],
            [(c8, "City and channel performance", 12, 60)],
        ])
        r = s.put(f"{BASE}/api/v1/dashboard/{dash_id}", json={
            "position_json": json.dumps(pos),
            "json_metadata": json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0}),
        })
        if not r.ok:
            sys.exit(f"dashboard layout failed: {r.status_code} {r.text}")
    print(f"dashboard ready: /superset/dashboard/{DASHBOARD_SLUG}/")


if __name__ == "__main__":
    main()
