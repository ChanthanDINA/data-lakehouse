"""Simulate one more business day in the upstream systems.

* core-banking app : new customers, profile changes and ~150 new transactions
                     (with a few deliberately bad rows) in the Postgres source
* FX partner       : drops a new daily CSV file into s3://landing/fx_rates/

Run it, then run `lakehouse_daily` to watch incremental ingestion, quarantine,
history in bronze, and new snapshots in Nessie/Iceberg.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import os
import random

import boto3
import pendulum
import psycopg2
from airflow.sdk import DAG, task


def _source_conn():
    return psycopg2.connect(
        host="source-db", port=5432,
        dbname=os.environ["SOURCE_DB_NAME"],
        user=os.environ["SOURCE_DB_USER"],
        password=os.environ["SOURCE_DB_PASSWORD"],
    )


with DAG(
    dag_id="simulate_source_activity",
    description="Generate the next business day of activity in the source systems",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    tags=["simulation", "source"],
    doc_md=__doc__,
) as dag:

    @task
    def next_business_day() -> str:
        with _source_conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT (max(transaction_ts) AT TIME ZONE 'Asia/Phnom_Penh')::date FROM core.transactions")
            last = cur.fetchone()[0]
        return (last + dt.timedelta(days=1)).isoformat()

    @task
    def generate_core_banking_activity(day: str) -> dict:
        rnd = random.Random(day)
        d = dt.date.fromisoformat(day)
        with _source_conn() as conn, conn.cursor() as cur:
            cur.execute("SELECT customer_id FROM core.customers ORDER BY customer_id")
            customers = [r[0] for r in cur.fetchall()]

            # Two new customers
            next_no = int(customers[-1][1:]) + 1
            for i in range(2):
                cid = f"C{next_no + i:04d}"
                cur.execute(
                    """INSERT INTO core.customers (customer_id, full_name, email, phone, national_id,
                           date_of_birth, city, segment, registration_date, updated_at)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, 'MASS', %s, now())""",
                    (cid, f"New Customer {cid}", f"new.{cid.lower()}@example.com",
                     f"+855 12 {rnd.randint(100000, 999999)}", f"{rnd.randint(10**8, 10**9 - 1)}",
                     dt.date(1990, 1, 1) + dt.timedelta(days=rnd.randint(0, 9000)),
                     rnd.choice(["Phnom Penh", "Siem Reap", "Battambang"]), d))
                customers.append(cid)

            # Profile changes (picked up as a new snapshot version in bronze)
            for cid in rnd.sample(customers, 3):
                cur.execute("UPDATE core.customers SET segment = 'AFFLUENT', updated_at = now() WHERE customer_id = %s", (cid,))

            # New transactions for the day
            cur.execute("SELECT coalesce(max(transaction_id), 0) FROM core.transactions")
            base = cur.fetchone()[0]
            rows = []
            for i in range(150):
                cur_code = rnd.choice(["USD", "USD", "KHR"])
                amount = round(rnd.uniform(8000, 3_200_000), -2) if cur_code == "KHR" else round(rnd.uniform(2, 800), 2)
                ts = dt.datetime.combine(d, dt.time(6, 0), tzinfo=dt.timezone(dt.timedelta(hours=7))) \
                    + dt.timedelta(seconds=rnd.randint(0, 57600))
                rows.append((f"T{base + 1000000 + i:08d}", rnd.choice(customers), f"P0{rnd.randint(1, 5)}",
                             amount, cur_code, rnd.choice(["MOBILE", "MOBILE", "WEB", "ATM", "BRANCH"]),
                             rnd.choice(["SUCCESS"] * 5 + ["FAILED", "PENDING"]), ts, ts))
            # ...and a couple of bad rows for the quarantine
            ts = dt.datetime.combine(d, dt.time(9, 0), tzinfo=dt.timezone(dt.timedelta(hours=7)))
            rows.append((f"TBAD{day.replace('-', '')}1", "C9998", "P01", 50, "USD", "WEB", "SUCCESS", ts, ts))
            rows.append((f"TBAD{day.replace('-', '')}2", customers[0], "P02", 0, "USD", "ATM", "SUCCESS", ts, ts))
            cur.executemany(
                """INSERT INTO core.transactions (txn_ref, customer_id, product_id, amount, currency,
                       channel, status, transaction_ts, created_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""", rows)
        return {"day": day, "new_transactions": len(rows), "new_customers": 2, "updated_customers": 3}

    @task
    def drop_fx_rates_file(day: str) -> str:
        rnd = random.Random("fx" + day)
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(["rate_date", "currency", "usd_per_unit", "source"])
        w.writerow([day, "KHR", f"{1 / rnd.uniform(4080, 4120):.8f}", "SIMULATED-FX-FEED"])
        w.writerow([day, "USD", "1.00000000", "SIMULATED-FX-FEED"])
        key = f"fx_rates/fx_rates_{day}.csv"
        # The partner identity may only PUT into the landing bucket (see infra/minio)
        boto3.client(
            "s3", endpoint_url="http://minio:9000",
            aws_access_key_id=os.environ["S3_FILEDROP_ACCESS_KEY"],
            aws_secret_access_key=os.environ["S3_FILEDROP_SECRET_KEY"],
            region_name=os.environ.get("S3_REGION", "us-east-1"),
        ).put_object(Bucket="landing", Key=key, Body=buf.getvalue().encode())
        return f"s3://landing/{key}"

    day = next_business_day()
    generate_core_banking_activity(day)
    drop_fx_rates_file(day)
