from __future__ import annotations
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from config import settings
from storage import store
from .identity import resolve

SQL_DIR = Path(__file__).parent / "sql"

DDL = """
CREATE TABLE IF NOT EXISTS bronze_events (
    message_id VARCHAR, event_type VARCHAR, event_name VARCHAR,
    user_id VARCHAR, anonymous_id VARCHAR,
    event_ts TIMESTAMP, received_ts TIMESTAMP,
    properties JSON, traits JSON, context JSON,
    source_id VARCHAR, ingest_batch VARCHAR, ingested_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS ingest_log (
    object_key VARCHAR PRIMARY KEY, ingested_at TIMESTAMP, rows_loaded BIGINT
);
CREATE TABLE IF NOT EXISTS mobile_events (
    message_id VARCHAR PRIMARY KEY, user_id VARCHAR, anonymous_id VARCHAR,
    event_name VARCHAR, article_id VARCHAR, article_title VARCHAR, category VARCHAR,
    platform VARCHAR, duration_seconds INTEGER, app_version VARCHAR, source_system VARCHAR,
    event_ts TIMESTAMP, event_date DATE
);
CREATE TABLE IF NOT EXISTS identity_map (
    alias_type VARCHAR, alias_id VARCHAR, customer_id VARCHAR, identity_cluster_size INTEGER
);
CREATE TABLE IF NOT EXISTS conference_registrations (
    customer_id VARCHAR, email VARCHAR, conference VARCHAR, ticket_type VARCHAR, registered_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS subscriptions (
    customer_id VARCHAR, email VARCHAR, tier VARCHAR, mrr DOUBLE, started_at TIMESTAMP
);
"""

EDGES_SQL = """
SELECT 'anonymous_id', anonymous_id, 'user_id', user_id
FROM mobile_events WHERE anonymous_id IS NOT NULL AND user_id IS NOT NULL
UNION
SELECT 'anonymous_id', anonymous_id, 'user_id', user_id
FROM bronze_events WHERE event_type='identify' AND anonymous_id IS NOT NULL AND user_id IS NOT NULL
UNION
SELECT 'user_id', user_id, 'email', lower(traits ->> '$.email')
FROM bronze_events WHERE event_type='identify' AND user_id IS NOT NULL AND traits ->> '$.email' IS NOT NULL
UNION
SELECT 'user_id', customer_id, 'email', lower(email) FROM conference_registrations
UNION
SELECT 'user_id', customer_id, 'email', lower(email) FROM subscriptions
"""


def init_schema(con) -> None:
    con.execute(DDL)


def seed(con) -> dict:
    """Pre-existing lakehouse data (the article's conference + subscription tables)."""
    rng = random.Random(42)
    customers = [("cust_10042", "ada@acme.dev"), ("cust_10043", "grace@acme.dev"),
                 ("cust_10044", "linus@acme.dev"), ("cust_10045", "margaret@acme.dev"),
                 ("cust_10046", "dennis@acme.dev")]
    confs = ["AI Summit 2026", "DataEngCon 2026", "PyCon Local 2026"]
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    regs = [(c, e, rng.choice(confs), rng.choice(["standard", "vip", "student"]),
             now - timedelta(days=rng.randint(1, 60)))
            for c, e in customers if rng.random() < 0.7]
    subs = [(c, e, "premium", 29.0, now - timedelta(days=rng.randint(30, 300)))
            for c, e in customers[:2]]

    con.execute("DELETE FROM conference_registrations")
    con.execute("DELETE FROM subscriptions")
    con.executemany("INSERT INTO conference_registrations VALUES (?,?,?,?,?)", regs)
    con.executemany("INSERT INTO subscriptions VALUES (?,?,?,?,?)", subs)
    return {"conference_registrations": len(regs), "subscriptions": len(subs)}


def ingest(con) -> int:
    """RustFS NDJSON -> DuckDB bronze. Idempotent via ingest_log."""
    done = {r[0] for r in con.execute("SELECT object_key FROM ingest_log").fetchall()}
    new = [k for k in store.list_keys(settings.bucket_lake, "staged/") if k not in done]
    loaded = 0
    for i in range(0, len(new), 50):
        chunk = new[i:i + 50]
        files = "[" + ",".join("'" + store.uri(settings.bucket_lake, k).replace("'", "''") + "'" for k in chunk) + "]"
        batch = uuid.uuid4().hex[:12]
        n = con.execute(f"""
            INSERT INTO bronze_events
            SELECT messageId, COALESCE("type",'track'), "event", userId, anonymousId,
                   TRY_CAST("timestamp" AS TIMESTAMPTZ)::TIMESTAMP,
                   TRY_CAST(receivedAt  AS TIMESTAMPTZ)::TIMESTAMP,
                   properties, traits, context, sourceId, '{batch}', now()
            FROM read_json({files},
                 format='newline_delimited', ignore_errors=true,
                 columns={{messageId:'VARCHAR', "type":'VARCHAR', "event":'VARCHAR',
                           userId:'VARCHAR', anonymousId:'VARCHAR', "timestamp":'VARCHAR',
                           receivedAt:'VARCHAR', sourceId:'VARCHAR',
                           properties:'JSON', traits:'JSON', context:'JSON'}})
        """).fetchone()[0]
        con.executemany("INSERT INTO ingest_log VALUES (?,?,?)",
                        [(k, datetime.now(timezone.utc), n) for k in chunk])
        loaded += int(n or 0)
    return loaded


def silver(con) -> int:
        before = con.execute("SELECT COUNT(*) FROM mobile_events").fetchone()[0]
        con.execute((SQL_DIR / "10_silver_mobile_events.sql").read_text())
        return con.execute("SELECT COUNT(*) FROM mobile_events").fetchone()[0] - before


def identity(con) -> int:
    edges = con.execute(EDGES_SQL).fetchall()
    df = resolve(edges)
    con.register("identity_df", df)
    con.execute("CREATE OR REPLACE TABLE identity_map AS SELECT * FROM identity_df")
    con.unregister("identity_df")
    return len(df)


def profiles(con) -> int:
    con.execute((SQL_DIR / "20_customer_profiles.sql").read_text())
    return con.execute("SELECT COUNT(*) FROM customer_profiles").fetchone()[0]


def models(con) -> dict:
    out = {}
    for f in sorted((SQL_DIR / "models").glob("*.sql")):
        con.execute(f.read_text())
        table = f"model_{f.stem}"
        out[table] = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    return out


def export_parquet(con) -> str:
    """Delta-table stand-in: gold tables written back to RustFS as Parquet."""
    key = f"exports/customer_profiles/{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.parquet"
    store.ensure_parent(settings.bucket_lake, key)
    uri = store.uri(settings.bucket_lake, key)
    con.execute(f"COPY (SELECT * FROM customer_profiles) TO '{uri}' (FORMAT PARQUET)")
    return uri


def run_pipeline(con) -> dict:
    run = {"started_at": datetime.now(timezone.utc).isoformat(), "steps": {}, "errors": {}}
    steps = [("ingest_bronze", ingest), ("build_silver", silver), ("resolve_identity", identity),
             ("build_profiles", profiles), ("build_models", models), ("export_parquet", export_parquet)]
    for name, fn in steps:
        t0 = time.perf_counter()
        try:
            run["steps"][name] = {"result": fn(con), "ms": round((time.perf_counter() - t0) * 1000, 1)}
        except Exception as exc:  # noqa: BLE001
            run["errors"][name] = str(exc)
            run["steps"][name] = {"result": None, "ms": round((time.perf_counter() - t0) * 1000, 1)}
    run["finished_at"] = datetime.now(timezone.utc).isoformat()
    return run
