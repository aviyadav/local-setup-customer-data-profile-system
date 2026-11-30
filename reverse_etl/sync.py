from __future__ import annotations
import argparse
import csv
import hashlib
import io
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml

from config import settings
from storage import store

CONFIG = Path(__file__).parent / "syncs.yaml"


def load_syncs() -> list[dict]:
    return yaml.safe_load(CONFIG.read_text())["syncs"]


def warehouse_query(sql: str) -> list[dict]:
    r = requests.post(f"{settings.warehouse_url}/query", json={"sql": sql, "limit": 100000}, timeout=120)
    r.raise_for_status()
    d = r.json()
    return [dict(zip(d["columns"], row)) for row in d["rows"]]


def _state() -> sqlite3.Connection:
    settings.sync_state_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(settings.sync_state_path)
    con.execute("CREATE TABLE IF NOT EXISTS record_state (sync TEXT, record_key TEXT, hash TEXT, synced_at TEXT, PRIMARY KEY (sync, record_key))")
    con.execute("CREATE TABLE IF NOT EXISTS sync_runs (sync TEXT, started_at TEXT, records INT, changed INT, delivered INT, destination TEXT, status TEXT, error TEXT)")
    return con


def _crm() -> sqlite3.Connection:
    settings.crm_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(settings.crm_path)
    con.execute("""CREATE TABLE IF NOT EXISTS audience_members (
        sync_name TEXT, record_key TEXT, customer_id TEXT, email TEXT, audience TEXT,
        campaign TEXT, payload JSON, synced_at TEXT, PRIMARY KEY (sync_name, record_key))""")
    return con


def read_crm() -> list[dict]:
    con = _crm()
    con.row_factory = sqlite3.Row
    return [dict(r) for r in con.execute("SELECT * FROM audience_members ORDER BY synced_at DESC")]


def sync_history(limit: int = 25) -> list[dict]:
    con = _state()
    con.row_factory = sqlite3.Row
    return [dict(r) for r in con.execute("SELECT * FROM sync_runs ORDER BY started_at DESC LIMIT ?", (limit,))]


def run_sync(cfg: dict) -> dict:
    started = datetime.now(timezone.utc).isoformat()
    name, dest = cfg["name"], cfg["destination"]
    state = _state()
    try:
        rows = warehouse_query(f"SELECT * FROM {cfg['model']}")
        known = dict(state.execute("SELECT record_key, hash FROM record_state WHERE sync=?", (name,)).fetchall())
        changed, now = [], datetime.now(timezone.utc).isoformat()
        for row in rows:
            key = "|".join(str(row.get(k)) for k in cfg["record_key"])
            mapped = {out: row.get(src) for out, src in cfg["mapping"].items()}
            digest = hashlib.sha256(json.dumps(mapped, sort_keys=True, default=str).encode()).hexdigest()
            if known.get(key) != digest:
                changed.append((key, mapped, digest))

        if dest["type"] == "sqlite":
            crm = _crm()
            crm.executemany("""INSERT INTO audience_members VALUES (?,?,?,?,?,?,?,?)
                               ON CONFLICT(sync_name, record_key) DO UPDATE SET
                                 customer_id=excluded.customer_id, email=excluded.email,
                                 audience=excluded.audience, campaign=excluded.campaign,
                                 payload=excluded.payload, synced_at=excluded.synced_at""",
                            [(name, k, m.get("customer_id"), m.get("email"), m.get("audience"),
                              m.get("campaign"), json.dumps(m, default=str), now) for k, m, _ in changed])
            crm.commit()
        elif dest["type"] == "webhook":
            for _, m, _ in changed:
                requests.post(dest["url"], json=m, timeout=15).raise_for_status()
        else:
            raise ValueError(f"unsupported destination {dest['type']}")

        if cfg.get("export_csv") and changed:
            buf = io.StringIO()
            writer = csv.DictWriter(buf, fieldnames=list(cfg["mapping"]))
            writer.writeheader()
            writer.writerows(m for _, m, _ in changed)
            store.put_bytes(settings.bucket_activations,
                            f"{name}/{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.csv",
                            buf.getvalue().encode(), "text/csv")

        state.executemany("INSERT OR REPLACE INTO record_state VALUES (?,?,?,?)",
                          [(name, k, h, now) for k, _, h in changed])
        state.execute("INSERT INTO sync_runs VALUES (?,?,?,?,?,?,?,?)",
                      (name, started, len(rows), len(changed), len(changed), dest["type"], "ok", None))
        state.commit()
        return {"sync": name, "records": len(rows), "delivered": len(changed), "status": "ok"}
    except Exception as exc:  # noqa: BLE001
        state.execute("INSERT INTO sync_runs VALUES (?,?,?,?,?,?,?,?)",
                      (name, started, 0, 0, 0, dest.get("type", "?"), "error", str(exc)))
        state.commit()
        return {"sync": name, "status": "error", "error": str(exc)}
    finally:
        state.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--name")
    ap.add_argument("--all", action="store_true")
    args = ap.parse_args()
    for cfg in load_syncs():
        if args.all or cfg["name"] == args.name:
            print(json.dumps(run_sync(cfg), indent=2))


if __name__ == "__main__":
    main()
