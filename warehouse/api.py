from __future__ import annotations
import asyncio
import json
import threading
from collections import deque
from contextlib import asynccontextmanager

import pandas as pd
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import Body, FastAPI, HTTPException

from config import settings
from . import jobs
from .db import connect

RUNS: deque = deque(maxlen=50)
scheduler = AsyncIOScheduler(timezone="UTC")
STATE: dict = {}
READ_ONLY = ("select", "with", "show", "describe", "pragma", "explain")


def _query(sql: str, limit: int):
    s = sql.strip().rstrip(";")
    if not s.lower().startswith(READ_ONLY) or ";" in s:
        raise HTTPException(400, "only a single read-only statement is allowed")
    with STATE["lock"]:
        cur = STATE["con"].execute(s)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchmany(limit)
    df = pd.DataFrame(rows, columns=cols)
    return {"columns": cols,
            "rows": json.loads(df.to_json(orient="values", date_format="iso")),
            "row_count": len(df)}


def _run_pipeline():
    with STATE["lock"]:
        run = jobs.run_pipeline(STATE["con"])
    RUNS.appendleft(run)
    return run


async def _scheduled_run():
    """Coroutine job: AsyncIOScheduler awaits it (no asyncio.run inside the loop)."""
    try:
        await asyncio.to_thread(_run_pipeline)
    except Exception as exc:  # noqa: BLE001
        RUNS.appendleft({"error": str(exc)})


def _tables():
    with STATE["lock"]:
        names = [r[0] for r in STATE["con"].execute("SHOW TABLES").fetchall()]
        return [{"table": n,
                 "rows": STATE["con"].execute(f"SELECT COUNT(*) FROM {n}").fetchone()[0]}
                for n in names]


@asynccontextmanager
async def lifespan(app: FastAPI):
    STATE["con"] = connect()
    STATE["lock"] = threading.Lock()
    jobs.init_schema(STATE["con"])
    scheduler.add_job(_scheduled_run, "interval",
                      seconds=settings.ingest_interval_seconds,
                      id="warehouse-pipeline", max_instances=1, coalesce=True)
    scheduler.start()
    yield
    scheduler.shutdown(wait=False)
    STATE["con"].close()


app = FastAPI(title="Local Warehouse — DuckDB (Databricks alternative)", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    return {"ok": True, "duckdb": str(settings.duckdb_path)}


@app.post("/query")
async def query(payload: dict = Body(...)):
    return await asyncio.to_thread(_query, payload["sql"], int(payload.get("limit", 5000)))


@app.get("/tables")
def tables():
    return _tables()


@app.post("/jobs/run")
async def run_jobs():
    return await asyncio.to_thread(_run_pipeline)


@app.post("/jobs/seed")
def seed():
    with STATE["lock"]:
        return jobs.seed(STATE["con"])


@app.get("/jobs/status")
def job_status(limit: int = 10):
    return list(RUNS)[:limit]
