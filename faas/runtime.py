from __future__ import annotations
import asyncio
import io
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager, redirect_stdout
from datetime import datetime, timezone

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from fastapi import Body, FastAPI, HTTPException

from config import settings
from functions import mobile_events

FUNCTIONS = {"mobile_events": mobile_events.lambda_handler}
INVOCATIONS: deque = deque(maxlen=200)
scheduler = AsyncIOScheduler(timezone="UTC")
_lock = asyncio.Lock()  # one concurrent execution, like a single Lambda sandbox


async def invoke(name: str, payload: dict) -> dict:
    fn = FUNCTIONS.get(name)
    if fn is None:
        raise HTTPException(404, f"unknown function '{name}'")
    ctx = {
        "function_name": name,
        "request_id": str(uuid.uuid4()),
        "invoked_at": datetime.now(timezone.utc).isoformat(),
        "memory_limit_mb": 128,
    }
    buf, t0 = io.StringIO(), time.perf_counter()
    async with _lock:
        try:
            with redirect_stdout(buf):
                result = await asyncio.wait_for(asyncio.to_thread(fn, payload, ctx), timeout=60)
            status, error = "ok", None
        except Exception as exc:  # noqa: BLE001
            result, status, error = None, "error", repr(exc)
    record = {
        **ctx,
        "status": status,
        "error": error,
        "duration_ms": round((time.perf_counter() - t0) * 1000, 1),
        "result": result,
        "logs": buf.getvalue()[-4000:],
    }
    INVOCATIONS.appendleft(record)
    return record


async def _scheduled(name: str, payload: dict):
    await invoke(name, payload)


@asynccontextmanager
async def lifespan(app: FastAPI):
    if settings.events_enabled:
        scheduler.add_job(
            _scheduled, "interval", seconds=settings.event_interval_seconds,
            id="mobile-events", args=["mobile_events", {"count": settings.events_per_invoke}],
            max_instances=1, coalesce=True,
        )
    scheduler.start()
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(title="Local FaaS — AWS Lambda alternative", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    return {"ok": True, "functions": list(FUNCTIONS)}


@app.get("/functions")
def functions():
    return {"functions": list(FUNCTIONS)}


@app.post("/invoke/{name}")
async def http_invoke(name: str, payload: dict = Body(default_factory=dict)):
    return await invoke(name, payload)


@app.get("/invocations")
def invocations(limit: int = 25):
    return list(INVOCATIONS)[:limit]


@app.get("/schedules")
def schedules():
    return [{"id": j.id, "trigger": str(j.trigger), "next_run": str(j.next_run_time)} for j in scheduler.get_jobs()]


@app.post("/schedules/{job_id}/{action}")
def control(job_id: str, action: str):
    if action == "pause":
        scheduler.pause_job(job_id)
    elif action == "resume":
        scheduler.resume_job(job_id)
    else:
        raise HTTPException(400, "action must be pause|resume")
    return {"job": job_id, "action": action}
