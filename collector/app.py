from __future__ import annotations
import asyncio
import base64
import json
import uuid
from collections import Counter, deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, Header, HTTPException, Request

from config import settings
from storage import store
from .transformations import apply_transformations
from .validation import validate_event

live: deque = deque(maxlen=500)
stats: Counter = Counter()
event_counts: Counter = Counter()
violations: Counter = Counter()
seen_ids: deque = deque(maxlen=20000)
seen_set: set[str] = set()
buffers: dict[str, list] = {"lake": [], "raw": [], "rejected": []}
buf_lock = asyncio.Lock()

DESTINATIONS = [
    {"name": "lake", "target": f"{settings.bucket_lake}/staged/", "role": "DuckDB / lakehouse"},
    {"name": "raw", "target": f"{settings.bucket_raw}/events/", "role": "immutable archive (S3 dest)"},
    {"name": "rejected", "target": f"{settings.bucket_raw}/rejected/", "role": "dead letter"},
]


def check_auth(authorization: str | None) -> None:
    if not authorization or not authorization.lower().startswith("basic "):
        raise HTTPException(401, "missing Basic auth (write key as username)")
    try:
        decoded = base64.b64decode(authorization.split(" ", 1)[1]).decode()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(401, "malformed Authorization header") from exc
    if decoded.split(":", 1)[0] != settings.write_key:
        raise HTTPException(401, "invalid write key")


def envelope(e: dict, received_at: datetime) -> dict:
    """Fixed top-level schema -> DuckDB read_json never sees schema drift."""
    return {
        "messageId": e.get("messageId"),
        "type": e.get("type", "track"),
        "event": e.get("event"),
        "userId": e.get("userId"),
        "anonymousId": e.get("anonymousId"),
        "timestamp": e.get("timestamp"),
        "receivedAt": received_at.isoformat(),
        "sourceId": "mobile_app",
        "properties": e.get("properties") or {},
        "traits": e.get("traits") or {},
        "context": e.get("context") or {},
    }


def record_live(**kw) -> None:
    live.appendleft({"received_at": datetime.now(timezone.utc).isoformat(), **kw})


async def flush() -> None:
    async with buf_lock:
        pending = {k: v[:] for k, v in buffers.items()}
        for v in buffers.values():
            v.clear()
    for kind, records in pending.items():
        if not records:
            continue
        bucket, prefix = {
            "lake": (settings.bucket_lake, "staged"),
            "raw": (settings.bucket_raw, "events"),
            "rejected": (settings.bucket_raw, "rejected"),
        }[kind]
        try:
            await asyncio.to_thread(store.put_ndjson, bucket, store.event_key(prefix), records)
            stats[f"flushed_{kind}"] += len(records)
            stats["batches_written"] += 1
        except Exception as exc:  # noqa: BLE001
            stats["flush_errors"] += 1
            async with buf_lock:
                buffers[kind][:0] = records  # re-queue, at-least-once
            record_live(status="destination_error", error=str(exc), destination=kind)


async def flush_loop() -> None:
    while True:
        await asyncio.sleep(settings.flush_interval_seconds)
        await flush()


async def accept(payload: dict, kind: str = "track") -> dict:
    received_at = datetime.now(timezone.utc)
    event = dict(payload)
    event.setdefault("type", kind)
    event.setdefault("messageId", str(uuid.uuid4()))
    event.setdefault("timestamp", received_at.isoformat())
    stats["received"] += 1

    mid = event["messageId"]
    if mid in seen_set:
        stats["duplicates_dropped"] += 1
        return {"status": "duplicate", "messageId": mid}
    if len(seen_ids) == seen_ids.maxlen:
        seen_set.discard(seen_ids[0])
    seen_ids.append(mid)
    seen_set.add(mid)

    raw_copy = json.loads(json.dumps(event, default=str))
    metadata = {"source_id": "mobile_app", "received_at": received_at.isoformat()}
    try:
        transformed, applied = apply_transformations(event, metadata)
    except Exception as exc:  # noqa: BLE001
        stats["rejected"] += 1
        violations[f"transformation_error: {exc}"] += 1
        async with buf_lock:
            buffers["rejected"].append({"event": raw_copy, "_errors": [str(exc)]})
        record_live(status="rejected", messageId=mid, error=str(exc))
        return {"status": "rejected", "messageId": mid, "errors": [str(exc)]}

    who = event.get("userId") or event.get("anonymousId")
    if transformed is None:
        stats["filtered"] += 1
        record_live(status="filtered", messageId=mid, userId=who, transformations=applied)
        return {"status": "filtered", "messageId": mid}

    errors, warnings = validate_event(transformed)
    for w in warnings:
        violations[w] += 1
    if errors:
        stats["rejected"] += 1
        for e in errors:
            violations[e] += 1
        async with buf_lock:
            buffers["rejected"].append({"event": transformed, "_errors": errors})
        record_live(status="rejected", messageId=mid, userId=who, errors=errors)
        return {"status": "rejected", "messageId": mid, "errors": errors}

    async with buf_lock:
        buffers["raw"].append(raw_copy)
        buffers["lake"].append(envelope(transformed, received_at))
        pending = len(buffers["lake"])
    stats["accepted"] += 1
    event_counts[transformed.get("event") or transformed["type"]] += 1
    record_live(
        status="accepted", messageId=mid, userId=who,
        event=transformed.get("event") or transformed["type"],
        category=(transformed.get("properties") or {}).get("category"),
        transformations=applied, warnings=warnings,
    )
    if pending >= settings.flush_max_events:
        asyncio.create_task(flush())
    return {"status": "accepted", "messageId": mid, "warnings": warnings}


@asynccontextmanager
async def lifespan(app: FastAPI):
    await asyncio.to_thread(store.ensure_buckets)
    task = asyncio.create_task(flush_loop())
    yield
    task.cancel()
    await flush()


app = FastAPI(title="Local CDP Collector — RudderStack Event Stream alternative", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    return {"ok": True, "backend": settings.storage_backend}


@app.post("/v1/track")
async def track(request: Request, authorization: str | None = Header(default=None)):
    check_auth(authorization)
    return await accept(await request.json(), "track")


@app.post("/v1/identify")
async def identify(request: Request, authorization: str | None = Header(default=None)):
    check_auth(authorization)
    return await accept(await request.json(), "identify")


@app.post("/v1/batch")
async def batch(request: Request, authorization: str | None = Header(default=None)):
    check_auth(authorization)
    body = await request.json()
    return {"results": [await accept(e, e.get("type", "track")) for e in body.get("batch", [])]}


@app.post("/flush")
async def force_flush():
    await flush()
    return {"ok": True}


@app.get("/v1/events/live")
def live_events(limit: int = 100):
    return list(live)[:limit]


@app.get("/stats")
def get_stats():
    return {
        "counters": dict(stats),
        "event_counts": dict(event_counts),
        "violations": dict(violations.most_common(25)),
        "buffers": {k: len(v) for k, v in buffers.items()},
        "destinations": DESTINATIONS,
    }
