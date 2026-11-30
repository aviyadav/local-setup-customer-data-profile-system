from __future__ import annotations
import hashlib
from typing import Callable

CATEGORY_MAP = {"ai": "AI", "data": "Data", "engineering": "Engineering"}


def normalize(event: dict, metadata: dict) -> dict | None:
    """Direct port of the article's JavaScript transformEvent()."""
    props = event.get("properties") or {}
    event["properties"] = props
    if event.get("event") == "article_view":
        event["event"] = "Article Viewed"
    if props.get("articleId") is not None:
        props["article_id"] = props.pop("articleId")
    if props.get("articleTitle") is not None:
        props["article_title"] = props.pop("articleTitle")
    props["source_system"] = "acme_mobile_app"
    return event


def enrich(event: dict, metadata: dict) -> dict | None:
    props = event.setdefault("properties", {})
    if props.get("category"):
        raw = str(props["category"]).strip()
        props["category"] = CATEGORY_MAP.get(raw.lower(), raw)
    if props.get("duration_seconds") is not None:
        try:
            props["duration_seconds"] = max(0, int(props["duration_seconds"]))
        except (TypeError, ValueError):
            props["duration_seconds"] = None
    ctx = event.setdefault("context", {})
    ctx.setdefault("app", {"name": "Acme Media", "version": "unknown"})
    ctx["collector"] = {"name": "local-cdp", "version": "1.0.0"}
    return event


def mask_pii(event: dict, metadata: dict) -> dict | None:
    traits = event.get("traits") or {}
    if traits.get("email"):
        email = str(traits["email"]).strip().lower()
        traits["email"] = email
        traits["email_sha256"] = hashlib.sha256(email.encode()).hexdigest()
    traits.pop("phone", None)                      # drop, don't ship
    ctx = event.get("context") or {}
    if ctx.get("ip"):
        ctx["ip"] = "0.0.0.0"                      # truncate/mask
    event["traits"] = traits
    return event


def drop_test_traffic(event: dict, metadata: dict) -> dict | None:
    if str(event.get("userId", "")).startswith("test_"):
        return None                                # returning None filters the event
    return event


PIPELINE: list[Callable] = [normalize, enrich, mask_pii, drop_test_traffic]


def apply_transformations(event: dict, metadata: dict) -> tuple[dict | None, list[str]]:
    applied: list[str] = []
    for fn in PIPELINE:
        event = fn(event, metadata)
        applied.append(fn.__name__)
        if event is None:
            return None, applied
    return event, applied
