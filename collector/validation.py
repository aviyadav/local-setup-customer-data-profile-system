from __future__ import annotations
from datetime import datetime

TRACKING_PLAN = {
    "Article Viewed": ["article_id", "category", "platform"],
    "Article Bookmarked": ["article_id"],
    "Push Notification Clicked": [],
    "Mobile App Opened": ["platform"],
}


def validate_event(event: dict) -> tuple[list[str], list[str]]:
    """Returns (errors -> dead letter, warnings -> governance dashboard)."""
    errors: list[str] = []
    warnings: list[str] = []
    etype = event.get("type", "track")

    if etype == "track":
        name = event.get("event")
        if not isinstance(name, str) or not name.strip():
            errors.append("track.event missing or not a string")
        elif name not in TRACKING_PLAN:
            warnings.append(f"event '{name}' not in tracking plan")

    if not event.get("userId") and not event.get("anonymousId"):
        errors.append("either userId or anonymousId is required")
    if not event.get("messageId"):
        errors.append("messageId required for deduplication")

    ts = event.get("timestamp")
    if ts:
        try:
            datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        except ValueError:
            errors.append("timestamp is not ISO-8601")
    else:
        warnings.append("timestamp missing; collector time used")

    props = event.get("properties") or {}
    if not isinstance(props, dict):
        errors.append("properties must be an object")
    else:
        for req in TRACKING_PLAN.get(event.get("event"), []):
            if req not in props:
                warnings.append(f"missing recommended property '{req}'")
    return errors, warnings
