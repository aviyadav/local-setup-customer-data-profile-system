"""Port of the article's AWS Lambda event generator. Runs on any local FaaS."""
from __future__ import annotations
import base64
import json
import os
import random
import urllib.request
import uuid
from datetime import datetime, timezone

DATA_PLANE_URL = os.environ.get("DATA_PLANE_URL", os.environ.get("RUDDERSTACK_DATA_PLANE_URL", "http://127.0.0.1:8000")).rstrip("/")
WRITE_KEY = os.environ.get("WRITE_KEY", os.environ.get("RUDDERSTACK_WRITE_KEY", "local-dev-write-key"))

CUSTOMERS = [
    ("cust_10042", "ada@acme.dev"),
    ("cust_10043", "grace@acme.dev"),
    ("cust_10044", "linus@acme.dev"),
    ("cust_10045", "margaret@acme.dev"),
    ("cust_10046", "dennis@acme.dev"),
]
ARTICLES = [
    ("article_1042", "The Future of Generative AI", "AI"),
    ("article_1043", "Modern Data Engineering", "Data"),
    ("article_1044", "Building with Python", "Engineering"),
    ("article_1045", "Agentic Data Pipelines", "AI"),
]
EVENTS = ["Article Viewed", "Article Bookmarked", "Push Notification Clicked", "Mobile App Opened"]

# Stable anonymous id per customer -> gives identity resolution real edges to stitch.
ANON = {c: "anon_" + uuid.uuid5(uuid.NAMESPACE_URL, c).hex[:12] for c, _ in CUSTOMERS}


def generate_event() -> dict:
    customer_id, _email = random.choice(CUSTOMERS)
    article_id, title, category = random.choice(ARTICLES)
    event_name = random.choice(EVENTS)
    legacy = random.random() < 0.25          # exercises the JS->Python transformation
    anonymous_only = random.random() < 0.25  # exercises identity resolution

    props = {
        "article_id": article_id,
        "article_title": title,
        "category": category,
        "platform": random.choice(["iOS", "Android"]),
        "duration_seconds": random.randint(10, 300),
    }
    if legacy and event_name == "Article Viewed":
        event_name = "article_view"
    if legacy:
        props["articleId"] = props.pop("article_id")
        props["articleTitle"] = props.pop("article_title")

    event = {
        "messageId": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event": event_name,
        "properties": props,
        "context": {
            "app": {"name": "Acme Media", "version": "1.0.0"},
            "ip": f"203.0.113.{random.randint(1, 99)}",
        },
    }
    if anonymous_only:
        event["anonymousId"] = ANON[customer_id]
    else:
        event["userId"] = customer_id
        event["anonymousId"] = ANON[customer_id]

    if random.random() < 0.03:  # deliberately invalid -> dead-letter queue
        event.pop("event", None)
    return event


def generate_identify() -> dict:
    customer_id, email = random.choice(CUSTOMERS)
    return {
        "messageId": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "userId": customer_id,
        "anonymousId": ANON[customer_id],
        "traits": {"email": email, "phone": "+1-555-0100", "plan": "free"},
        "context": {"app": {"name": "Acme Media", "version": "1.0.0"}},
    }


def send_event(event: dict, path: str = "/v1/track") -> int:
    credentials = base64.b64encode(f"{WRITE_KEY}:".encode()).decode()
    request = urllib.request.Request(
        url=f"{DATA_PLANE_URL}{path}",
        data=json.dumps(event).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": f"Basic {credentials}"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        return response.status


def lambda_handler(event, context):
    count = max(1, min(int(event.get("count", 10)), 100))
    results = []
    for i in range(count):
        if i % 5 == 0:
            ident = generate_identify()
            results.append({"event": "identify", "userId": ident["userId"], "status": send_event(ident, "/v1/identify")})
        customer_event = generate_event()
        results.append({
            "event": customer_event.get("event"),
            "userId": customer_event.get("userId", customer_event.get("anonymousId")),
            "status": send_event(customer_event),
        })
    print(json.dumps(results))
    return {"statusCode": 200, "body": json.dumps({"events_sent": len(results)})}
