from __future__ import annotations
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import requests
from config import settings
from storage import store

print(f"backend={settings.storage_backend} endpoint={settings.rustfs_endpoint}")
store.ensure_buckets()
print("buckets:", store.buckets)

key = "_healthcheck/ping.txt"
store.put_bytes(settings.bucket_raw, key, b"ok", "text/plain")
assert store.get_bytes(settings.bucket_raw, key) == b"ok", "read-back mismatch"
print("boto3 put/get OK ->", store.uri(settings.bucket_raw, key))

try:
    r = requests.post(f"{settings.warehouse_url}/query",
                      json={"sql": f"SELECT file FROM glob('s3://{settings.bucket_raw}/**') LIMIT 5"},
                      timeout=30)
    r.raise_for_status()
    print("DuckDB httpfs OK ->", r.json()["rows"])
except Exception as exc:  # noqa: BLE001
    print("DuckDB check skipped/failed (is the warehouse running?):", exc)
