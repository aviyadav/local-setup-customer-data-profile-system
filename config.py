from __future__ import annotations
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()
ROOT = Path(__file__).resolve().parent


def _path(key: str, default: str) -> Path:
    p = Path(os.getenv(key, default))
    return p if p.is_absolute() else ROOT / p


def _int(key: str, default: int) -> int:
    return int(os.getenv(key, str(default)))


def _url(*keys: str, default: str) -> str:
    """First env var that is set wins; trailing slashes stripped."""
    for k in keys:
        v = os.getenv(k)
        if v:
            return v.rstrip("/")
    return default.rstrip("/")


class Settings:
    storage_backend = os.getenv("STORAGE_BACKEND", "rustfs").lower()
    rustfs_endpoint = os.getenv("RUSTFS_ENDPOINT", "http://127.0.0.1:9000").rstrip("/")
    rustfs_access_key = os.getenv("RUSTFS_ACCESS_KEY", "rustfsadmin")
    rustfs_secret_key = os.getenv("RUSTFS_SECRET_KEY", "rustfsadmin")
    rustfs_region = os.getenv("RUSTFS_REGION", "us-east-1")

    bucket_raw = os.getenv("BUCKET_RAW", "cdp-raw")
    bucket_lake = os.getenv("BUCKET_LAKE", "cdp-lake")
    bucket_activations = os.getenv("BUCKET_ACTIVATIONS", "cdp-activations")

    write_key = os.getenv("WRITE_KEY", "local-dev-write-key")

    # The collector *is* the data plane. DATA_PLANE_URL kept for the Lambda port.
    collector_url = _url("COLLECTOR_URL", "DATA_PLANE_URL", default="http://127.0.0.1:8000")
    warehouse_url = _url("WAREHOUSE_URL", default="http://127.0.0.1:8001")
    faas_url = _url("FAAS_URL", default="http://127.0.0.1:8002")

    local_root = _path("LOCAL_OBJECT_ROOT", "data/objectstore")
    duckdb_path = _path("DUCKDB_PATH", "data/cdp.duckdb")
    crm_path = _path("CRM_PATH", "data/marketing_app.db")
    sync_state_path = _path("SYNC_STATE_PATH", "data/reverse_etl_state.db")

    flush_max_events = _int("FLUSH_MAX_EVENTS", 40)
    flush_interval_seconds = _int("FLUSH_INTERVAL_SECONDS", 2)
    ingest_interval_seconds = _int("INGEST_INTERVAL_SECONDS", 10)
    event_interval_seconds = _int("EVENT_INTERVAL_SECONDS", 5)
    events_per_invoke = _int("EVENTS_PER_INVOKE", 12)
    events_enabled = os.getenv("EVENTS_ENABLED", "true").lower() == "true"

    @property
    def data_plane_url(self) -> str:
        """Back-compat alias."""
        return self.collector_url

    @property
    def s3_host(self) -> str:
        return self.rustfs_endpoint.split("://", 1)[-1].rstrip("/")

    @property
    def s3_use_ssl(self) -> bool:
        return self.rustfs_endpoint.startswith("https")


settings = Settings()
settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
