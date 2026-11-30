from __future__ import annotations
import signal
import subprocess
import sys
import time

import requests

from config import settings
from storage import store

PROCS = [
    ("collector", [sys.executable, "-m", "uvicorn", "collector.app:app", "--port", "8000", "--log-level", "warning"]),
    ("warehouse", [sys.executable, "-m", "uvicorn", "warehouse.api:app", "--port", "8001", "--log-level", "warning"]),
    ("faas",      [sys.executable, "-m", "uvicorn", "faas.runtime:app", "--port", "8002", "--log-level", "warning"]),
    ("dashboard", [sys.executable, "-m", "streamlit", "run", "dashboard/app.py",
                   "--server.port", "8501", "--server.headless", "true",
                   "--server.fileWatcherType", "none"]),
]


def wait(url: str, timeout: int = 60) -> bool:
    for _ in range(timeout * 2):
        try:
            if requests.get(url, timeout=2).ok:
                return True
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)
    return False


def main() -> None:
    store.ensure_buckets()
    print(f"storage backend: {settings.storage_backend}")
    children = []
    try:
        for name, cmd in PROCS:
            children.append((name, subprocess.Popen(cmd)))
            print(f"started {name}")
        assert wait(f"{settings.collector_url}/healthz"), "collector failed to start"
        assert wait(f"{settings.warehouse_url}/healthz"), "warehouse failed to start"
        requests.post(f"{settings.warehouse_url}/jobs/seed", timeout=60)
        print("\n  dashboard  http://localhost:8501")
        print("  collector  http://localhost:8000/docs")
        print("  warehouse  http://localhost:8001/docs")
        print("  faas       http://localhost:8002/docs\n")
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        for _, p in children:
            p.send_signal(signal.SIGTERM)
        for _, p in children:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()


if __name__ == "__main__":
    main()
