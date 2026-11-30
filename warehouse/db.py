from __future__ import annotations
import duckdb
from config import settings


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(settings.duckdb_path))
    con.execute("SET TimeZone='UTC'")
    for ext in ("httpfs", "json"):
        try:
            con.execute(f"INSTALL {ext}; LOAD {ext};")
        except Exception as exc:  # noqa: BLE001  (autoload covers newer DuckDB)
            print(f"[duckdb] extension {ext}: {exc}")
    if settings.storage_backend == "rustfs":
        con.execute(f"""
            CREATE OR REPLACE SECRET rustfs_secret (
                TYPE s3, PROVIDER config,
                KEY_ID '{settings.rustfs_access_key}',
                SECRET '{settings.rustfs_secret_key}',
                ENDPOINT '{settings.s3_host}',
                REGION '{settings.rustfs_region}',
                USE_SSL {str(settings.s3_use_ssl).lower()},
                URL_STYLE 'path'
            )
        """)
    return con
