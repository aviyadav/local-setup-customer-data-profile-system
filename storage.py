from __future__ import annotations
import json
import uuid
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from config import settings


class ObjectStore:
    """RustFS (S3 API) with a local-filesystem fallback. Same keys either way."""

    def __init__(self) -> None:
        self.backend = settings.storage_backend
        self.buckets = [settings.bucket_raw, settings.bucket_lake, settings.bucket_activations]
        if self.backend == "rustfs":
            self.s3 = boto3.client(
                "s3",
                endpoint_url=settings.rustfs_endpoint,
                aws_access_key_id=settings.rustfs_access_key,
                aws_secret_access_key=settings.rustfs_secret_key,
                region_name=settings.rustfs_region,
                config=Config(
                    signature_version="s3v4",
                    retries={"max_attempts": 3, "mode": "standard"},
                    request_checksum_calculation="when_required",
                    response_checksum_validation="when_required",
                    s3={"addressing_style": "path"},
                ),
            )
        else:
            self.s3 = None
            settings.local_root.mkdir(parents=True, exist_ok=True)

    def _path(self, bucket: str, key: str):
        return settings.local_root / bucket / key

    def ensure_buckets(self) -> None:
        for b in self.buckets:
            if self.s3:
                try:
                    self.s3.head_bucket(Bucket=b)
                except ClientError:
                    self.s3.create_bucket(Bucket=b)
            else:
                (settings.local_root / b).mkdir(parents=True, exist_ok=True)

    def uri(self, bucket: str, key: str) -> str:
        """What DuckDB should read/write."""
        return f"s3://{bucket}/{key}" if self.s3 else str(self._path(bucket, key))

    def ensure_parent(self, bucket: str, key: str) -> None:
        if not self.s3:
            self._path(bucket, key).parent.mkdir(parents=True, exist_ok=True)

    def put_bytes(self, bucket: str, key: str, body: bytes, content_type="application/octet-stream") -> str:
        if self.s3:
            self.s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)
        else:
            p = self._path(bucket, key)
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(body)
        return self.uri(bucket, key)

    def put_ndjson(self, bucket: str, key: str, records: list[dict]) -> str:
        body = ("\n".join(json.dumps(r, separators=(",", ":"), default=str) for r in records) + "\n").encode()
        return self.put_bytes(bucket, key, body, "application/x-ndjson")

    def get_bytes(self, bucket: str, key: str) -> bytes:
        if self.s3:
            return self.s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return self._path(bucket, key).read_bytes()

    def read_ndjson(self, bucket: str, key: str) -> list[dict]:
        return [json.loads(l) for l in self.get_bytes(bucket, key).decode().splitlines() if l.strip()]

    def list_keys(self, bucket: str, prefix: str = "") -> list[str]:
        if self.s3:
            keys, token = [], None
            while True:
                kw = {"Bucket": bucket, "Prefix": prefix}
                if token:
                    kw["ContinuationToken"] = token
                resp = self.s3.list_objects_v2(**kw)
                keys += [o["Key"] for o in resp.get("Contents", [])]
                if resp.get("IsTruncated"):
                    token = resp["NextContinuationToken"]
                else:
                    break
            return sorted(keys)
        base = settings.local_root / bucket
        if not base.exists():
            return []
        return sorted(str(p.relative_to(base)) for p in base.glob(prefix + "**/*") if p.is_file())

    @staticmethod
    def event_key(prefix: str, ext: str = "ndjson") -> str:
        now = datetime.now(timezone.utc)
        return f"{prefix}/dt={now:%Y-%m-%d}/hour={now:%H}/{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}.{ext}"


store = ObjectStore()
