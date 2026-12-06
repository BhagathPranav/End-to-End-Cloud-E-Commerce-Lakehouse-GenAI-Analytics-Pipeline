"""Unified storage client supporting LocalStack S3, AWS S3, and local_fs."""

from __future__ import annotations

from pathlib import Path

import boto3
from botocore.exceptions import ClientError

from src.config.settings import Settings


class LakehouseStorage:
    """Read/write/list objects uniformly across S3 (LocalStack/AWS) and local_fs."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._s3 = None
        if settings.is_s3:
            kwargs = {
                "region_name": settings.aws_region,
                "aws_access_key_id": settings.aws_access_key_id,
                "aws_secret_access_key": settings.aws_secret_access_key,
            }
            if settings.storage_backend == "localstack":
                kwargs["endpoint_url"] = settings.localstack_endpoint
            self._s3 = boto3.client("s3", **kwargs)

    def ensure_bucket(self) -> None:
        """Create the target S3 bucket or local base directory if it does not exist."""
        if not self.settings.is_s3:
            Path(self.settings.local_data_dir).mkdir(parents=True, exist_ok=True)
            return

        assert self._s3 is not None
        try:
            self._s3.head_bucket(Bucket=self.settings.s3_bucket)
        except ClientError:
            create_kwargs = {"Bucket": self.settings.s3_bucket}
            if self.settings.aws_region != "us-east-1":
                create_kwargs["CreateBucketConfiguration"] = {
                    "LocationConstraint": self.settings.aws_region
                }
            self._s3.create_bucket(**create_kwargs)

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> str:
        """Write raw bytes to S3 key or local filesystem and return the full URI."""
        clean_key = key.lstrip("/")
        if not self.settings.is_s3:
            target = Path(self.settings.local_data_dir) / clean_key
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            return str(target.resolve())

        assert self._s3 is not None
        self.ensure_bucket()
        self._s3.put_object(
            Bucket=self.settings.s3_bucket,
            Key=clean_key,
            Body=data,
            ContentType=content_type,
        )
        return f"s3://{self.settings.s3_bucket}/{clean_key}"

    def get_bytes(self, key: str) -> bytes:
        """Read raw bytes from S3 key or local filesystem."""
        clean_key = key.lstrip("/")
        if not self.settings.is_s3:
            return (Path(self.settings.local_data_dir) / clean_key).read_bytes()

        assert self._s3 is not None
        resp = self._s3.get_object(Bucket=self.settings.s3_bucket, Key=clean_key)
        return resp["Body"].read()

    def exists(self, prefix_or_key: str) -> bool:
        """Check whether an object or directory/prefix has at least one file."""
        clean = prefix_or_key.lstrip("/")
        if not self.settings.is_s3:
            target = Path(self.settings.local_data_dir) / clean
            if target.is_file():
                return True
            if target.is_dir():
                return any(p.is_file() for p in target.rglob("*"))
            return False

        assert self._s3 is not None
        resp = self._s3.list_objects_v2(
            Bucket=self.settings.s3_bucket, Prefix=clean, MaxKeys=1
        )
        return resp.get("KeyCount", 0) > 0

    def list_keys(self, prefix: str = "") -> list[str]:
        """List all object keys under the given prefix."""
        clean = prefix.lstrip("/")
        if not self.settings.is_s3:
            base = Path(self.settings.local_data_dir)
            root = base / clean
            if not root.exists():
                return []
            if root.is_file():
                return [clean]
            return sorted(str(p.relative_to(base)) for p in root.rglob("*") if p.is_file())

        assert self._s3 is not None
        paginator = self._s3.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self.settings.s3_bucket, Prefix=clean):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        return sorted(keys)
