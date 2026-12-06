"""Storage client abstractions for LocalStack S3, AWS S3, and local filesystem."""

from src.storage.s3_client import LakehouseStorage

__all__ = ["LakehouseStorage"]
