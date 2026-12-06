"""AWS Lambda & local CLI handler for ingesting raw CSVs + FX JSON into Bronze S3."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from src.config.settings import Settings, get_settings
from src.ingestion.data_generator import generate_batch
from src.ingestion.fx_api_client import fetch_fx_rates
from src.storage.s3_client import LakehouseStorage


def ingest_batch(batch_date: str, settings: Settings | None = None) -> dict[str, Any]:
    """Generate/fetch raw e-commerce files and store partitioned objects in Bronze."""
    cfg = settings or get_settings()
    storage = LakehouseStorage(cfg)
    storage.ensure_bucket()

    partition = cfg.hive_partition_subpath(batch_date)
    batch = generate_batch(batch_date)
    fx_payload = fetch_fx_rates(api_url=cfg.fx_api_url, batch_date=batch_date)

    files = {
        f"bronze/customers/{partition}/customers.csv": (batch.customers_csv.encode("utf-8"), "text/csv"),
        f"bronze/products/{partition}/products.csv": (batch.products_csv.encode("utf-8"), "text/csv"),
        f"bronze/orders/{partition}/orders.csv": (batch.orders_csv.encode("utf-8"), "text/csv"),
        f"bronze/fx_rates/{partition}/fx_rates.json": (
            json.dumps(fx_payload, indent=2).encode("utf-8"),
            "application/json",
        ),
    }

    uploaded_uris: dict[str, str] = {}
    checksums: dict[str, str] = {}
    for key, (raw_bytes, ctype) in files.items():
        uploaded_uris[key] = storage.put_bytes(key, raw_bytes, content_type=ctype)
        checksums[key] = hashlib.sha256(raw_bytes).hexdigest()

    manifest = {
        "batch_date": batch_date,
        "ingested_at": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "storage_backend": cfg.storage_backend,
        "row_counts": {
            "customers": batch.customers_count,
            "products": batch.products_count,
            "orders": batch.orders_count,
        },
        "fx_source": fx_payload["source"],
        "fx_is_fallback": fx_payload["is_fallback"],
        "checksums": checksums,
        "uris": uploaded_uris,
    }
    manifest_key = f"bronze/manifests/{partition}/manifest.json"
    manifest_uri = storage.put_bytes(
        manifest_key, json.dumps(manifest, indent=2).encode("utf-8"), content_type="application/json"
    )
    manifest["manifest_uri"] = manifest_uri
    return manifest


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """AWS Lambda entrypoint triggered by EventBridge or manual invocation."""
    batch_date = (event or {}).get("batch_date") or datetime.now(UTC).strftime("%Y-%m-%d")
    result = ingest_batch(batch_date=batch_date)
    return {
        "statusCode": 200,
        "body": json.dumps(result),
    }
