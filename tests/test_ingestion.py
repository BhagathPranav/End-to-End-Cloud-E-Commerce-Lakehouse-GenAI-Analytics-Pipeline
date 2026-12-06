"""Tests for synthetic data generator, FX API client, and Bronze ingestion."""

from __future__ import annotations

import csv
import io

from src.ingestion.data_generator import generate_batch
from src.ingestion.fx_api_client import fetch_fx_rates
from src.ingestion.lambda_handler import ingest_batch
from src.storage.s3_client import LakehouseStorage


def test_generate_batch_day1_and_day2_edge_cases():
    b1 = generate_batch("2026-01-01")
    b2 = generate_batch("2026-01-02")

    assert b1.orders_count == 30
    assert b1.customers_count == 12
    assert b2.orders_count == 30  # 24 valid + 5 bad DQ + 1 duplicate
    assert b2.customers_count == 14

    c1_rows = {r["customer_id"]: r for r in csv.DictReader(io.StringIO(b1.customers_csv))}
    c2_rows = {r["customer_id"]: r for r in csv.DictReader(io.StringIO(b2.customers_csv))}
    assert c1_rows["CUST-001"]["loyalty_tier"] == "Silver"
    assert c2_rows["CUST-001"]["loyalty_tier"] == "Gold"
    assert c2_rows["CUST-002"]["city"] == "Seattle"


def test_fx_client_offline_fallback():
    res = fetch_fx_rates(api_url="http://127.0.0.1:9/unreachable", batch_date="2026-01-01", timeout_seconds=1)
    assert res["base"] == "USD"
    assert res["is_fallback"] is True
    assert res["rates"]["USD"] == 1.0
    assert "EUR" in res["rates"]


def test_ingest_batch_writes_hive_partitioned_bronze(lakehouse_settings, monkeypatch):
    # Force fallback FX so test never relies on outbound network
    monkeypatch.setattr(
        "src.ingestion.lambda_handler.fetch_fx_rates",
        lambda api_url, batch_date: {
            "base": "USD",
            "date": batch_date,
            "source": "test_mock",
            "is_fallback": True,
            "rates": {"USD": 1.0, "EUR": 0.92, "GBP": 0.79, "INR": 83.5, "CAD": 1.36},
        },
    )
    manifest = ingest_batch("2026-01-01", settings=lakehouse_settings)
    storage = LakehouseStorage(lakehouse_settings)

    assert manifest["row_counts"]["orders"] == 30
    assert storage.exists("bronze/orders/year=2026/month=01/day=01/orders.csv")
    assert storage.exists("bronze/customers/year=2026/month=01/day=01/customers.csv")
    assert storage.exists("bronze/products/year=2026/month=01/day=01/products.csv")
    assert storage.exists("bronze/fx_rates/year=2026/month=01/day=01/fx_rates.json")
    assert storage.exists("bronze/manifests/year=2026/month=01/day=01/manifest.json")
