"""Tests for SCD Type 2 historical tracking, point-in-time joins, and idempotency."""

from __future__ import annotations

from pyspark.sql import functions as F

from src.ingestion.lambda_handler import ingest_batch
from src.spark.gold_etl import run_gold_etl
from src.spark.silver_etl import run_silver_etl


def _mock_fx(monkeypatch):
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


def test_scd2_and_idempotent_reruns(spark, lakehouse_settings, monkeypatch):
    _mock_fx(monkeypatch)

    # Day 1 baseline
    ingest_batch("2026-01-01", settings=lakehouse_settings)
    run_silver_etl(spark, "2026-01-01", settings=lakehouse_settings)
    run_gold_etl(spark, "2026-01-01", settings=lakehouse_settings)

    # Day 2 incremental (SCD2 updates + DQ failures + duplicate order)
    ingest_batch("2026-01-02", settings=lakehouse_settings)
    silver_res_1 = run_silver_etl(spark, "2026-01-02", settings=lakehouse_settings)
    gold_res_1 = run_gold_etl(spark, "2026-01-02", settings=lakehouse_settings)

    order_metrics = next(m for m in silver_res_1["metrics"] if m["entity"] == "orders")
    assert order_metrics["raw_rows"] == 30
    assert order_metrics["duplicate_rows"] == 1
    assert order_metrics["passed_rows"] == 24
    assert order_metrics["quarantined_rows"] == 5

    dim_c = spark.read.parquet(lakehouse_settings.spark_uri("gold/dim_customers"))
    cust1_versions = (
        dim_c.filter(F.col("customer_id") == "CUST-001")
        .orderBy("effective_start_date")
        .collect()
    )
    assert len(cust1_versions) == 2
    assert cust1_versions[0]["loyalty_tier"] == "Silver"
    assert cust1_versions[0]["is_current"] is False
    assert str(cust1_versions[0]["effective_end_date"]) == "2026-01-02"
    assert cust1_versions[1]["loyalty_tier"] == "Gold"
    assert cust1_versions[1]["is_current"] is True
    assert str(cust1_versions[1]["effective_end_date"]) == "9999-12-31"

    # Re-run Day 2 Silver & Gold to verify 100% idempotency
    run_silver_etl(spark, "2026-01-02", settings=lakehouse_settings)
    gold_res_2 = run_gold_etl(spark, "2026-01-02", settings=lakehouse_settings)

    assert gold_res_1["fact_orders_written"] == gold_res_2["fact_orders_written"] == 24
    assert gold_res_1["dim_customers_total"] == gold_res_2["dim_customers_total"]

    fact_df = spark.read.parquet(lakehouse_settings.spark_uri("gold/fact_orders"))
    # 30 orders on Day 1 + 24 valid orders on Day 2 = 54 total
    assert fact_df.count() == 54
    assert fact_df.filter(F.col("customer_sk").isNull()).count() == 0
