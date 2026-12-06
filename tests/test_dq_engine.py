"""Tests for PySpark Data Quality rules engine and quarantine routing."""

from __future__ import annotations

from pyspark.sql import functions as F

from src.spark.dq_engine import DQRule, evaluate_dq_rules


def test_evaluate_dq_rules_splits_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [
            ("ORD-1", "CUST-1", 100.0, "2026-01-01"),
            ("ORD-2", "CUST-2", -25.0, "2026-01-01"),
            ("ORD-3", None, 50.0, None),
        ],
        schema=["order_id", "customer_id", "order_amount", "order_date"],
    )

    rules = [
        DQRule("null_customer_id", F.col("customer_id").isNotNull()),
        DQRule("non_positive_order_amount", F.col("order_amount") > 0),
        DQRule("null_order_date", F.col("order_date").isNotNull()),
    ]

    valid_df, quarantine_df, metrics = evaluate_dq_rules(
        df,
        rules=rules,
        required_non_null_cols=["order_id", "customer_id", "order_amount", "order_date"],
        batch_date="2026-01-01",
        entity="orders",
        raw_rows=4,
        duplicate_rows=1,
    )

    assert metrics.raw_rows == 4
    assert metrics.duplicate_rows == 1
    assert metrics.deduped_rows == 3
    assert metrics.passed_rows == 1
    assert metrics.quarantined_rows == 2
    assert metrics.null_count == 1
    assert metrics.pass_rate_pct == 33.33

    assert [r["order_id"] for r in valid_df.collect()] == ["ORD-1"]
    q_rows = {r["order_id"]: r["quarantine_reason"] for r in quarantine_df.collect()}
    assert q_rows["ORD-2"] == "non_positive_order_amount"
    assert "null_customer_id" in q_rows["ORD-3"]
    assert "null_order_date" in q_rows["ORD-3"]
