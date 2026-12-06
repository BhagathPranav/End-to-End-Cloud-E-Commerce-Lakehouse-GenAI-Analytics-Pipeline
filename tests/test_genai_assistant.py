"""Tests for GenAI SQL guardrails and end-to-end Text-to-SQL assistant."""

from __future__ import annotations

import pytest

from src.genai.assistant import GenAIAssistant
from src.genai.sql_guardrails import SQLValidationError, validate_and_sanitize_sql
from src.ingestion.lambda_handler import ingest_batch
from src.spark.gold_etl import run_gold_etl
from src.spark.silver_etl import run_silver_etl


@pytest.mark.parametrize(
    "unsafe_sql",
    [
        "DROP TABLE fact_orders",
        "DELETE FROM dim_customers WHERE customer_id = 'CUST-001'",
        "INSERT INTO fact_orders VALUES ('x')",
        "SELECT * FROM fact_orders; DROP TABLE dim_customers",
        "SELECT * FROM read_parquet('/etc/passwd')",
        "SELECT * FROM secret_table",
    ],
)
def test_sql_guardrails_rejects_unsafe_queries(unsafe_sql):
    with pytest.raises(SQLValidationError):
        validate_and_sanitize_sql(unsafe_sql)


def test_sql_guardrails_allows_ctes_and_appends_limit():
    sql = """
    ```sql
    WITH rev AS (
        SELECT customer_id, SUM(usd_amount) AS total_usd
        FROM fact_orders
        GROUP BY customer_id
    )
    SELECT c.loyalty_tier, SUM(r.total_usd) AS tier_rev
    FROM rev r
    JOIN dim_customers c ON r.customer_id = c.customer_id
    GROUP BY c.loyalty_tier
    ```
    """
    sanitized = validate_and_sanitize_sql(sql, default_limit=50)
    assert "LIMIT 50" in sanitized.upper()


def test_genai_assistant_end_to_end_mock(spark, lakehouse_settings, monkeypatch):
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
    for d in ("2026-01-01", "2026-01-02"):
        ingest_batch(d, settings=lakehouse_settings)
        run_silver_etl(spark, d, settings=lakehouse_settings)
        run_gold_etl(spark, d, settings=lakehouse_settings)

    assistant = GenAIAssistant(settings=lakehouse_settings)

    r1 = assistant.ask("Which loyalty tier generated the most USD revenue?")
    assert not r1.data.empty
    assert "loyalty_tier" in r1.data.columns
    assert "Returned" in r1.insight

    r2 = assistant.ask("Show quarantine reasons for failed orders")
    assert not r2.data.empty
    assert "quarantine_reason" in r2.data.columns

    r3 = assistant.ask("Show SCD2 history for customers who changed tier")
    assert not r3.data.empty
    assert "effective_start_date" in r3.data.columns
