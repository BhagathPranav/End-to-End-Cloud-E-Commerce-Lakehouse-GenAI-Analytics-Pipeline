"""End-to-end SQL reconciliation and KPI analytics verification via DuckDB."""

from __future__ import annotations

from pathlib import Path

from src.ingestion.lambda_handler import ingest_batch
from src.spark.gold_etl import run_gold_etl
from src.spark.silver_etl import run_silver_etl
from src.warehouse.duckdb_client import create_duckdb_connection
from src.warehouse.run_reconciliation import run_reconciliation


def test_full_backfill_reconciliation_and_kpis(spark, lakehouse_settings, monkeypatch):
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

    for d in ("2026-01-01", "2026-01-02", "2026-01-03"):
        ingest_batch(d, settings=lakehouse_settings)
        run_silver_etl(spark, d, settings=lakehouse_settings)
        run_gold_etl(spark, d, settings=lakehouse_settings)

    rec_df = run_reconciliation(settings=lakehouse_settings)
    assert len(rec_df) == 3
    assert (rec_df["zero_data_loss_status"] == "PASS").all()
    assert (rec_df["scd2_integrity_status"] == "PASS").all()
    assert (rec_df["referential_integrity_status"] == "PASS").all()

    # Verify KPI SQL statements execute cleanly in DuckDB
    kpi_sql = (Path(__file__).resolve().parents[1] / "sql" / "kpi_analytics.sql").read_text(
        encoding="utf-8"
    )
    statements = [s.strip() for s in kpi_sql.split(";") if s.strip() and not s.strip().startswith("--")]
    conn = create_duckdb_connection(lakehouse_settings)
    try:
        for stmt in statements:
            res = conn.execute(stmt).fetchdf()
            assert not res.empty
    finally:
        conn.close()
