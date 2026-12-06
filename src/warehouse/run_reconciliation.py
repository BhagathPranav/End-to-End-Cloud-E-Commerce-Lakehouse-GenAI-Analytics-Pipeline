"""Execute sql/reconciliation.sql via DuckDB and fail with non-zero exit if any check fails."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from src.config.settings import Settings, get_settings
from src.warehouse.duckdb_client import create_duckdb_connection


def run_reconciliation(settings: Settings | None = None) -> pd.DataFrame:
    """Run Bronze-to-Gold reconciliation SQL and return DataFrame of daily check results."""
    cfg = settings or get_settings()
    sql_path = Path(__file__).resolve().parents[2] / "sql" / "reconciliation.sql"
    query = sql_path.read_text(encoding="utf-8")

    conn = create_duckdb_connection(cfg)
    try:
        df = conn.execute(query).fetchdf()
    finally:
        conn.close()
    return df


def main() -> None:
    df = run_reconciliation()
    if df.empty:
        raise SystemExit("Reconciliation returned 0 rows. Run the pipeline first.")

    print(df.to_string(index=False))

    failed = df[
        (df["zero_data_loss_status"] != "PASS")
        | (df["scd2_integrity_status"] != "PASS")
        | (df["referential_integrity_status"] != "PASS")
    ]
    if not failed.empty:
        raise SystemExit(
            f"Reconciliation FAILED:\n{json.dumps(failed.to_dict(orient='records'), indent=2, default=str)}"
        )
    print("\nALL RECONCILIATION CHECKS PASSED.")


if __name__ == "__main__":
    main()
