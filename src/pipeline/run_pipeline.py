"""CLI orchestrator running Bronze Ingestion -> Silver/DQ -> Gold Star Schema."""

from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from typing import Any

from src.config.settings import Settings, get_settings
from src.ingestion.lambda_handler import ingest_batch
from src.spark.gold_etl import run_gold_etl
from src.spark.silver_etl import run_silver_etl
from src.spark.spark_session import build_spark_session


def run_for_date(
    batch_date: str,
    stage: str = "all",
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Run requested pipeline stages (ingest, silver, gold, all) for one batch_date."""
    cfg = settings or get_settings()
    summary: dict[str, Any] = {"batch_date": batch_date}

    if stage in ("all", "ingest"):
        summary["ingestion"] = ingest_batch(batch_date=batch_date, settings=cfg)

    if stage in ("all", "silver", "gold"):
        spark = build_spark_session(settings=cfg)
        try:
            if stage in ("all", "silver"):
                summary["silver"] = run_silver_etl(spark, batch_date=batch_date, settings=cfg)
            if stage in ("all", "gold"):
                summary["gold"] = run_gold_etl(spark, batch_date=batch_date, settings=cfg)
        finally:
            spark.stop()

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run E-Commerce Medallion Pipeline")
    parser.add_argument("--date", help="Single batch date (YYYY-MM-DD)")
    parser.add_argument("--start-date", help="Backfill start date (YYYY-MM-DD)")
    parser.add_argument("--end-date", help="Backfill end date (YYYY-MM-DD)")
    parser.add_argument(
        "--stage",
        choices=["all", "ingest", "silver", "gold"],
        default="all",
        help="Pipeline stage(s) to execute",
    )
    args = parser.parse_args()

    if args.date:
        dates = [args.date]
    elif args.start_date and args.end_date:
        cur = date.fromisoformat(args.start_date)
        end = date.fromisoformat(args.end_date)
        dates = []
        while cur <= end:
            dates.append(cur.isoformat())
            cur += timedelta(days=1)
    else:
        dates = ["2026-01-01"]

    results = [run_for_date(d, stage=args.stage) for d in dates]
    print(json.dumps(results, indent=2, default=str))


if __name__ == "__main__":
    main()
