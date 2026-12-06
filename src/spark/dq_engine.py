"""Automated Data Quality rules engine, quarantine routing, and audit logging."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config.settings import Settings

logger = logging.getLogger(__name__)

VALID_CURRENCIES = ["USD", "EUR", "GBP", "INR", "CAD", "JPY"]


@dataclass
class DQRule:
    """Named Data Quality rule where condition evaluates True for valid rows."""

    name: str
    valid_expr: Column


@dataclass
class DQMetrics:
    """Summary DQ audit record written per (batch_date, entity)."""

    batch_date: str
    entity: str
    raw_rows: int
    duplicate_rows: int
    deduped_rows: int
    passed_rows: int
    quarantined_rows: int
    null_count: int
    pass_rate_pct: float
    run_timestamp: str


def evaluate_dq_rules(
    df: DataFrame,
    rules: Sequence[DQRule],
    required_non_null_cols: Sequence[str],
    batch_date: str,
    entity: str,
    raw_rows: int,
    duplicate_rows: int,
) -> tuple[DataFrame, DataFrame, DQMetrics]:
    """Split a deduplicated DataFrame into (valid_df, quarantine_df, DQMetrics)."""
    deduped_rows = df.count()

    # Count rows with at least one null in required columns
    if required_non_null_cols:
        any_null_cond = F.lit(False)
        for col_name in required_non_null_cols:
            c = F.col(col_name)
            any_null_cond = any_null_cond | c.isNull() | (F.trim(c.cast("string")) == "")
        null_count = df.filter(any_null_cond).count()
    else:
        null_count = 0

    if not rules:
        return df, df.limit(0).withColumn("quarantine_reason", F.lit("")), DQMetrics(
            batch_date=batch_date,
            entity=entity,
            raw_rows=raw_rows,
            duplicate_rows=duplicate_rows,
            deduped_rows=deduped_rows,
            passed_rows=deduped_rows,
            quarantined_rows=0,
            null_count=null_count,
            pass_rate_pct=100.0,
            run_timestamp=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )

    reason_cols = [
        F.when(
            rule.valid_expr.isNull() | (~rule.valid_expr),
            F.lit(rule.name),
        ).otherwise(F.lit(""))
        for rule in rules
    ]
    annotated = df.withColumn(
        "quarantine_reason",
        F.concat_ws("; ", F.array_remove(F.array(*reason_cols), "")),
    )

    valid_df = annotated.filter(F.col("quarantine_reason") == "").drop("quarantine_reason")
    quarantine_df = annotated.filter(F.col("quarantine_reason") != "")

    passed_rows = valid_df.count()
    quarantined_rows = quarantine_df.count()
    pass_rate = round((passed_rows / deduped_rows) * 100.0, 2) if deduped_rows > 0 else 100.0

    metrics = DQMetrics(
        batch_date=batch_date,
        entity=entity,
        raw_rows=raw_rows,
        duplicate_rows=duplicate_rows,
        deduped_rows=deduped_rows,
        passed_rows=passed_rows,
        quarantined_rows=quarantined_rows,
        null_count=null_count,
        pass_rate_pct=pass_rate,
        run_timestamp=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    return valid_df, quarantine_df, metrics


def write_dq_audit_log(
    spark: SparkSession,
    metrics_list: Sequence[DQMetrics],
    settings: Settings,
) -> None:
    """Persist DQMetrics idempotently to Parquet audit table and optionally PostgreSQL."""
    if not metrics_list:
        return

    schema = T.StructType([
        T.StructField("batch_date", T.StringType(), False),
        T.StructField("entity", T.StringType(), False),
        T.StructField("raw_rows", T.LongType(), False),
        T.StructField("duplicate_rows", T.LongType(), False),
        T.StructField("deduped_rows", T.LongType(), False),
        T.StructField("passed_rows", T.LongType(), False),
        T.StructField("quarantined_rows", T.LongType(), False),
        T.StructField("null_count", T.LongType(), False),
        T.StructField("pass_rate_pct", T.DoubleType(), False),
        T.StructField("run_timestamp", T.StringType(), False),
    ])

    rows = [asdict(m) for m in metrics_list]
    audit_df = spark.createDataFrame(rows, schema=schema)
    audit_uri = settings.spark_uri("audit/dq_audit_log")

    # Dynamic partition overwrite by (batch_date, entity) ensures re-runs overwrite only that run's audit rows
    (
        audit_df.write.mode("overwrite")
        .partitionBy("batch_date", "entity")
        .parquet(audit_uri)
    )

    _upsert_postgres_audit(rows, settings)


def _upsert_postgres_audit(rows: list[dict], settings: Settings) -> None:
    """Best-effort upsert of DQ audit rows into PostgreSQL (skipped in local_fs mode)."""
    if settings.storage_backend == "local_fs":
        return

    try:
        import psycopg2

        conn = psycopg2.connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_db,
            user=settings.postgres_user,
            password=settings.postgres_password,
            connect_timeout=3,
        )
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                    CREATE TABLE IF NOT EXISTS dq_audit_log (
                        batch_date DATE NOT NULL,
                        entity TEXT NOT NULL,
                        raw_rows BIGINT NOT NULL,
                        duplicate_rows BIGINT NOT NULL,
                        deduped_rows BIGINT NOT NULL,
                        passed_rows BIGINT NOT NULL,
                        quarantined_rows BIGINT NOT NULL,
                        null_count BIGINT NOT NULL,
                        pass_rate_pct DOUBLE PRECISION NOT NULL,
                        run_timestamp TIMESTAMPTZ NOT NULL,
                        PRIMARY KEY (batch_date, entity)
                    );
                    """
            )
            for row in rows:
                cur.execute(
                    """
                        INSERT INTO dq_audit_log (
                            batch_date, entity, raw_rows, duplicate_rows, deduped_rows,
                            passed_rows, quarantined_rows, null_count, pass_rate_pct, run_timestamp
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (batch_date, entity) DO UPDATE SET
                            raw_rows = EXCLUDED.raw_rows,
                            duplicate_rows = EXCLUDED.duplicate_rows,
                            deduped_rows = EXCLUDED.deduped_rows,
                            passed_rows = EXCLUDED.passed_rows,
                            quarantined_rows = EXCLUDED.quarantined_rows,
                            null_count = EXCLUDED.null_count,
                            pass_rate_pct = EXCLUDED.pass_rate_pct,
                            run_timestamp = EXCLUDED.run_timestamp;
                        """,
                    (
                        row["batch_date"],
                        row["entity"],
                        row["raw_rows"],
                        row["duplicate_rows"],
                        row["deduped_rows"],
                        row["passed_rows"],
                        row["quarantined_rows"],
                        row["null_count"],
                        row["pass_rate_pct"],
                        row["run_timestamp"],
                    ),
                )
        conn.close()
    except Exception as exc:
        logger.warning("Skipping Postgres audit log sync (%s).", exc)
