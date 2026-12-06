"""Silver ETL: cleans, deduplicates, enforces DQ rules, quarantines bad rows, and writes Parquet."""

from __future__ import annotations

import json
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config.settings import Settings, get_settings
from src.spark.dq_engine import (
    VALID_CURRENCIES,
    DQMetrics,
    DQRule,
    evaluate_dq_rules,
    write_dq_audit_log,
)
from src.storage.s3_client import LakehouseStorage


def _add_partition_cols(df: DataFrame, batch_date: str) -> DataFrame:
    year, month, day = batch_date.split("-")
    return (
        df.withColumn("ingest_date", F.lit(batch_date).cast("date"))
        .withColumn("year", F.lit(int(year)))
        .withColumn("month", F.lit(int(month)))
        .withColumn("day", F.lit(int(day)))
    )


def _deduplicate(df: DataFrame, pk_col: str, order_col: str = "updated_at") -> tuple[DataFrame, int, int]:
    """Return (deduped_df, raw_count, duplicate_count) keeping latest record per primary key."""
    raw_count = df.count()
    window = Window.partitionBy(pk_col).orderBy(F.col(order_col).desc_nulls_last())
    deduped = (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    deduped_count = deduped.count()
    return deduped, raw_count, raw_count - deduped_count


def _process_customers(
    spark: SparkSession, batch_date: str, settings: Settings
) -> tuple[DataFrame, DQMetrics]:
    part = settings.hive_partition_subpath(batch_date)
    raw_uri = settings.spark_uri(f"bronze/customers/{part}/customers.csv")
    df = spark.read.option("header", "true").csv(raw_uri)

    cleaned = (
        df.select(
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.trim(F.col("full_name")).alias("full_name"),
            F.lower(F.trim(F.col("email"))).alias("email"),
            F.trim(F.col("address")).alias("address"),
            F.trim(F.col("city")).alias("city"),
            F.upper(F.trim(F.col("country"))).alias("country"),
            F.initcap(F.trim(F.col("loyalty_tier"))).alias("loyalty_tier"),
            F.to_timestamp(F.col("updated_at")).alias("updated_at"),
        )
    )
    deduped, raw_cnt, dup_cnt = _deduplicate(cleaned, "customer_id")

    rules = [
        DQRule("null_customer_id", F.col("customer_id").isNotNull() & (F.col("customer_id") != "")),
        DQRule("invalid_email", F.col("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")),
        DQRule("null_loyalty_tier", F.col("loyalty_tier").isNotNull() & (F.col("loyalty_tier") != "")),
    ]
    valid_df, quarantine_df, metrics = evaluate_dq_rules(
        deduped,
        rules=rules,
        required_non_null_cols=["customer_id", "email", "loyalty_tier"],
        batch_date=batch_date,
        entity="customers",
        raw_rows=raw_cnt,
        duplicate_rows=dup_cnt,
    )

    valid_out = _add_partition_cols(valid_df, batch_date)
    valid_out.write.mode("overwrite").partitionBy("year", "month", "day").parquet(
        settings.spark_uri("silver/customers")
    )
    if metrics.quarantined_rows > 0:
        _add_partition_cols(quarantine_df, batch_date).write.mode("overwrite").partitionBy(
            "year", "month", "day"
        ).parquet(settings.spark_uri("quarantine/customers"))

    return valid_df, metrics


def _process_products(
    spark: SparkSession, batch_date: str, settings: Settings
) -> tuple[DataFrame, DQMetrics]:
    part = settings.hive_partition_subpath(batch_date)
    raw_uri = settings.spark_uri(f"bronze/products/{part}/products.csv")
    df = spark.read.option("header", "true").csv(raw_uri)

    cleaned = df.select(
        F.trim(F.col("product_id")).alias("product_id"),
        F.trim(F.col("product_name")).alias("product_name"),
        F.trim(F.col("category")).alias("category"),
        F.col("unit_price_usd").cast(T.DecimalType(12, 2)).alias("unit_price_usd"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at"),
    )
    deduped, raw_cnt, dup_cnt = _deduplicate(cleaned, "product_id")

    rules = [
        DQRule("null_product_id", F.col("product_id").isNotNull() & (F.col("product_id") != "")),
        DQRule("non_positive_unit_price", F.col("unit_price_usd").isNotNull() & (F.col("unit_price_usd") > 0)),
    ]
    valid_df, quarantine_df, metrics = evaluate_dq_rules(
        deduped,
        rules=rules,
        required_non_null_cols=["product_id", "product_name", "unit_price_usd"],
        batch_date=batch_date,
        entity="products",
        raw_rows=raw_cnt,
        duplicate_rows=dup_cnt,
    )

    _add_partition_cols(valid_df, batch_date).write.mode("overwrite").partitionBy(
        "year", "month", "day"
    ).parquet(settings.spark_uri("silver/products"))
    if metrics.quarantined_rows > 0:
        _add_partition_cols(quarantine_df, batch_date).write.mode("overwrite").partitionBy(
            "year", "month", "day"
        ).parquet(settings.spark_uri("quarantine/products"))

    return valid_df, metrics


def _process_orders(
    spark: SparkSession,
    batch_date: str,
    valid_customers_df: DataFrame,
    valid_products_df: DataFrame,
    settings: Settings,
) -> DQMetrics:
    part = settings.hive_partition_subpath(batch_date)
    raw_uri = settings.spark_uri(f"bronze/orders/{part}/orders.csv")
    df = spark.read.option("header", "true").csv(raw_uri)

    cleaned = df.select(
        F.trim(F.col("order_id")).alias("order_id"),
        F.trim(F.col("customer_id")).alias("customer_id"),
        F.trim(F.col("product_id")).alias("product_id"),
        F.col("quantity").cast(T.IntegerType()).alias("quantity"),
        F.col("order_amount").cast(T.DecimalType(12, 2)).alias("order_amount"),
        F.upper(F.trim(F.col("currency"))).alias("currency"),
        F.upper(F.trim(F.col("order_status"))).alias("order_status"),
        F.to_timestamp(F.nullif(F.trim(F.col("order_date")), F.lit(""))).alias("order_ts"),
        F.to_timestamp(F.nullif(F.trim(F.col("updated_at")), F.lit(""))).alias("updated_at"),
    )
    deduped, raw_cnt, dup_cnt = _deduplicate(cleaned, "order_id")

    # Referential checks against valid Silver customers & products
    known_customers = valid_customers_df.select("customer_id").distinct().withColumn("_cust_ok", F.lit(True))
    known_products = valid_products_df.select("product_id").distinct().withColumn("_prod_ok", F.lit(True))

    enriched = (
        deduped.join(F.broadcast(known_customers), on="customer_id", how="left")
        .join(F.broadcast(known_products), on="product_id", how="left")
    )

    rules = [
        DQRule("null_order_id", F.col("order_id").isNotNull() & (F.col("order_id") != "")),
        DQRule("invalid_customer_id", F.col("_cust_ok").isNotNull()),
        DQRule("invalid_product_id", F.col("_prod_ok").isNotNull()),
        DQRule("non_positive_order_amount", F.col("order_amount").isNotNull() & (F.col("order_amount") > 0)),
        DQRule("non_positive_quantity", F.col("quantity").isNotNull() & (F.col("quantity") > 0)),
        DQRule("null_order_date", F.col("order_ts").isNotNull()),
        DQRule("unsupported_currency", F.col("currency").isin(VALID_CURRENCIES)),
    ]

    valid_df, quarantine_df, metrics = evaluate_dq_rules(
        enriched,
        rules=rules,
        required_non_null_cols=["order_id", "customer_id", "product_id", "order_amount", "order_ts"],
        batch_date=batch_date,
        entity="orders",
        raw_rows=raw_cnt,
        duplicate_rows=dup_cnt,
    )

    valid_clean = valid_df.drop("_cust_ok", "_prod_ok")
    quarantine_clean = quarantine_df.drop("_cust_ok", "_prod_ok")

    _add_partition_cols(valid_clean, batch_date).write.mode("overwrite").partitionBy(
        "year", "month", "day"
    ).parquet(settings.spark_uri("silver/orders"))

    if metrics.quarantined_rows > 0:
        _add_partition_cols(quarantine_clean, batch_date).write.mode("overwrite").partitionBy(
            "year", "month", "day"
        ).parquet(settings.spark_uri("quarantine/orders"))

    return metrics


def _process_fx_rates(spark: SparkSession, batch_date: str, settings: Settings) -> None:
    part = settings.hive_partition_subpath(batch_date)
    storage = LakehouseStorage(settings)
    fx_raw = json.loads(storage.get_bytes(f"bronze/fx_rates/{part}/fx_rates.json").decode("utf-8"))

    rows = [
        {
            "currency": str(code).upper(),
            "rate_per_usd": float(rate),
            "fx_date": str(fx_raw.get("date", batch_date)),
        }
        for code, rate in fx_raw.get("rates", {"USD": 1.0}).items()
    ]
    schema = T.StructType([
        T.StructField("currency", T.StringType(), False),
        T.StructField("rate_per_usd", T.DoubleType(), False),
        T.StructField("fx_date", T.StringType(), False),
    ])
    fx_df = _add_partition_cols(spark.createDataFrame(rows, schema=schema), batch_date)
    fx_df.write.mode("overwrite").partitionBy("year", "month", "day").parquet(
        settings.spark_uri("silver/fx_rates")
    )


def run_silver_etl(
    spark: SparkSession, batch_date: str, settings: Settings | None = None
) -> dict[str, Any]:
    """Execute Silver ETL + DQ + Quarantine + Audit logging for a single batch_date."""
    cfg = settings or get_settings()
    valid_customers_df, cust_metrics = _process_customers(spark, batch_date, cfg)
    valid_products_df, prod_metrics = _process_products(spark, batch_date, cfg)
    order_metrics = _process_orders(spark, batch_date, valid_customers_df, valid_products_df, cfg)
    _process_fx_rates(spark, batch_date, cfg)

    all_metrics = [cust_metrics, prod_metrics, order_metrics]
    write_dq_audit_log(spark, all_metrics, cfg)

    return {
        "batch_date": batch_date,
        "metrics": [vars(m) for m in all_metrics],
    }
