"""Gold ETL: builds Star Schema dimensions (dim_date, dim_products, dim_customers) and fact_orders."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config.settings import Settings, get_settings
from src.spark.scd2_customers import update_dim_customers_scd2


def _build_dim_date(
    spark: SparkSession,
    settings: Settings,
    start_date: str = "2025-01-01",
    end_date: str = "2027-12-31",
) -> DataFrame:
    cur = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)
    rows: list[dict[str, Any]] = []
    while cur <= end:
        dow = cur.isoweekday()  # 1=Mon .. 7=Sun
        rows.append({
            "date_key": int(cur.strftime("%Y%m%d")),
            "full_date": cur,
            "year": cur.year,
            "quarter": (cur.month - 1) // 3 + 1,
            "month": cur.month,
            "month_name": cur.strftime("%B"),
            "week_of_year": cur.isocalendar().week,
            "day_of_week": dow,
            "is_weekend": dow >= 6,
        })
        cur += timedelta(days=1)

    schema = T.StructType([
        T.StructField("date_key", T.IntegerType(), False),
        T.StructField("full_date", T.DateType(), False),
        T.StructField("year", T.IntegerType(), False),
        T.StructField("quarter", T.IntegerType(), False),
        T.StructField("month", T.IntegerType(), False),
        T.StructField("month_name", T.StringType(), False),
        T.StructField("week_of_year", T.IntegerType(), False),
        T.StructField("day_of_week", T.IntegerType(), False),
        T.StructField("is_weekend", T.BooleanType(), False),
    ])
    df = spark.createDataFrame(rows, schema=schema)
    dim_uri = settings.spark_uri("gold/dim_date")
    df.write.mode("overwrite").parquet(dim_uri)
    return spark.read.parquet(dim_uri)


def _build_dim_products(
    spark: SparkSession, batch_date: str, settings: Settings
) -> DataFrame:
    # Read all Silver products up to latest available and keep most recent per product_id
    silver_products = spark.read.parquet(settings.spark_uri("silver/products"))
    window = Window.partitionBy("product_id").orderBy(F.col("ingest_date").desc(), F.col("updated_at").desc())
    latest_products = (
        silver_products.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            F.sha2(F.col("product_id"), 256).alias("product_sk"),
            "product_id",
            "product_name",
            "category",
            "unit_price_usd",
            F.col("ingest_date").alias("updated_date"),
        )
    )
    dim_uri = settings.spark_uri("gold/dim_products")
    latest_products.write.mode("overwrite").parquet(dim_uri)
    return spark.read.parquet(dim_uri)


def run_gold_etl(
    spark: SparkSession, batch_date: str, settings: Settings | None = None
) -> dict[str, Any]:
    """Build/update Gold Star Schema tables for batch_date idempotently."""
    cfg = settings or get_settings()
    y, m, d = [int(x) for x in batch_date.split("-")]

    _build_dim_date(spark, cfg)
    dim_products = _build_dim_products(spark, batch_date, cfg)
    dim_customers = update_dim_customers_scd2(spark, batch_date, cfg)

    silver_orders = (
        spark.read.parquet(cfg.spark_uri("silver/orders"))
        .filter((F.col("year") == y) & (F.col("month") == m) & (F.col("day") == d))
    )
    silver_fx = (
        spark.read.parquet(cfg.spark_uri("silver/fx_rates"))
        .filter((F.col("year") == y) & (F.col("month") == m) & (F.col("day") == d))
        .select("currency", "rate_per_usd")
    )

    orders_with_date = silver_orders.withColumn("order_dt", F.to_date("order_ts"))

    # Point-in-time SCD Type 2 lookup + FX normalization
    fact_orders = (
        orders_with_date.alias("o")
        .join(
            dim_customers.alias("c"),
            on=(
                (F.col("o.customer_id") == F.col("c.customer_id"))
                & (F.col("o.order_dt") >= F.col("c.effective_start_date"))
                & (F.col("o.order_dt") < F.col("c.effective_end_date"))
            ),
            how="left",
        )
        .join(
            dim_products.alias("p"),
            on=F.col("o.product_id") == F.col("p.product_id"),
            how="left",
        )
        .join(
            F.broadcast(silver_fx).alias("fx"),
            on=F.col("o.currency") == F.col("fx.currency"),
            how="left",
        )
        .select(
            F.col("o.order_id"),
            F.col("c.customer_sk"),
            F.col("o.customer_id"),
            F.col("p.product_sk"),
            F.col("o.product_id"),
            F.date_format(F.col("o.order_ts"), "yyyyMMdd").cast(T.IntegerType()).alias("date_key"),
            F.col("o.quantity"),
            F.col("o.currency").alias("original_currency"),
            F.col("o.order_amount").cast(T.DecimalType(12, 2)).alias("original_amount"),
            F.coalesce(F.col("fx.rate_per_usd"), F.lit(1.0)).cast(T.DecimalType(12, 6)).alias("fx_rate_to_usd"),
            F.round(
                F.col("o.order_amount") / F.coalesce(F.col("fx.rate_per_usd"), F.lit(1.0)),
                2,
            ).cast(T.DecimalType(12, 2)).alias("usd_amount"),
            F.col("o.order_status"),
            F.col("o.order_ts"),
            F.col("o.ingest_date"),
            F.col("o.year"),
            F.col("o.month"),
            F.col("o.day"),
        )
    )

    fact_uri = cfg.spark_uri("gold/fact_orders")
    fact_orders.write.mode("overwrite").partitionBy("year", "month", "day").parquet(fact_uri)

    fact_count = fact_orders.count()
    return {
        "batch_date": batch_date,
        "fact_orders_written": fact_count,
        "dim_customers_total": dim_customers.count(),
        "dim_products_total": dim_products.count(),
    }
