"""Idempotent Slowly Changing Dimension (SCD Type 2) builder for dim_customers."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config.settings import Settings, get_settings
from src.storage.s3_client import LakehouseStorage

END_OF_TIME = "9999-12-31"


def update_dim_customers_scd2(
    spark: SparkSession,
    batch_date: str,
    settings: Settings | None = None,
) -> DataFrame:
    """Apply idempotent SCD Type 2 updates for batch_date to gold/dim_customers."""
    cfg = settings or get_settings()
    storage = LakehouseStorage(cfg)
    y, m, d = [int(x) for x in batch_date.split("-")]

    silver_customers = (
        spark.read.parquet(cfg.spark_uri("silver/customers"))
        .filter((F.col("year") == y) & (F.col("month") == m) & (F.col("day") == d))
        .select(
            "customer_id",
            "full_name",
            "email",
            "address",
            "city",
            "country",
            "loyalty_tier",
        )
        .withColumn(
            "record_hash",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.coalesce(F.col("address"), F.lit("")),
                    F.coalesce(F.col("city"), F.lit("")),
                    F.coalesce(F.col("country"), F.lit("")),
                    F.coalesce(F.col("loyalty_tier"), F.lit("")),
                ),
                256,
            ),
        )
    )

    dim_uri = cfg.spark_uri("gold/dim_customers")
    staging_uri = cfg.spark_uri("gold/_staging_dim_customers")
    batch_dt_col = F.to_date(F.lit(batch_date))
    eot_col = F.to_date(F.lit(END_OF_TIME))

    if not storage.exists("gold/dim_customers"):
        initial_df = (
            silver_customers.withColumn(
                "customer_sk",
                F.sha2(F.concat_ws("|", F.col("customer_id"), F.lit(batch_date)), 256),
            )
            .withColumn("effective_start_date", batch_dt_col)
            .withColumn("effective_end_date", eot_col)
            .withColumn("is_current", F.lit(True))
        )
        initial_df.write.mode("overwrite").parquet(dim_uri)
        return spark.read.parquet(dim_uri)

    # Materialize existing dim_customers to staging so overwriting dim_uri is safe
    spark.read.parquet(dim_uri).write.mode("overwrite").parquet(staging_uri)
    existing_raw = spark.read.parquet(staging_uri)

    # Idempotency rollback: undo any effects from an earlier run of this exact batch_date
    rolled_back = (
        existing_raw.filter(F.col("effective_start_date") != batch_dt_col)
        .withColumn(
            "is_current",
            F.when(F.col("effective_end_date") == batch_dt_col, F.lit(True)).otherwise(
                F.col("is_current")
            ),
        )
        .withColumn(
            "effective_end_date",
            F.when(F.col("effective_end_date") == batch_dt_col, eot_col).otherwise(
                F.col("effective_end_date")
            ),
        )
    )

    historical_rows = rolled_back.filter(~F.col("is_current"))
    current_rows = rolled_back.filter(F.col("is_current"))

    # Identify brand new customers, unchanged customers, and changed customers
    joined = current_rows.alias("cur").join(
        silver_customers.alias("inc"),
        on="customer_id",
        how="full_outer",
    )

    # 1. Existing current customers missing from today's batch OR unchanged -> keep open
    unchanged_or_absent = (
        joined.filter(
            F.col("cur.customer_sk").isNotNull()
            & (
                F.col("inc.customer_id").isNull()
                | (F.col("cur.record_hash") == F.col("inc.record_hash"))
            )
        )
        .select("cur.*")
    )

    # 2. Existing current customers whose tracked attributes changed -> close old version
    closed_versions = (
        joined.filter(
            F.col("cur.customer_sk").isNotNull()
            & F.col("inc.customer_id").isNotNull()
            & (F.col("cur.record_hash") != F.col("inc.record_hash"))
        )
        .select("cur.*")
        .withColumn("effective_end_date", batch_dt_col)
        .withColumn("is_current", F.lit(False))
    )

    # 3. New current versions for both brand-new and changed customers
    new_versions = (
        joined.filter(
            F.col("inc.customer_id").isNotNull()
            & (
                F.col("cur.customer_sk").isNull()
                | (F.col("cur.record_hash") != F.col("inc.record_hash"))
            )
        )
        .select(
            F.col("inc.customer_id"),
            F.col("inc.full_name"),
            F.col("inc.email"),
            F.col("inc.address"),
            F.col("inc.city"),
            F.col("inc.country"),
            F.col("inc.loyalty_tier"),
            F.col("inc.record_hash"),
        )
        .withColumn(
            "customer_sk",
            F.sha2(F.concat_ws("|", F.col("customer_id"), F.lit(batch_date)), 256),
        )
        .withColumn("effective_start_date", batch_dt_col)
        .withColumn("effective_end_date", eot_col)
        .withColumn("is_current", F.lit(True))
    )

    col_order = [
        "customer_sk",
        "customer_id",
        "full_name",
        "email",
        "address",
        "city",
        "country",
        "loyalty_tier",
        "record_hash",
        "effective_start_date",
        "effective_end_date",
        "is_current",
    ]

    final_df = (
        historical_rows.select(col_order)
        .unionByName(unchanged_or_absent.select(col_order))
        .unionByName(closed_versions.select(col_order))
        .unionByName(new_versions.select(col_order))
    )
    final_df.write.mode("overwrite").parquet(dim_uri)
    return spark.read.parquet(dim_uri)
