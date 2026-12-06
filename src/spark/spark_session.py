"""PySpark SparkSession factory configured for LocalStack S3A, AWS S3, or local_fs."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from src.config.settings import Settings, get_settings


def build_spark_session(
    app_name: str = "ecommerce-lakehouse",
    settings: Settings | None = None,
) -> SparkSession:
    """Create a configured SparkSession with dynamic partition overwrite and S3A support."""
    cfg = settings or get_settings()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.ui.enabled", "false")
    )

    if cfg.is_s3:
        jars_dir = Path("/opt/spark-jars")
        if jars_dir.exists():
            jar_paths = sorted(str(p) for p in jars_dir.glob("*.jar"))
            if jar_paths:
                builder = builder.config("spark.jars", ",".join(jar_paths))

        builder = (
            builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.access.key", cfg.aws_access_key_id)
            .config("spark.hadoop.fs.s3a.secret.key", cfg.aws_secret_access_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )
        if cfg.storage_backend == "localstack":
            builder = builder.config(
                "spark.hadoop.fs.s3a.endpoint", cfg.localstack_endpoint
            ).config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
