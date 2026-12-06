"""DuckDB query client configured for LocalStack S3, AWS S3, or local_fs Parquet/CSV."""

from __future__ import annotations

from urllib.parse import urlparse

import duckdb

from src.config.settings import Settings, get_settings
from src.storage.s3_client import LakehouseStorage


def create_duckdb_connection(settings: Settings | None = None) -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with lakehouse views registered."""
    cfg = settings or get_settings()
    conn = duckdb.connect(database=":memory:")
    storage = LakehouseStorage(cfg)

    if cfg.is_s3:
        conn.execute("INSTALL httpfs; LOAD httpfs;")
        if cfg.storage_backend == "localstack":
            parsed = urlparse(cfg.localstack_endpoint)
            host_port = parsed.netloc
            use_ssl = "true" if parsed.scheme == "https" else "false"
            conn.execute(
                f"""
                CREATE OR REPLACE SECRET lakehouse_s3 (
                    TYPE S3,
                    KEY_ID '{cfg.aws_access_key_id}',
                    SECRET '{cfg.aws_secret_access_key}',
                    REGION '{cfg.aws_region}',
                    ENDPOINT '{host_port}',
                    USE_SSL {use_ssl},
                    URL_STYLE 'path'
                );
                """
            )
        else:
            conn.execute(
                f"""
                CREATE OR REPLACE SECRET lakehouse_s3 (
                    TYPE S3,
                    KEY_ID '{cfg.aws_access_key_id}',
                    SECRET '{cfg.aws_secret_access_key}',
                    REGION '{cfg.aws_region}'
                );
                """
            )

    def _register_parquet_view(view_name: str, prefix: str, hive: bool, empty_ddl: str) -> None:
        if storage.exists(prefix):
            glob_path = cfg.duckdb_uri(f"{prefix}/**/*.parquet")
            hive_opt = ", hive_partitioning=true" if hive else ""
            conn.execute(
                f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM read_parquet('{glob_path}'{hive_opt});"
            )
        else:
            conn.execute(f"CREATE OR REPLACE VIEW {view_name} AS {empty_ddl};")

    _register_parquet_view(
        "fact_orders",
        "gold/fact_orders",
        hive=True,
        empty_ddl="""
        SELECT
            CAST(NULL AS VARCHAR) AS order_id,
            CAST(NULL AS VARCHAR) AS customer_sk,
            CAST(NULL AS VARCHAR) AS customer_id,
            CAST(NULL AS VARCHAR) AS product_sk,
            CAST(NULL AS VARCHAR) AS product_id,
            CAST(NULL AS INTEGER) AS date_key,
            CAST(NULL AS INTEGER) AS quantity,
            CAST(NULL AS VARCHAR) AS original_currency,
            CAST(NULL AS DECIMAL(12,2)) AS original_amount,
            CAST(NULL AS DECIMAL(12,6)) AS fx_rate_to_usd,
            CAST(NULL AS DECIMAL(12,2)) AS usd_amount,
            CAST(NULL AS VARCHAR) AS order_status,
            CAST(NULL AS TIMESTAMP) AS order_ts,
            CAST(NULL AS DATE) AS ingest_date,
            CAST(NULL AS INTEGER) AS year,
            CAST(NULL AS INTEGER) AS month,
            CAST(NULL AS INTEGER) AS day
        WHERE 1=0
        """,
    )
    _register_parquet_view(
        "dim_customers",
        "gold/dim_customers",
        hive=False,
        empty_ddl="""
        SELECT
            CAST(NULL AS VARCHAR) AS customer_sk,
            CAST(NULL AS VARCHAR) AS customer_id,
            CAST(NULL AS VARCHAR) AS full_name,
            CAST(NULL AS VARCHAR) AS email,
            CAST(NULL AS VARCHAR) AS address,
            CAST(NULL AS VARCHAR) AS city,
            CAST(NULL AS VARCHAR) AS country,
            CAST(NULL AS VARCHAR) AS loyalty_tier,
            CAST(NULL AS VARCHAR) AS record_hash,
            CAST(NULL AS DATE) AS effective_start_date,
            CAST(NULL AS DATE) AS effective_end_date,
            CAST(NULL AS BOOLEAN) AS is_current
        WHERE 1=0
        """,
    )
    _register_parquet_view(
        "dim_products",
        "gold/dim_products",
        hive=False,
        empty_ddl="""
        SELECT
            CAST(NULL AS VARCHAR) AS product_sk,
            CAST(NULL AS VARCHAR) AS product_id,
            CAST(NULL AS VARCHAR) AS product_name,
            CAST(NULL AS VARCHAR) AS category,
            CAST(NULL AS DECIMAL(12,2)) AS unit_price_usd,
            CAST(NULL AS DATE) AS updated_date
        WHERE 1=0
        """,
    )
    _register_parquet_view(
        "dim_date",
        "gold/dim_date",
        hive=False,
        empty_ddl="""
        SELECT
            CAST(NULL AS INTEGER) AS date_key,
            CAST(NULL AS DATE) AS full_date,
            CAST(NULL AS INTEGER) AS year,
            CAST(NULL AS INTEGER) AS quarter,
            CAST(NULL AS INTEGER) AS month,
            CAST(NULL AS VARCHAR) AS month_name,
            CAST(NULL AS INTEGER) AS week_of_year,
            CAST(NULL AS INTEGER) AS day_of_week,
            CAST(NULL AS BOOLEAN) AS is_weekend
        WHERE 1=0
        """,
    )
    _register_parquet_view(
        "silver_orders",
        "silver/orders",
        hive=True,
        empty_ddl="SELECT * FROM fact_orders WHERE 1=0",
    )
    _register_parquet_view(
        "quarantine_orders",
        "quarantine/orders",
        hive=True,
        empty_ddl="""
        SELECT
            CAST(NULL AS VARCHAR) AS order_id,
            CAST(NULL AS VARCHAR) AS customer_id,
            CAST(NULL AS VARCHAR) AS product_id,
            CAST(NULL AS INTEGER) AS quantity,
            CAST(NULL AS DECIMAL(12,2)) AS order_amount,
            CAST(NULL AS VARCHAR) AS currency,
            CAST(NULL AS VARCHAR) AS order_status,
            CAST(NULL AS TIMESTAMP) AS order_ts,
            CAST(NULL AS TIMESTAMP) AS updated_at,
            CAST(NULL AS VARCHAR) AS quarantine_reason,
            CAST(NULL AS DATE) AS ingest_date,
            CAST(NULL AS INTEGER) AS year,
            CAST(NULL AS INTEGER) AS month,
            CAST(NULL AS INTEGER) AS day
        WHERE 1=0
        """,
    )
    _register_parquet_view(
        "dq_audit_log",
        "audit/dq_audit_log",
        hive=True,
        empty_ddl="""
        SELECT
            CAST(NULL AS BIGINT) AS raw_rows,
            CAST(NULL AS BIGINT) AS duplicate_rows,
            CAST(NULL AS BIGINT) AS deduped_rows,
            CAST(NULL AS BIGINT) AS passed_rows,
            CAST(NULL AS BIGINT) AS quarantined_rows,
            CAST(NULL AS BIGINT) AS null_count,
            CAST(NULL AS DOUBLE) AS pass_rate_pct,
            CAST(NULL AS VARCHAR) AS run_timestamp,
            CAST(NULL AS VARCHAR) AS batch_date,
            CAST(NULL AS VARCHAR) AS entity
        WHERE 1=0
        """,
    )

    if storage.exists("bronze/orders"):
        bronze_glob = cfg.duckdb_uri("bronze/orders/*/*/*/orders.csv")
        conn.execute(
            f"""
            CREATE OR REPLACE VIEW bronze_orders AS
            SELECT
                *,
                MAKE_DATE(CAST(year AS INTEGER), CAST(month AS INTEGER), CAST(day AS INTEGER)) AS ingest_date
            FROM read_csv_auto('{bronze_glob}', header=true, hive_partitioning=true);
            """
        )
    else:
        conn.execute(
            """
            CREATE OR REPLACE VIEW bronze_orders AS
            SELECT
                CAST(NULL AS VARCHAR) AS order_id,
                CAST(NULL AS VARCHAR) AS customer_id,
                CAST(NULL AS VARCHAR) AS product_id,
                CAST(NULL AS INTEGER) AS quantity,
                CAST(NULL AS DOUBLE) AS order_amount,
                CAST(NULL AS VARCHAR) AS currency,
                CAST(NULL AS VARCHAR) AS order_status,
                CAST(NULL AS VARCHAR) AS order_date,
                CAST(NULL AS VARCHAR) AS updated_at,
                CAST(NULL AS DATE) AS ingest_date
            WHERE 1=0;
            """
        )

    return conn
