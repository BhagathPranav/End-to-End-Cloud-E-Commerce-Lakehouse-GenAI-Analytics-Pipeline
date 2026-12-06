-- =============================================================================
-- Amazon Athena / AWS Glue External Table DDLs (Gold & Audit Layers)
-- Replace ${S3_BUCKET} with your provisioned S3 bucket name before running.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS ecommerce_lakehouse;

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_lakehouse.dim_customers (
    customer_sk STRING,
    customer_id STRING,
    full_name STRING,
    email STRING,
    address STRING,
    city STRING,
    country STRING,
    loyalty_tier STRING,
    record_hash STRING,
    effective_start_date DATE,
    effective_end_date DATE,
    is_current BOOLEAN
)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET}/gold/dim_customers/';

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_lakehouse.dim_products (
    product_sk STRING,
    product_id STRING,
    product_name STRING,
    category STRING,
    unit_price_usd DECIMAL(12,2),
    updated_date DATE
)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET}/gold/dim_products/';

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_lakehouse.dim_date (
    date_key INT,
    full_date DATE,
    year INT,
    quarter INT,
    month INT,
    month_name STRING,
    week_of_year INT,
    day_of_week INT,
    is_weekend BOOLEAN
)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET}/gold/dim_date/';

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_lakehouse.fact_orders (
    order_id STRING,
    customer_sk STRING,
    customer_id STRING,
    product_sk STRING,
    product_id STRING,
    date_key INT,
    quantity INT,
    original_currency STRING,
    original_amount DECIMAL(12,2),
    fx_rate_to_usd DECIMAL(12,6),
    usd_amount DECIMAL(12,2),
    order_status STRING,
    order_ts TIMESTAMP,
    ingest_date DATE
)
PARTITIONED BY (year INT, month INT, day INT)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET}/gold/fact_orders/';

MSCK REPAIR TABLE ecommerce_lakehouse.fact_orders;

CREATE EXTERNAL TABLE IF NOT EXISTS ecommerce_lakehouse.dq_audit_log (
    raw_rows BIGINT,
    duplicate_rows BIGINT,
    deduped_rows BIGINT,
    passed_rows BIGINT,
    quarantined_rows BIGINT,
    null_count BIGINT,
    pass_rate_pct DOUBLE,
    run_timestamp STRING
)
PARTITIONED BY (batch_date STRING, entity STRING)
STORED AS PARQUET
LOCATION 's3://${S3_BUCKET}/audit/dq_audit_log/';

MSCK REPAIR TABLE ecommerce_lakehouse.dq_audit_log;
