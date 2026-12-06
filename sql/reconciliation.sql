-- =============================================================================
-- End-to-End Bronze -> Silver/Quarantine -> Gold Reconciliation Checks
-- Runnable directly in DuckDB against lakehouse views
-- =============================================================================

WITH bronze_daily AS (
    SELECT
        ingest_date,
        COUNT(*) AS bronze_raw_rows
    FROM bronze_orders
    GROUP BY ingest_date
),
silver_daily AS (
    SELECT
        ingest_date,
        COUNT(*) AS silver_rows,
        ROUND(SUM(order_amount), 2) AS silver_original_amount
    FROM silver_orders
    GROUP BY ingest_date
),
quarantine_daily AS (
    SELECT
        ingest_date,
        COUNT(*) AS quarantine_rows
    FROM quarantine_orders
    GROUP BY ingest_date
),
gold_daily AS (
    SELECT
        ingest_date,
        COUNT(*) AS gold_rows,
        ROUND(SUM(original_amount), 2) AS gold_original_amount,
        ROUND(SUM(usd_amount), 2) AS gold_usd_amount
    FROM fact_orders
    GROUP BY ingest_date
),
audit_daily AS (
    SELECT
        CAST(batch_date AS DATE) AS ingest_date,
        duplicate_rows,
        passed_rows,
        quarantined_rows,
        pass_rate_pct
    FROM dq_audit_log
    WHERE entity = 'orders'
),
daily_reconciliation AS (
    SELECT
        b.ingest_date,
        b.bronze_raw_rows,
        COALESCE(a.duplicate_rows, 0) AS dedup_dropped_rows,
        COALESCE(s.silver_rows, 0) AS silver_rows,
        COALESCE(q.quarantine_rows, 0) AS quarantine_rows,
        COALESCE(g.gold_rows, 0) AS gold_rows,
        COALESCE(s.silver_original_amount, 0) AS silver_original_amount,
        COALESCE(g.gold_original_amount, 0) AS gold_original_amount,
        COALESCE(g.gold_usd_amount, 0) AS gold_usd_amount,
        CASE
            WHEN b.bronze_raw_rows = COALESCE(s.silver_rows, 0) + COALESCE(q.quarantine_rows, 0) + COALESCE(a.duplicate_rows, 0)
             AND COALESCE(s.silver_rows, 0) = COALESCE(g.gold_rows, 0)
             AND COALESCE(s.silver_original_amount, 0) = COALESCE(g.gold_original_amount, 0)
            THEN 'PASS'
            ELSE 'FAIL'
        END AS zero_data_loss_status
    FROM bronze_daily b
    LEFT JOIN silver_daily s ON b.ingest_date = s.ingest_date
    LEFT JOIN quarantine_daily q ON b.ingest_date = q.ingest_date
    LEFT JOIN gold_daily g ON b.ingest_date = g.ingest_date
    LEFT JOIN audit_daily a ON b.ingest_date = a.ingest_date
),
scd2_multi_current AS (
    SELECT COUNT(*) AS violation_count
    FROM (
        SELECT customer_id
        FROM dim_customers
        GROUP BY customer_id
        HAVING COUNT(*) FILTER (WHERE is_current) != 1
    )
),
scd2_overlaps AS (
    SELECT COUNT(*) AS overlap_count
    FROM dim_customers a
    JOIN dim_customers b
      ON a.customer_id = b.customer_id
     AND a.customer_sk != b.customer_sk
     AND a.effective_start_date < b.effective_end_date
     AND b.effective_start_date < a.effective_end_date
),
orphan_fks AS (
    SELECT COUNT(*) AS orphan_count
    FROM fact_orders
    WHERE customer_sk IS NULL OR product_sk IS NULL OR date_key IS NULL
)
SELECT
    d.*,
    CASE
        WHEN sc.violation_count = 0 AND so.overlap_count = 0 THEN 'PASS'
        ELSE 'FAIL'
    END AS scd2_integrity_status,
    CASE
        WHEN o.orphan_count = 0 THEN 'PASS'
        ELSE 'FAIL'
    END AS referential_integrity_status
FROM daily_reconciliation d
CROSS JOIN scd2_multi_current sc
CROSS JOIN scd2_overlaps so
CROSS JOIN orphan_fks o
ORDER BY d.ingest_date;
