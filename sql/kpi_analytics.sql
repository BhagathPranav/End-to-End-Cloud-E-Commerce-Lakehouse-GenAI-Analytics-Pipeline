-- =============================================================================
-- Business KPI Analytics SQL (CTEs, Window Functions, Cohort Retention, SCD2)
-- =============================================================================

-- 1. Daily Revenue & Rolling 7-Day USD Revenue with Day-over-Day Growth
WITH daily_rev AS (
    SELECT
        d.full_date AS order_date,
        COUNT(DISTINCT f.order_id) AS total_orders,
        ROUND(SUM(f.usd_amount), 2) AS daily_usd_revenue,
        ROUND(AVG(f.usd_amount), 2) AS avg_order_value_usd
    FROM fact_orders f
    JOIN dim_date d ON f.date_key = d.date_key
    GROUP BY d.full_date
)
SELECT
    order_date,
    total_orders,
    daily_usd_revenue,
    avg_order_value_usd,
    ROUND(
        SUM(daily_usd_revenue) OVER (
            ORDER BY order_date
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ), 2
    ) AS rolling_7d_usd_revenue,
    ROUND(
        daily_usd_revenue - LAG(daily_usd_revenue) OVER (ORDER BY order_date), 2
    ) AS dod_revenue_delta_usd
FROM daily_rev
ORDER BY order_date;

-- 2. Revenue & AOV by Customer Loyalty Tier at Time of Purchase (SCD Type 2 Join)
SELECT
    c.loyalty_tier,
    COUNT(DISTINCT f.order_id) AS total_orders,
    COUNT(DISTINCT f.customer_id) AS unique_customers,
    ROUND(SUM(f.usd_amount), 2) AS total_usd_revenue,
    ROUND(AVG(f.usd_amount), 2) AS avg_order_value_usd
FROM fact_orders f
JOIN dim_customers c ON f.customer_sk = c.customer_sk
GROUP BY c.loyalty_tier
ORDER BY total_usd_revenue DESC;

-- 3. Customer Cohort Retention by First Purchase Date
WITH customer_orders AS (
    SELECT
        f.customer_id,
        d.full_date AS order_date,
        MIN(d.full_date) OVER (PARTITION BY f.customer_id) AS cohort_date
    FROM fact_orders f
    JOIN dim_date d ON f.date_key = d.date_key
)
SELECT
    cohort_date,
    DATE_DIFF('day', cohort_date, order_date) AS days_since_first_order,
    COUNT(DISTINCT customer_id) AS active_customers
FROM customer_orders
GROUP BY cohort_date, days_since_first_order
ORDER BY cohort_date, days_since_first_order;

-- 4. Top Products per Category Ranked by USD Revenue
WITH product_sales AS (
    SELECT
        p.category,
        p.product_id,
        p.product_name,
        SUM(f.quantity) AS units_sold,
        ROUND(SUM(f.usd_amount), 2) AS total_usd_revenue
    FROM fact_orders f
    JOIN dim_products p ON f.product_sk = p.product_sk
    GROUP BY p.category, p.product_id, p.product_name
)
SELECT
    category,
    product_id,
    product_name,
    units_sold,
    total_usd_revenue,
    DENSE_RANK() OVER (PARTITION BY category ORDER BY total_usd_revenue DESC) AS category_rank
FROM product_sales
ORDER BY category, category_rank;
