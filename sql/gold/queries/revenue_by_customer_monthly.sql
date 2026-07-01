-- =============================================================================
-- Query   : Revenue by Customer — Monthly Aggregation
-- Layer   : Gold
-- Purpose : Demonstrates the Star Schema join pattern using all 5 core tables.
--           Answers: "Which customers generated the most revenue per month?"
-- Tables  : fact_orders, dim_customer, dim_date
-- =============================================================================

WITH
customer_monthly_orders AS (
    SELECT
        d.year,
        d.month,
        d.month_name,
        cust.customer_id,
        cust.full_name,
        cust.email,
        cust.city,
        cust.country,
        COUNT(DISTINCT ord.order_sk)       AS order_count,
        SUM(ord.total_amount)              AS total_revenue,
        SUM(ord.discount_amount)           AS total_discount,
        SUM(ord.total_quantity)            AS total_items,
        AVG(ord.total_amount)              AS avg_order_value
    FROM gold.fact_orders AS ord
    INNER JOIN gold.dim_customer AS cust
        ON  ord.customer_sk = cust.customer_sk
        AND cust._is_current = TRUE
    INNER JOIN gold.dim_date AS d
        ON ord.order_date_sk = d.date_sk
    WHERE
        ord.customer_sk != -1
        AND d.year >= 2024
    GROUP BY
        d.year,
        d.month,
        d.month_name,
        cust.customer_id,
        cust.full_name,
        cust.email,
        cust.city,
        cust.country
),
ranked AS (
    SELECT
        *,
        RANK() OVER (
            PARTITION BY year, month
            ORDER BY total_revenue DESC
        ) AS revenue_rank_in_month
    FROM customer_monthly_orders
)
SELECT
    year,
    month,
    month_name,
    revenue_rank_in_month,
    customer_id,
    full_name,
    email,
    city,
    country,
    order_count,
    total_revenue,
    total_discount,
    total_items,
    ROUND(avg_order_value, 2)              AS avg_order_value,
    ROUND(total_discount / NULLIF(total_revenue + total_discount, 0) * 100, 2)
                                           AS discount_rate_pct
FROM ranked
WHERE revenue_rank_in_month <= 10
ORDER BY
    year DESC,
    month DESC,
    revenue_rank_in_month ASC
