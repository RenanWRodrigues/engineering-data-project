-- =============================================================================
-- Query   : Customer Lifetime Value (LTV)
-- Layer   : Gold
-- Purpose : Ranks customers by total revenue generated, enriched with order
--           frequency, average order value, and activity recency (RFM proxy).
--           Results feed the Customers dashboard in Power BI.
-- Tables  : fact_orders, dim_customer, dim_date
-- =============================================================================

WITH
customer_orders AS (
    SELECT
        ord.customer_sk,
        cust.customer_id,
        cust.full_name,
        cust.email,
        cust.city,
        cust.country,
        d.year,
        d.month,
        ord.order_sk,
        ord.total_amount,
        ord.discount_amount,
        ord.total_quantity,
        ord.order_date
    FROM gold.fact_orders AS ord
    INNER JOIN gold.dim_customer AS cust
        ON  ord.customer_sk = cust.customer_sk
        AND cust._is_current = TRUE
    INNER JOIN gold.dim_date AS d
        ON ord.order_date_sk = d.date_sk
    WHERE ord.customer_sk <> -1
),
customer_lifetime AS (
    SELECT
        customer_sk,
        customer_id,
        full_name,
        email,
        city,
        country,
        COUNT(DISTINCT order_sk)            AS total_orders,
        SUM(total_amount)                   AS total_revenue,
        SUM(discount_amount)                AS total_discount,
        SUM(total_quantity)                 AS total_items,
        AVG(total_amount)                   AS avg_order_value,
        MIN(order_date)                     AS first_order_date,
        MAX(order_date)                     AS last_order_date,
        DATEDIFF(MAX(order_date), MIN(order_date)) AS customer_lifespan_days
    FROM customer_orders
    GROUP BY
        customer_sk,
        customer_id,
        full_name,
        email,
        city,
        country
),
ltv_with_segment AS (
    SELECT
        *,
        ROUND(total_revenue, 2)             AS lifetime_value,
        ROUND(avg_order_value, 2)           AS avg_order_value_rounded,
        ROUND(
            DIVIDE(total_discount, total_revenue + total_discount, 0) * 100,
            2
        )                                   AS discount_rate_pct,
        NTILE(4) OVER (ORDER BY total_revenue DESC) AS revenue_quartile,
        RANK() OVER (ORDER BY total_revenue DESC)   AS revenue_rank
    FROM customer_lifetime
)
SELECT
    revenue_rank,
    customer_id,
    full_name,
    email,
    city,
    country,
    total_orders,
    total_items,
    lifetime_value,
    avg_order_value_rounded             AS avg_order_value,
    total_discount,
    discount_rate_pct,
    first_order_date,
    last_order_date,
    customer_lifespan_days,
    CASE revenue_quartile
        WHEN 1 THEN 'Champion'
        WHEN 2 THEN 'Loyal'
        WHEN 3 THEN 'Potential'
        WHEN 4 THEN 'At Risk'
    END                                 AS customer_segment
FROM ltv_with_segment
ORDER BY revenue_rank ASC
