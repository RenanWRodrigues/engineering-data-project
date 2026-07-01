-- =============================================================================
-- Query   : Category Revenue Performance
-- Layer   : Gold
-- Purpose : Demonstrates the Galaxy Schema cross-fact join pattern.
--           Shows revenue contribution, basket size, and avg price per category.
-- Tables  : fact_order_items, dim_category, dim_product, dim_date
-- =============================================================================
WITH item_base AS (
    SELECT cat.category_sk,
        cat.category_name,
        d.year,
        d.quarter,
        d.month,
        d.month_name,
        items.product_id,
        items.order_id,
        items.quantity,
        items.unit_price,
        items.line_total,
        items.line_subtotal - items.line_total AS line_discount_amount
    FROM gold.fact_order_items AS items
        INNER JOIN gold.dim_category AS cat ON items.category_sk = cat.category_sk
        INNER JOIN gold.dim_date AS d ON items.order_date_sk = d.date_sk
    WHERE items.category_sk != -1
        AND d.year >= 2024
),
category_monthly AS (
    SELECT category_sk,
        category_name,
        year,
        quarter,
        month,
        month_name,
        COUNT(DISTINCT order_id) AS orders_with_category,
        COUNT(DISTINCT product_id) AS distinct_products_sold,
        SUM(quantity) AS units_sold,
        SUM(line_total) AS net_revenue,
        SUM(line_subtotal) AS gross_revenue,
        SUM(line_discount_amount) AS total_discount,
        AVG(unit_price) AS avg_unit_price
    FROM item_base
    GROUP BY category_sk,
        category_name,
        year,
        quarter,
        month,
        month_name
),
totals AS (
    SELECT year,
        month,
        SUM(net_revenue) AS month_total_revenue
    FROM category_monthly
    GROUP BY year,
        month
)
SELECT cm.year,
    cm.quarter,
    cm.month,
    cm.month_name,
    cm.category_name,
    cm.orders_with_category,
    cm.distinct_products_sold,
    cm.units_sold,
    ROUND(cm.net_revenue, 2) AS net_revenue,
    ROUND(cm.gross_revenue, 2) AS gross_revenue,
    ROUND(cm.total_discount, 2) AS total_discount,
    ROUND(cm.avg_unit_price, 2) AS avg_unit_price,
    ROUND(
        cm.net_revenue / NULLIF(t.month_total_revenue, 0) * 100,
        2
    ) AS revenue_share_pct,
    RANK() OVER (
        PARTITION BY cm.year,
        cm.month
        ORDER BY cm.net_revenue DESC
    ) AS category_rank_in_month
FROM category_monthly AS cm
    INNER JOIN totals AS t ON cm.year = t.year
    AND cm.month = t.month
ORDER BY cm.year DESC,
    cm.month DESC,
    cm.net_revenue DESC