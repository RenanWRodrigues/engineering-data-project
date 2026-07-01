-- =============================================================================
-- Table   : gold.agg_revenue_daily
-- Layer   : Gold
-- Type    : Aggregation
-- Grain   : One row per calendar day
-- Source  : gold.fact_orders
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- Update strategy: overwrite_partition per (year) — idempotent re-runs.
-- Re-running the aggregation for a year replaces all months in that year.
-- This is intentional: fact_orders may receive late-arriving orders that
-- change daily totals retroactively (within the same year partition).
--
-- avg_order_value uses DIVIDE semantics: 0.00 when no orders exist for the day.
-- This is enforced at pipeline level — do not divide at query time.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.agg_revenue_daily (

    -- ── Keys ──────────────────────────────────────────────────────────────────
    date_sk             INTEGER         NOT NULL    COMMENT 'FK → gold.dim_date.date_sk (YYYYMMDD format)',
    agg_date            DATE            NOT NULL    COMMENT 'Calendar date of aggregation. Denormalized for BI convenience.',

    -- ── Partition columns ──────────────────────────────────────────────────
    year                INTEGER         NOT NULL    COMMENT 'Partition key — calendar year',
    month               INTEGER         NOT NULL    COMMENT 'Calendar month (not a partition column — overwrite covers the full year)',

    -- ── Measures ──────────────────────────────────────────────────────────────
    total_revenue       DECIMAL(18, 2)  NOT NULL    COMMENT 'Sum of fact_orders.total_amount — what customers actually paid',
    gross_revenue       DECIMAL(18, 2)  NOT NULL    COMMENT 'Sum of fact_orders.subtotal — pre-discount cart totals',
    total_discount      DECIMAL(18, 2)  NOT NULL    COMMENT 'Sum of fact_orders.discount_amount — total promotions applied',
    total_orders        INTEGER         NOT NULL    COMMENT 'COUNT(DISTINCT order_id) for the day',
    total_items         INTEGER         NOT NULL    COMMENT 'Sum of fact_orders.total_quantity — units sold',
    avg_order_value     DECIMAL(18, 2)  NOT NULL    COMMENT 'total_revenue / total_orders; 0.00 when total_orders = 0',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _batch_id           STRING          NOT NULL    COMMENT 'Pipeline run identifier',
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Timestamp when this partition was written'

)
USING DELTA
PARTITIONED BY (year)
COMMENT 'Daily revenue aggregation — one row per calendar day; pre-aggregated from fact_orders to avoid full table scans in Power BI dashboards.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);
