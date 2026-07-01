-- =============================================================================
-- Table   : gold.fact_orders
-- Layer   : Gold
-- Type    : Fact — Transactional
-- Grain   : One row per order (DummyJSON cart = completed purchase session)
-- Source  : silver.orders + gold.dim_customer (current)
-- Owner   : Data Engineering
-- Updated : 2026-06-27
-- =============================================================================
-- Modeling decisions:
--   Grain = ORDER — not line item. One cart maps to one order regardless of
--   how many products it contains. Line-item analysis is handled by
--   fact_order_items (which has the product_sk and category_sk FKs).
--   This separation prevents fact table proliferation while keeping each table
--   at a single, well-defined grain.
--
--   No product_sk / category_sk — a single order may contain products from
--   multiple categories. Flattening this M:N into the order fact would require
--   fan-out rows, violating the one-row-per-order grain. See fact_order_items.
--
--   order_date proxy — DummyJSON carts have no timestamp. We use
--   _bronze_ingested_at (the Raw layer write time) as a proxy. This is
--   documented so consumers know the order_date reflects ingestion, not purchase.
--
--   Unknown member (customer_sk = -1) — preserves fact rows when the customer
--   lookup fails. Aggregations still produce results; the -1 bucket can be
--   audited separately.
--
--   Partition strategy — (year, month) enables partition pruning for the most
--   common time-range queries without creating too many small files.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.fact_orders (

    -- ── Surrogate key (PK) ─────────────────────────────────────────────────
    order_sk            BIGINT          NOT NULL    COMMENT 'Surrogate key — ABS(XXHASH64(order_id)); unique per order',

    -- ── Natural key ────────────────────────────────────────────────────────
    order_id            BIGINT          NOT NULL    COMMENT 'Natural key — DummyJSON cart ID',

    -- ── Foreign keys ───────────────────────────────────────────────────────
    customer_sk         BIGINT          NOT NULL    COMMENT 'FK → gold.dim_customer.customer_sk; -1 = unknown customer',
    order_date_sk       INTEGER         NOT NULL    COMMENT 'FK → gold.dim_date.date_sk; derived from _bronze_ingested_at (ingestion proxy)',

    -- ── Degenerate dimensions ──────────────────────────────────────────────
    order_date          DATE            NOT NULL    COMMENT 'Calendar date of the order (proxy: Bronze ingestion date)',

    -- ── Additive measures ──────────────────────────────────────────────────
    subtotal            DECIMAL(18, 2)  NOT NULL    COMMENT 'Pre-discount cart total (sum of unit_price × quantity per item)',
    discount_amount     DECIMAL(18, 2)  NOT NULL    COMMENT 'Total promotions applied: subtotal - total_amount',
    total_amount        DECIMAL(18, 2)  NOT NULL    COMMENT 'Final amount charged to customer (post-discount)',
    total_products      INTEGER         NOT NULL    COMMENT 'Count of distinct product lines in the order',
    total_quantity      INTEGER         NOT NULL    COMMENT 'Sum of all item quantities in the order',

    -- ── Partition columns ──────────────────────────────────────────────────
    year                INTEGER         NOT NULL    COMMENT 'Partition key — calendar year of order_date',
    month               INTEGER         NOT NULL    COMMENT 'Partition key — calendar month of order_date',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _batch_id           STRING          NOT NULL    COMMENT 'Pipeline run identifier for lineage and replay',
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was written to the Gold layer'

)
USING DELTA
PARTITIONED BY (year, month)
COMMENT 'Order fact table — one row per order; measures: revenue, discounts, quantity. FK to dim_customer and dim_date. Line items in fact_order_items.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE gold.fact_orders ZORDER BY (customer_sk, order_date_sk);
