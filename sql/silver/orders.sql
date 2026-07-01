-- =============================================================================
-- Table   : silver.orders
-- Layer   : Silver
-- Source  : bronze.orders
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- The order_items ARRAY column preserves nested product data from Bronze.
-- Gold layer (fact_order_items transformer) explodes this array into line items.
-- Retaining the array in Silver avoids information loss while keeping Bronze
-- faithful to the source and Silver responsible for cleaning.
-- =============================================================================

CREATE TABLE IF NOT EXISTS silver.orders (

    -- ── Business columns ───────────────────────────────────────────────────
    order_id            BIGINT              NOT NULL    COMMENT 'Natural key — DummyJSON cart ID',
    customer_id         BIGINT              NULL        COMMENT 'FK to silver.customers.customer_id',
    order_items         ARRAY<STRUCT<
                            id:BIGINT,
                            title:STRING,
                            price:DECIMAL(18,2),
                            quantity:INT,
                            total:DECIMAL(18,2),
                            discountPercentage:DOUBLE,
                            discountedTotal:DECIMAL(18,2)
                        >>                 NULL        COMMENT 'Nested product array — exploded by Gold into fact_order_items',
    subtotal            DECIMAL(18, 2)      NULL        COMMENT 'Pre-discount cart total (renamed from Bronze total)',
    total_amount        DECIMAL(18, 2)      NULL        COMMENT 'Post-discount amount paid (renamed from discounted_total)',
    discount_amount     DECIMAL(18, 2)      NULL        COMMENT 'Derived: subtotal - total_amount',
    total_products      INTEGER             NULL        COMMENT 'Count of distinct product lines in the cart',
    total_quantity      INTEGER             NULL        COMMENT 'Sum of quantities across all items',

    -- ── Bronze lineage ─────────────────────────────────────────────────────
    _row_hash           STRING              NULL        COMMENT 'SHA-256 of Bronze business columns',
    _bronze_ingested_at TIMESTAMP           NULL        COMMENT 'Bronze pipeline write timestamp — deduplication window',
    _batch_id           STRING              NULL        COMMENT 'Pipeline run UUID',
    _source             STRING              NULL        COMMENT 'Source system (dummyjson)',

    -- ── Data Quality ───────────────────────────────────────────────────────
    _dq_flags           ARRAY<STRING>       NULL        COMMENT 'Names of failed DQ rules for this record',
    _is_valid           BOOLEAN             NULL        COMMENT 'false when any CRITICAL DQ rule fails',

    -- ── Silver metadata ────────────────────────────────────────────────────
    _silver_processed_at TIMESTAMP          NULL        COMMENT 'Silver pipeline processing timestamp',
    _silver_date        DATE                NULL        COMMENT 'Partition column — date of Silver processing'

)
USING DELTA
PARTITIONED BY (_silver_date)
COMMENT 'Cleaned and validated order records — one row per order; includes nested order_items for Gold fact_order_items.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE silver.orders ZORDER BY (order_id, customer_id);
