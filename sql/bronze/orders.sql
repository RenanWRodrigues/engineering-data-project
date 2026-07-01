-- =============================================================================
-- Table   : bronze.orders
-- Layer   : Bronze
-- Source  : DummyJSON /carts endpoint
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- Each cart record from DummyJSON is treated as a completed order.
-- The order_items ARRAY preserves all nested product data from the raw payload.
-- No business transformations here — Silver is responsible for cleaning.
-- =============================================================================

CREATE TABLE IF NOT EXISTS bronze.orders (

    -- ── Business columns ───────────────────────────────────────────────────
    order_id            BIGINT          NOT NULL    COMMENT 'Natural key — DummyJSON cart ID (renamed from id)',
    customer_id         BIGINT          NULL        COMMENT 'FK to silver.customers.customer_id (renamed from userId)',
    order_items         ARRAY<STRUCT<
                            id:BIGINT,
                            title:STRING,
                            price:DOUBLE,
                            quantity:INT,
                            total:DOUBLE,
                            discountPercentage:DOUBLE,
                            discountedTotal:DOUBLE
                        >>             NULL        COMMENT 'Nested product lines from raw cart; exploded by Gold into fact_order_items',
    total               DOUBLE          NULL        COMMENT 'Pre-discount cart total (raw field name preserved from DummyJSON)',
    discounted_total    DOUBLE          NULL        COMMENT 'Post-discount total actually charged (renamed from discountedTotal)',
    total_products      INTEGER         NULL        COMMENT 'Count of distinct product lines in the cart',
    total_quantity      INTEGER         NULL        COMMENT 'Sum of product quantities across all line items',

    -- ── Bronze metadata ────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of order_id, customer_id, total, discounted_total — change detection',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Timestamp when this record was written to Bronze',
    _ingestion_date     DATE            NULL        COMMENT 'Partition column — date of Bronze ingestion',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID — correlates all records in the same extraction batch',
    _source             STRING          NULL        COMMENT 'Source system identifier (dummyjson)'

)
USING DELTA
PARTITIONED BY (_ingestion_date)
COMMENT 'Raw order records from DummyJSON /carts — one row per cart; MERGE on order_id ensures idempotent re-ingestion.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE bronze.orders ZORDER BY (order_id, customer_id);
