-- =============================================================================
-- Table   : bronze.payments
-- Layer   : Bronze
-- Source  : DummyJSON /carts endpoint (derived — same source as orders)
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- Payments are synthetic: each cart represents a completed purchase.
-- payment_id and order_id both equal the cart ID (1:1 relationship).
-- payment_status is always COMPLETED at this layer — DummyJSON does not model
-- payment lifecycle. Future real payment sources may introduce PENDING/FAILED.
-- =============================================================================

CREATE TABLE IF NOT EXISTS bronze.payments (

    -- ── Business columns ───────────────────────────────────────────────────
    payment_id          BIGINT          NOT NULL    COMMENT 'Natural key — same as cart ID (1:1 per order)',
    order_id            BIGINT          NULL        COMMENT 'FK to bronze.orders.order_id — same value as payment_id for DummyJSON',
    customer_id         BIGINT          NULL        COMMENT 'FK to bronze.customers.customer_id (renamed from userId)',
    amount_charged      DECIMAL(18, 2)  NULL        COMMENT 'Post-discount amount charged (renamed from discountedTotal); DQ CRITICAL > 0 in Silver',
    original_amount     DECIMAL(18, 2)  NULL        COMMENT 'Pre-discount cart total (renamed from total)',
    discount_amount     DECIMAL(18, 2)  NULL        COMMENT 'Derived: original_amount - amount_charged',
    payment_status      STRING          NULL        COMMENT 'Always COMPLETED for DummyJSON-derived records; uppercased by Silver',
    payment_method      STRING          NULL        COMMENT 'Always UNKNOWN for DummyJSON-derived records',

    -- ── Bronze metadata ────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of payment_id, order_id, customer_id, amount_charged — change detection',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Timestamp when this record was written to Bronze',
    _ingestion_date     DATE            NULL        COMMENT 'Partition column — date of Bronze ingestion',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID — correlates all records in the same extraction batch',
    _source             STRING          NULL        COMMENT 'Source system identifier (dummyjson)'

)
USING DELTA
PARTITIONED BY (_ingestion_date)
COMMENT 'Synthetic payment records derived from DummyJSON carts — one row per order; MERGE on payment_id ensures idempotent re-ingestion.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE bronze.payments ZORDER BY (payment_id, order_id, customer_id);
