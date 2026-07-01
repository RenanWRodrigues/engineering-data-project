-- =============================================================================
-- Table   : silver.payments
-- Layer   : Silver
-- Source  : bronze.payments
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- Payments are synthetic — derived from DummyJSON cart data (see ADR-001).
-- payment_id = order_id (1:1 relationship).
-- payment_status is always 'COMPLETED' at Silver; future sources may introduce
-- other statuses (PENDING, FAILED, REFUNDED) via the payments DQ allowed set.
-- =============================================================================

CREATE TABLE IF NOT EXISTS silver.payments (

    -- ── Business columns ───────────────────────────────────────────────────
    payment_id          BIGINT          NOT NULL    COMMENT 'Natural key — same as order_id (1:1 per order)',
    order_id            BIGINT          NULL        COMMENT 'FK to silver.orders.order_id',
    customer_id         BIGINT          NULL        COMMENT 'FK to silver.customers.customer_id',
    amount_charged      DECIMAL(18, 2)  NULL        COMMENT 'Amount actually charged (= discounted_total from cart; DQ CRITICAL: > 0)',
    original_amount     DECIMAL(18, 2)  NULL        COMMENT 'Pre-discount cart total',
    discount_amount     DECIMAL(18, 2)  NULL        COMMENT 'Difference: original_amount - amount_charged (WARNING DQ: >= 0)',
    payment_status      STRING          NULL        COMMENT 'COMPLETED | PENDING | FAILED | REFUNDED (WARNING DQ)',
    payment_method      STRING          NULL        COMMENT 'Payment method — UNKNOWN for DummyJSON-derived records',

    -- ── Bronze lineage ─────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of payment_id, order_id, customer_id, amount_charged',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Bronze pipeline write timestamp — deduplication window',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID',
    _source             STRING          NULL        COMMENT 'Source system (dummyjson)',

    -- ── Data Quality ───────────────────────────────────────────────────────
    _dq_flags           ARRAY<STRING>   NULL        COMMENT 'Names of failed DQ rules',
    _is_valid           BOOLEAN         NULL        COMMENT 'false when payment_id is null or amount_charged <= 0',

    -- ── Silver metadata ────────────────────────────────────────────────────
    _silver_processed_at TIMESTAMP      NULL        COMMENT 'Silver pipeline processing timestamp',
    _silver_date        DATE            NULL        COMMENT 'Partition column — date of Silver processing'

)
USING DELTA
PARTITIONED BY (_silver_date)
COMMENT 'Cleaned and validated payment records — one row per order; payment_status uppercased; amount_charged validated > 0.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE silver.payments ZORDER BY (payment_id, order_id);
