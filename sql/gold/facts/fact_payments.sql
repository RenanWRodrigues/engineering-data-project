-- =============================================================================
-- Table   : gold.fact_payments
-- Layer   : Gold
-- Type    : Fact — Transactional
-- Grain   : One row per payment transaction
-- Source  : silver.payments + gold.dim_customer (current)
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- Modeling decisions:
--   Grain = PAYMENT — each payment record maps to exactly one order.
--   The fact carries order_sk as a FK to fact_orders, enabling cross-fact
--   analysis (e.g., payment method breakdown per order revenue band) without
--   duplicating order-level measures.
--
--   order_date proxy — FakeStore API payment records carry no independent
--   timestamp. We use _bronze_ingested_at (the Raw layer write time) as a proxy,
--   consistent with the same convention in fact_orders. Consumers must treat
--   order_date as an ingestion date, not a purchase date.
--
--   Unknown member (customer_sk = -1) — preserves fact rows when the customer
--   lookup fails. Aggregations still produce results; the -1 bucket can be
--   audited separately.
--
--   Partition strategy — (year, month) enables partition pruning for the most
--   common time-range queries without creating too many small files.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.fact_payments (

    -- ── Surrogate key (PK) ─────────────────────────────────────────────────
    payment_sk          BIGINT          NOT NULL    COMMENT 'Surrogate key — ABS(XXHASH64(payment_id)); unique per payment',

    -- ── Foreign keys ───────────────────────────────────────────────────────
    order_sk            BIGINT          NOT NULL    COMMENT 'FK → gold.fact_orders.order_sk; ABS(XXHASH64(order_id))',
    customer_sk         BIGINT          NOT NULL    COMMENT 'FK → gold.dim_customer.customer_sk; -1 = unknown customer',
    order_date_sk       INTEGER         NOT NULL    COMMENT 'FK → gold.dim_date.date_sk; derived from _bronze_ingested_at (ingestion proxy)',

    -- ── Degenerate dimensions ──────────────────────────────────────────────
    order_date          DATE            NOT NULL    COMMENT 'Calendar date of the payment (proxy: Bronze ingestion date)',

    -- ── Additive measures ──────────────────────────────────────────────────
    amount_charged      DECIMAL(18, 2)  NOT NULL    COMMENT 'Final amount charged to the customer after discounts',
    original_amount     DECIMAL(18, 2)  NOT NULL    COMMENT 'Pre-discount amount before any promotions were applied',
    discount_amount     DECIMAL(18, 2)  NOT NULL    COMMENT 'Total discount applied: original_amount - amount_charged',

    -- ── Descriptive attributes ─────────────────────────────────────────────
    payment_status      STRING          NOT NULL    COMMENT 'Normalised payment status: COMPLETED | PENDING | FAILED | REFUNDED',
    payment_method      STRING          NOT NULL    COMMENT 'Normalised payment method (e.g. CREDIT_CARD, PAYPAL)',

    -- ── Partition columns ──────────────────────────────────────────────────
    year                INTEGER         NOT NULL    COMMENT 'Partition key — calendar year of order_date',
    month               INTEGER         NOT NULL    COMMENT 'Partition key — calendar month of order_date',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _batch_id           STRING          NOT NULL    COMMENT 'Pipeline run identifier for lineage and replay',
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was written to the Gold layer'

)
USING DELTA
PARTITIONED BY (year, month)
COMMENT 'Payment fact table — one row per payment transaction; measures: amount charged, original amount, discount. FK to fact_orders, dim_customer and dim_date.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE gold.fact_payments ZORDER BY (customer_sk, order_date_sk);
