-- =============================================================================
-- Table   : silver.products
-- Layer   : Silver
-- Source  : bronze.products
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================

CREATE TABLE IF NOT EXISTS silver.products (

    -- ── Business columns ───────────────────────────────────────────────────
    product_id          BIGINT          NOT NULL    COMMENT 'Natural key — FakeStore product ID',
    title               STRING          NULL        COMMENT 'Product name (trimmed)',
    price               DECIMAL(18, 2)  NULL        COMMENT 'Unit price (DQ: must be > 0)',
    description         STRING          NULL        COMMENT 'Product description (trimmed)',
    category            STRING          NULL        COMMENT 'Category slug — lowercased and trimmed (e.g. electronics)',
    image_url           STRING          NULL        COMMENT 'Product image URL',
    rating_rate         DOUBLE          NULL        COMMENT 'Average customer rating 0.0–5.0 (WARNING DQ if outside range)',
    rating_count        INTEGER         NULL        COMMENT 'Number of customer ratings',

    -- ── Bronze lineage ─────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of product_id, title, price, category',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Bronze pipeline write timestamp — deduplication window',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID',
    _source             STRING          NULL        COMMENT 'Source system (fakestoreapi)',

    -- ── Data Quality ───────────────────────────────────────────────────────
    _dq_flags           ARRAY<STRING>   NULL        COMMENT 'Names of failed DQ rules',
    _is_valid           BOOLEAN         NULL        COMMENT 'false when any CRITICAL DQ rule fails',

    -- ── Silver metadata ────────────────────────────────────────────────────
    _silver_processed_at TIMESTAMP      NULL        COMMENT 'Silver pipeline processing timestamp',
    _silver_date        DATE            NULL        COMMENT 'Partition column — date of Silver processing'

)
USING DELTA
PARTITIONED BY (_silver_date)
COMMENT 'Cleaned and validated product records — category lowercased for consistent joins with dim_category.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE silver.products ZORDER BY (product_id, category);
