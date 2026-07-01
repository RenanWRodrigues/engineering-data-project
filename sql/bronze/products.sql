-- =============================================================================
-- Table   : bronze.products
-- Layer   : Bronze
-- Source  : FakeStore API /products endpoint
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================

CREATE TABLE IF NOT EXISTS bronze.products (

    -- ── Business columns ───────────────────────────────────────────────────
    product_id          BIGINT          NOT NULL    COMMENT 'Natural key — FakeStore product ID (renamed from id)',
    title               STRING          NULL        COMMENT 'Product name — raw string, trimmed by Silver',
    price               DOUBLE          NULL        COMMENT 'Unit price as returned by the API — cast to DECIMAL(18,2) by Silver',
    description         STRING          NULL        COMMENT 'Product description — raw string, trimmed by Silver',
    category            STRING          NULL        COMMENT 'Category slug — lowercased/trimmed by Silver',
    image_url           STRING          NULL        COMMENT 'Product image URL (renamed from image)',
    rating_rate         DOUBLE          NULL        COMMENT 'Average customer rating 0.0–5.0 (flattened from rating.rate struct)',
    rating_count        INTEGER         NULL        COMMENT 'Number of customer ratings (flattened from rating.count struct)',

    -- ── Bronze metadata ────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of product_id, title, price, category — change detection',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Timestamp when this record was written to Bronze',
    _ingestion_date     DATE            NULL        COMMENT 'Partition column — date of Bronze ingestion',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID — correlates all records in the same extraction batch',
    _source             STRING          NULL        COMMENT 'Source system identifier (fakestoreapi)'

)
USING DELTA
PARTITIONED BY (_ingestion_date)
COMMENT 'Raw product records from FakeStore API — rating struct flattened; MERGE on product_id ensures idempotent re-ingestion.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE bronze.products ZORDER BY (product_id, category);
