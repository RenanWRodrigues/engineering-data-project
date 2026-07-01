-- =============================================================================
-- Table   : gold.dim_product
-- Layer   : Gold
-- Type    : Dimension — SCD Type 2
-- Grain   : One row per product version (product_id + _valid_from)
-- Source  : silver.products + gold.dim_category
-- Owner   : Data Engineering
-- Updated : 2026-06-27
-- =============================================================================
-- Modeling decisions:
--   SCD2 — price changes and category reclassifications must be tracked so
--   that fact_order_items always joins to the product attributes that were
--   active when the order was placed. SCD1 (overwrite) would corrupt the
--   unit_price / margin analysis for historical orders.
--
--   category_sk FK — references dim_category for drill-down analysis. The raw
--   category string is also retained as a denormalized attribute so that
--   queries requiring only the category name avoid joining dim_category.
--   This is a deliberate Star Schema trade-off: slight redundancy in exchange
--   for fewer joins on the most common access path.
--
--   Unknown member — category_sk = -1 when no matching category row exists.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.dim_product (

    -- ── Surrogate key (PK) ─────────────────────────────────────────────────
    product_sk          BIGINT          NOT NULL    COMMENT 'Surrogate key — ABS(XXHASH64(product_id, valid_from_yyyymmdd))',

    -- ── Natural key ────────────────────────────────────────────────────────
    product_id          BIGINT          NOT NULL    COMMENT 'Natural key — FakeStore product ID; NOT unique (multiple SCD2 versions)',

    -- ── Foreign keys ───────────────────────────────────────────────────────
    category_sk         BIGINT          NOT NULL    COMMENT 'FK → gold.dim_category.category_sk; -1 = unknown category',

    -- ── Descriptive attributes ─────────────────────────────────────────────
    title               STRING                      COMMENT 'Product title (trimmed); triggers SCD2 on change',
    price               DECIMAL(18, 2)              COMMENT 'Unit price at the time this version became effective; triggers SCD2 on change',
    category            STRING                      COMMENT 'Denormalized category slug (lowercase) from Silver; triggers SCD2 on change',
    description         STRING                      COMMENT 'Product description (trimmed); triggers SCD2 on change',
    image_url           STRING                      COMMENT 'Product image URL as provided by FakeStore API',
    rating_rate         DOUBLE                      COMMENT 'Average customer rating (0.0 – 5.0)',
    rating_count        INTEGER                     COMMENT 'Total number of ratings',

    -- ── SCD Type 2 metadata ────────────────────────────────────────────────
    _is_current         BOOLEAN         NOT NULL    COMMENT 'TRUE for the active (most recent) version of this product',
    _valid_from         DATE            NOT NULL    COMMENT 'Date from which this version is effective (inclusive)',
    _valid_to           DATE            NOT NULL    COMMENT 'Date until which this version is effective (exclusive); 9999-12-31 for current rows',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was written to the Gold layer'

)
USING DELTA
COMMENT 'Product dimension (SCD Type 2) — tracks product price and category changes to support accurate historical margin and revenue analysis'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE gold.dim_product ZORDER BY (product_id, _is_current);
