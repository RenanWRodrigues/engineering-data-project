-- =============================================================================
-- Table   : gold.dim_category
-- Layer   : Gold
-- Type    : Dimension — SCD Type 1
-- Grain   : One row per category (category_id is unique)
-- Source  : silver.products (DISTINCT category values)
-- Owner   : Data Engineering
-- Updated : 2026-06-27
-- =============================================================================
-- Modeling decisions:
--   SCD Type 1 (overwrite) — category renames should apply retroactively to
--   ALL products, not just future ones. Keeping old versions would require
--   consumers to always filter _is_current = TRUE and would mean historical
--   orders show an obsolete category name. SCD1 avoids this complexity.
--
--   Source derivation — FakeStore products carry a raw category string.
--   Rather than maintaining a separate category master, dim_category is derived
--   from DISTINCT values in silver.products. Adding Escuelajs categories as
--   a second source is a documented future enhancement (see ADR-001).
--
--   Natural key = category_slug — the normalized (lowercase, trimmed) string
--   from Silver. This is stable because category renames would appear as a
--   NEW distinct value in Silver, not as an update to an existing one.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.dim_category (

    -- ── Surrogate key (PK) ─────────────────────────────────────────────────
    category_sk         BIGINT          NOT NULL    COMMENT 'Surrogate key — ABS(XXHASH64(category_slug)); stable across SCD1 updates',

    -- ── Natural key ────────────────────────────────────────────────────────
    category_id         STRING          NOT NULL    COMMENT 'Natural key — normalized category slug (e.g. "electronics", "men''s clothing")',

    -- ── Descriptive attributes ─────────────────────────────────────────────
    category_name       STRING          NOT NULL    COMMENT 'Display name (title case) derived via INITCAP(category_slug)',
    category_slug       STRING          NOT NULL    COMMENT 'Normalized lowercase string; join key with dim_product.category',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was last written to the Gold layer'

)
USING DELTA
COMMENT 'Category dimension (SCD Type 1) — product classification hierarchy; overwrites on rename to keep display names consistent across all historical records'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE gold.dim_category ZORDER BY (category_slug);
