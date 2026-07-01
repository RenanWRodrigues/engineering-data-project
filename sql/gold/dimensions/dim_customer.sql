-- =============================================================================
-- Table   : gold.dim_customer
-- Layer   : Gold
-- Type    : Dimension — SCD Type 2
-- Grain   : One row per customer version (customer_id + _valid_from)
-- Source  : silver.customers
-- Owner   : Data Engineering
-- Updated : 2026-06-27
-- =============================================================================
-- Modeling decisions:
--   SCD2 — customer attributes that change over time (email, address, name)
--   must be preserved so historical fact_orders rows reflect the customer
--   profile that existed AT THE TIME OF THE ORDER. A type-1 overwrite would
--   silently corrupt historical analysis.
--
--   Surrogate key strategy — ABS(XXHASH64(customer_id, valid_from_yyyymmdd)).
--   Deterministic: re-running the Gold job produces the same SK, so MERGE
--   is idempotent. Avoids sequence generators that break on cluster restart.
--
--   Unknown member — customer_sk = -1 is reserved for orders whose customer
--   cannot be resolved. This prevents NULL FK propagation in GROUP BY queries.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.dim_customer (

    -- ── Surrogate key (PK) ─────────────────────────────────────────────────
    customer_sk         BIGINT          NOT NULL    COMMENT 'Surrogate key — ABS(XXHASH64(customer_id, valid_from_yyyymmdd))',

    -- ── Natural key ────────────────────────────────────────────────────────
    customer_id         BIGINT          NOT NULL    COMMENT 'Natural key — DummyJSON user ID; NOT unique in this table (multiple SCD2 versions)',

    -- ── Descriptive attributes ─────────────────────────────────────────────
    first_name          STRING                      COMMENT 'Given name (title case, trimmed)',
    last_name           STRING                      COMMENT 'Family name (title case, trimmed)',
    full_name           STRING                      COMMENT 'Derived: CONCAT(first_name, " ", last_name)',
    email               STRING                      COMMENT 'Contact email (lowercase, trimmed); triggers new SCD2 version on change',
    phone               STRING                      COMMENT 'Phone number as provided by source system',
    username            STRING                      COMMENT 'Platform username (lowercase)',
    birth_date          DATE                        COMMENT 'Date of birth parsed from ISO 8601 string',
    city                STRING                      COMMENT 'Residential city; triggers new SCD2 version on change',
    state               STRING                      COMMENT 'State or province',
    country             STRING                      COMMENT 'Country of residence; triggers new SCD2 version on change',
    postal_code         STRING                      COMMENT 'Postal or ZIP code',

    -- ── SCD Type 2 metadata ────────────────────────────────────────────────
    _is_current         BOOLEAN         NOT NULL    COMMENT 'TRUE for the active (most recent) version of this customer',
    _valid_from         DATE            NOT NULL    COMMENT 'Date from which this version is effective (inclusive)',
    _valid_to           DATE            NOT NULL    COMMENT 'Date until which this version is effective (exclusive); 9999-12-31 for current rows',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was written to the Gold layer'

)
USING DELTA
COMMENT 'Customer dimension (SCD Type 2) — preserves full history of customer attribute changes for accurate historical revenue analysis'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- =============================================================================
-- Indexes / Z-ORDER (run after initial load)
-- =============================================================================
-- OPTIMIZE gold.dim_customer ZORDER BY (customer_id, _is_current);
