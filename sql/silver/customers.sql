-- =============================================================================
-- Table   : silver.customers
-- Layer   : Silver
-- Source  : bronze.customers
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================

CREATE TABLE IF NOT EXISTS silver.customers (

    -- ── Business columns ───────────────────────────────────────────────────
    customer_id         BIGINT          NOT NULL    COMMENT 'Natural key — DummyJSON user ID',
    first_name          STRING          NULL        COMMENT 'First name (title-cased, trimmed)',
    last_name           STRING          NULL        COMMENT 'Last name (title-cased, trimmed)',
    full_name           STRING          NULL        COMMENT 'Derived: INITCAP(first_name) || " " || INITCAP(last_name)',
    email               STRING          NULL        COMMENT 'Email address (lowercased, trimmed; DQ CRITICAL: not null)',
    phone               STRING          NULL        COMMENT 'Phone number (trimmed)',
    username            STRING          NULL        COMMENT 'Login username (lowercased)',
    birth_date          DATE            NULL        COMMENT 'Birth date parsed from raw string (yyyy-MM-dd)',
    address_street      STRING          NULL        COMMENT 'Street address (trimmed)',
    address_city        STRING          NULL        COMMENT 'City (trimmed)',
    address_state       STRING          NULL        COMMENT 'State or province (trimmed)',
    address_country     STRING          NULL        COMMENT 'Country (trimmed)',
    address_postal_code STRING          NULL        COMMENT 'Postal code (trimmed)',

    -- ── Bronze lineage ─────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of customer_id, email, first_name, last_name',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Bronze pipeline write timestamp — deduplication window',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID',
    _source             STRING          NULL        COMMENT 'Source system (dummyjson)',

    -- ── Data Quality ───────────────────────────────────────────────────────
    _dq_flags           ARRAY<STRING>   NULL        COMMENT 'Names of failed DQ rules',
    _is_valid           BOOLEAN         NULL        COMMENT 'false when customer_id or email is null',

    -- ── Silver metadata ────────────────────────────────────────────────────
    _silver_processed_at TIMESTAMP      NULL        COMMENT 'Silver pipeline processing timestamp',
    _silver_date        DATE            NULL        COMMENT 'Partition column — date of Silver processing'

)
USING DELTA
PARTITIONED BY (_silver_date)
COMMENT 'Cleaned and validated customer records — full_name derived; email lowercased; birth_date parsed to DATE.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE silver.customers ZORDER BY (customer_id, email);
