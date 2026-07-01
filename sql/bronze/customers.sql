-- =============================================================================
-- Table   : bronze.customers
-- Layer   : Bronze
-- Source  : DummyJSON /users endpoint
-- Owner   : Data Engineering
-- Updated : 2026-06-30
-- =============================================================================
-- The address struct is flattened at Bronze ingestion.
-- birthDate is preserved as a raw STRING — Silver is responsible for date parsing.
-- =============================================================================

CREATE TABLE IF NOT EXISTS bronze.customers (

    -- ── Business columns ───────────────────────────────────────────────────
    customer_id         BIGINT          NOT NULL    COMMENT 'Natural key — DummyJSON user ID (renamed from id)',
    first_name          STRING          NULL        COMMENT 'First name (renamed from firstName) — title-cased by Silver',
    last_name           STRING          NULL        COMMENT 'Last name (renamed from lastName) — title-cased by Silver',
    email               STRING          NULL        COMMENT 'Email address — lowercased/trimmed by Silver; CRITICAL DQ in Silver',
    phone               STRING          NULL        COMMENT 'Phone number as returned by the API',
    username            STRING          NULL        COMMENT 'Login username — lowercased by Silver',
    birth_date_raw      STRING          NULL        COMMENT 'Birth date as raw string (renamed from birthDate) — parsed to DATE by Silver',
    address_street      STRING          NULL        COMMENT 'Street address (flattened from address.address)',
    address_city        STRING          NULL        COMMENT 'City (flattened from address.city)',
    address_state       STRING          NULL        COMMENT 'State or province (flattened from address.state)',
    address_country     STRING          NULL        COMMENT 'Country (flattened from address.country)',
    address_postal_code STRING          NULL        COMMENT 'Postal code (flattened from address.postalCode)',

    -- ── Bronze metadata ────────────────────────────────────────────────────
    _row_hash           STRING          NULL        COMMENT 'SHA-256 of customer_id, email, first_name, last_name — change detection',
    _bronze_ingested_at TIMESTAMP       NULL        COMMENT 'Timestamp when this record was written to Bronze',
    _ingestion_date     DATE            NULL        COMMENT 'Partition column — date of Bronze ingestion',
    _batch_id           STRING          NULL        COMMENT 'Pipeline run UUID — correlates all records in the same extraction batch',
    _source             STRING          NULL        COMMENT 'Source system identifier (dummyjson)'

)
USING DELTA
PARTITIONED BY (_ingestion_date)
COMMENT 'Raw customer records from DummyJSON /users — address struct flattened; birthDate kept as STRING; MERGE on customer_id ensures idempotent re-ingestion.'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE bronze.customers ZORDER BY (customer_id, email);
