-- =============================================================================
-- Table   : gold.dim_date
-- Layer   : Gold
-- Type    : Dimension — Static (no SCD; date facts never change)
-- Grain   : One row per calendar day
-- Source  : Generated — SEQUENCE(2020-01-01, 2030-12-31, INTERVAL 1 DAY)
-- Owner   : Data Engineering
-- Updated : 2026-06-27
-- =============================================================================
-- Modeling decisions:
--   date_sk = YYYYMMDD integer — serves as BOTH surrogate key AND natural key.
--   This is the standard DW date key pattern. The integer representation:
--     (a) is human-readable in query results and reports
--     (b) enables range filters without CAST: date_sk BETWEEN 20240101 AND 20241231
--     (c) sorts naturally (ASC = chronological)
--   A separate row_number() SK would add no value and complicate range filtering.
--
--   Pre-generated range (2020–2030) — covers all historical data from our
--   APIs and gives 4+ years of forward capacity. Re-generating a wider range
--   replaces all rows (MERGE on date_sk is idempotent).
--
--   No SCD metadata — calendar facts (year, month, quarter) never change.
--   The table is overwritten on each Gold job run.
--
--   is_weekend convention — Spark dayofweek(): 1 = Sunday, 7 = Saturday.
--   is_weekend = dayofweek IN (1, 7). Weekday starts Monday.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.dim_date (

    -- ── Surrogate key = Natural key (PK) ───────────────────────────────────
    date_sk             INTEGER         NOT NULL    COMMENT 'PK and NK — date in YYYYMMDD format (e.g. 20240115); unique per calendar day',

    -- ── Date attributes ────────────────────────────────────────────────────
    date                DATE            NOT NULL    COMMENT 'Calendar date (ISO 8601)',
    year                INTEGER         NOT NULL    COMMENT 'Calendar year (e.g. 2024)',
    quarter             INTEGER         NOT NULL    COMMENT 'Quarter of the year: 1, 2, 3 or 4',
    month               INTEGER         NOT NULL    COMMENT 'Month of the year: 1 (January) through 12 (December)',
    month_name          STRING          NOT NULL    COMMENT 'Full month name in English (e.g. "January")',
    week_of_year        INTEGER         NOT NULL    COMMENT 'ISO week number: 1 through 53',
    day_of_month        INTEGER         NOT NULL    COMMENT 'Day within the month: 1 through 31',
    day_of_week         INTEGER         NOT NULL    COMMENT 'Day of the week: 1 = Sunday, 7 = Saturday (Spark convention)',
    day_of_week_name    STRING          NOT NULL    COMMENT 'Full weekday name in English (e.g. "Monday")',
    is_weekend          BOOLEAN         NOT NULL    COMMENT 'TRUE for Saturday (7) and Sunday (1)',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was written to the Gold layer'

)
USING DELTA
PARTITIONED BY (year)
COMMENT 'Date dimension — pre-generated calendar spine from 2020-01-01 to 2030-12-31; partitioned by year for efficient time-range scans'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);
