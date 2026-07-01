# Medallion Architecture

## Overview

The platform uses the **Medallion Architecture** (also known as Delta Lake Architecture or Multi-Hop Architecture), a data design pattern that progressively refines data through four distinct layers: Raw, Bronze, Silver, and Gold.

Each layer has a single, well-defined responsibility. Transitions between layers enforce contracts — if a contract is violated, the pipeline fails loudly rather than propagating corrupted data silently.

---

## Layers

### Raw Layer — Land Everything

**Responsibility:** Persist API responses exactly as received, partitioned by ingestion date.

**Technology:** NDJSON files on local filesystem (development) or cloud object storage (production).

**Rules:**
- No transformation, no filtering, no rejection
- Partition path: `{raw_layer_path}/ingestion_date=YYYY-MM-DD/{source}/{domain}/`
- One file per pipeline batch: `batch_{uuid}.ndjson`
- Files are immutable after landing — never overwritten or modified

**Why NDJSON instead of Parquet at this layer:**
- Human-readable for debugging without Spark
- Tolerates schema evolution transparently (`extra="allow"` in Pydantic models)
- Avoids schema commitment before we understand the data fully

**Metadata fields added at ingestion:**
- File path encodes `source`, `domain`, and `ingestion_date`
- Pydantic validates each record; invalid records are logged and skipped (not rejected)
- `batch_id` is a UUID generated per pipeline run for end-to-end traceability

---

### Bronze Layer — Schema Enforcement

**Responsibility:** Read Raw NDJSON, apply an explicit PySpark schema, flatten nested structures, rename fields to canonical names, and write Delta tables.

**Technology:** PySpark + Delta Lake. MERGE INTO for upserts.

**Rules:**
- Schema is always explicit — never `spark.read.json(path)` without a schema
- Rename API-native field names to canonical snake_case (e.g., `userId` → `customer_id`)
- Flatten nested structs (e.g., `rating.rate` → `rating_rate`)
- Compute `_row_hash` as SHA-256 of the business key + change-detection columns
- Add metadata: `_bronze_ingested_at`, `_batch_id`, `_source`
- Partition by `_ingestion_date` (date extracted from file path)

**Deduplication strategy:**
- MERGE key: natural business key (e.g., `product_id`, `order_id`)
- On match: update only if `_row_hash` changed (no unnecessary writes)
- On no match: insert new record

**What Bronze does NOT do:**
- Clean nulls or apply defaults
- Validate business rules
- Derive new fields beyond direct schema mapping

```mermaid
flowchart LR
    NDJSON["Raw NDJSON\n{source}/{domain}/\nbatch_*.ndjson"]
    READ["Read with\nexplicit schema"]
    MAP["Field mapping\n+ type casting\n+ struct flattening"]
    HASH["Compute\n_row_hash"]
    META["Add metadata\n_batch_id\n_source\n_ingested_at"]
    MERGE["MERGE INTO\nDelta Table"]
    OPT["OPTIMIZE\n+ ZORDER"]

    NDJSON --> READ --> MAP --> HASH --> META --> MERGE --> OPT
```

---

### Silver Layer — Quality Gate

**Responsibility:** Clean Bronze records, deduplicate by natural key, apply Data Quality rules, and block promotion if critical failures exceed the threshold.

**Technology:** PySpark + Delta Lake + DQChecker.

**Cleaning operations (domain-specific):**
- Trim whitespace from all string fields
- Standardize null representations (`""`, `"null"`, `"N/A"` → `null`)
- Derive computed fields (e.g., `full_name = first_name + " " + last_name`)
- Standardize formats (e.g., phone numbers, email lowercase)

**Deduplication strategy:**
- Window function over `natural_key`, ordered by `_bronze_ingested_at DESC`
- Keep only `row_number() = 1` per natural key
- Ensures one canonical record per business entity

**Data Quality enforcement:**

```mermaid
flowchart TD
    DF["Bronze DataFrame"]
    CLEAN["Clean &\nStandardize"]
    DEDUP["Deduplicate\nby natural key"]
    DQ["DQChecker\napply all rules"]

    CRITICAL{"Any CRITICAL\nrule > threshold?"}
    BLOCK["Raise DQCriticalFailure\nNo data written\nPipeline exits non-zero"]
    FLAG["Tag records\n_is_valid, _dq_flags"]
    MERGE["MERGE INTO\nSilver Delta Table"]

    DF --> CLEAN --> DEDUP --> DQ --> CRITICAL
    CRITICAL -->|"Yes"| BLOCK
    CRITICAL -->|"No"| FLAG --> MERGE
```

**DQ rule severities:**

| Severity | Effect |
|---|---|
| `CRITICAL` | Blocks promotion if failure rate > `dq_critical_fail_threshold` (default 50%) |
| `WARNING` | Records are flagged with `_dq_flags`; promotion proceeds |
| `INFO` | Informational only; never blocks |

**Output metadata columns:**
- `_is_valid` — `true` if no CRITICAL rules failed for this record
- `_dq_flags` — JSON array of rule names that failed
- `_silver_processed_at` — timestamp of Silver write

---

### Gold Layer — Star Schema

**Responsibility:** Build the analytical model — dimensions, fact tables, and aggregations — consuming only valid Silver records (`_is_valid = true`).

**Technology:** PySpark + Delta Lake + deterministic surrogate keys.

**Schema pattern:** Galaxy Schema (two-fact Kimball Bus Architecture)

**Execution dependency order:**

```mermaid
flowchart TD
    DD["dim_date\n(generated, no Silver source)"]
    DC["dim_category\n(silver.products distinct categories)"]
    DCU["dim_customer\n(silver.customers, SCD2)"]
    DP["dim_product\n(silver.products + dim_category, SCD2)"]
    FO["fact_orders\n(silver.orders + dim_customer)"]
    FOI["fact_order_items\n(silver.orders + dim_product)"]
    AGG["agg_revenue_daily\n(fact_orders aggregate)"]

    DD --> FO
    DC --> DP
    DCU --> FO
    DP --> FOI
    FO --> AGG
    FO --> FOI
```

**Surrogate key design:**

```python
surrogate_key = F.abs(F.xxhash64(F.col("natural_key")))
```

- `XXHASH64` is deterministic for the same input — identical across pipeline re-runs
- `ABS()` ensures positive integers (avoids signed 64-bit edge cases)
- No sequence generator — no dependency on run order or state

**SCD Type 2 implementation:**

```
On dimension change:
  1. Existing current record → set _is_current = false, _valid_to = NOW()
  2. New record → insert with _is_current = true, _valid_from = NOW(), _valid_to = 9999-12-31
  3. Unchanged records → no action (MERGE condition guards this)
```

**Unknown member convention:**
- Surrogate key `= -1` is reserved for "unknown" across all dimensions
- Fact records that cannot resolve a dimension FK use `-1`
- Prevents fact record loss due to late-arriving dimension data

---

## Layer Comparison

| Attribute | Raw | Bronze | Silver | Gold |
|---|---|---|---|---|
| Format | NDJSON files | Delta Lake | Delta Lake | Delta Lake |
| Schema | None (API native) | Explicit PySpark | Cleaned + derived | Star Schema |
| Deduplication | None | By hash (change detection) | By natural key (latest) | N/A (no duplicates from Silver) |
| Data Quality | None | None | CRITICAL blocking | Filtered (`_is_valid = true`) |
| Historical data | Files accumulate | MERGE (no history) | MERGE (no history) | SCD2 for dimensions |
| Access | Pipeline only | Pipeline only | Pipeline only | Power BI DirectQuery |
| Partition | `ingestion_date` | `_ingestion_date` | Domain-specific | `year`, `month` for facts |

---

## Data Flow Diagram

```mermaid
sequenceDiagram
    participant API as External APIs
    participant ING as IngestionPipeline
    participant RAW as Raw Layer
    participant BRZ as BronzeJob
    participant SLV as SilverJob
    participant GLD as GoldJob
    participant BI as Power BI

    ING->>API: HTTP GET (with retry)
    API-->>ING: JSON response
    ING->>ING: Pydantic validation
    ING->>RAW: Write batch_*.ndjson

    BRZ->>RAW: Read NDJSON (explicit schema)
    BRZ->>BRZ: Map fields, compute hash
    BRZ->>BRZ: Add metadata columns
    BRZ->>BRZ: MERGE INTO bronze.{domain}

    SLV->>BRZ: Read bronze.{domain}
    SLV->>SLV: Clean + standardize
    SLV->>SLV: Deduplicate by natural key
    SLV->>SLV: Apply DQ rules
    alt CRITICAL failure
        SLV-->>SLV: Raise DQCriticalFailure (no write)
    else All checks pass
        SLV->>SLV: Tag _is_valid, _dq_flags
        SLV->>SLV: MERGE INTO silver.{domain}
    end

    GLD->>SLV: Read silver.* WHERE _is_valid = true
    GLD->>GLD: Build dimensions (SCD2)
    GLD->>GLD: Build facts (surrogate keys)
    GLD->>GLD: Build aggregations
    GLD->>GLD: MERGE INTO gold.*

    BI->>GLD: DirectQuery (SQL over Delta)
    GLD-->>BI: Query results
```

---

## Technology Decisions

| Decision | Choice | Alternative Considered | Reason |
|---|---|---|---|
| Storage format | Delta Lake | Parquet, Iceberg | ACID transactions, time travel, MERGE support, native Databricks integration |
| Processing engine | PySpark | Pandas, Polars, dbt | Scale beyond single-machine, native Delta support, Databricks runtime |
| Schema modeling | Star Schema (Galaxy) | Data Vault, OBT | Balance of query performance, maintainability, and BI tool compatibility |
| Type safety | Pydantic + MyPy strict | dataclasses, attrs | Runtime validation at API boundary + static analysis across all code |
| Surrogate keys | `ABS(XXHASH64(...))` | Identity columns, UUIDs | Deterministic across re-runs — no state dependency, fully idempotent |
| DQ framework | Custom DQChecker | Great Expectations, Soda | No external dependency, tight integration with pipeline blocking logic |

See [`docs/adr/`](../adr/) for full Architecture Decision Records.
