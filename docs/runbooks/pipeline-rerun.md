# Runbook — Pipeline Re-run and Rollback

**Audience:** Data Engineers responding to pipeline failures or data quality incidents.  
**Last updated:** 2026-06-28

---

## When to Use This Runbook

- A pipeline job failed mid-run and data is in an inconsistent state
- A DQ gate blocked a Silver or Gold write unexpectedly
- Bad data was promoted through a layer and needs to be reverted
- You need to re-process historical data for a specific date range
- A schema change requires re-running a layer from scratch

---

## Idempotency Guarantee

**All pipeline jobs are fully idempotent.** Re-running any job for the same input data produces identical output with no side effects.

| Layer | Idempotency mechanism |
|---|---|
| Raw | Files are partitioned by `ingestion_date` — re-runs write a new batch file; old files remain |
| Bronze | MERGE on natural key — re-processing the same NDJSON produces the same Bronze records |
| Silver | MERGE on natural key + deduplication window — same input → same output |
| Gold | `ABS(XXHASH64(...))` surrogate keys — identical SKs for identical natural keys; MERGE upserts |

This means: **when in doubt, re-run.** It is safe.

---

## Re-running a Single Layer

### Raw Layer — Re-ingest from APIs

```bash
# Trigger a fresh extraction from all APIs
python -m ingestion.pipeline

# Or via Databricks CLI (production)
databricks jobs run-now --job-id <ingestion-job-id>
```

The new batch will land alongside existing files under the same `ingestion_date=YYYY-MM-DD/` partition. Both files contribute to Bronze on the next Bronze run.

### Bronze Layer — Re-process from Raw

```bash
# Re-run Bronze for all domains
python -m bronze.job

# Re-run for a specific domain only
python -c "
from bronze.job import BronzeJob
from bronze.products.transformer import BronzeProductsTransformer
# ... (inject dependencies)
job.run(BronzeProductsTransformer(), batch_id='rerun-manual-001')
"
```

Bronze reads all NDJSON files under `data/raw/` (or the configured `RAW_LAYER_PATH`). MERGE ensures existing records are updated and new ones are inserted — no duplicates.

### Silver Layer — Re-process from Bronze

```bash
python -m silver.job
```

Silver reads all Bronze records and re-applies cleaning + deduplication + DQ. If DQ is blocking, see [Handling DQ Failures](#handling-dq-failures) below.

### Gold Layer — Rebuild from Silver

```bash
python -m gold.job
```

Gold reads Silver (`_is_valid = true` records only) and rebuilds all dimensions, facts, and aggregations. SCD2 dimensions are re-evaluated — unchanged records are left as-is; changed records get new versions.

---

## Re-running the Full Pipeline

```bash
# Full pipeline re-run — safe to execute at any time
python -m ingestion.pipeline && \
python -m bronze.job && \
python -m silver.job && \
python -m gold.job
```

---

## Rolling Back a Layer with Delta Time Travel

When bad data was written and you need to revert to a known-good state:

**1. Identify the last good version**

```sql
-- View version history for a table
DESCRIBE HISTORY engineering_data.gold.fact_orders;

-- Or for a local Delta table
DESCRIBE HISTORY delta.`data/gold/fact_orders`;
```

Output includes `version`, `timestamp`, `operation`, and `operationParameters`.

**2. Inspect data at a previous version**

```sql
-- Read the table as it was at version 3
SELECT COUNT(*), MAX(_gold_created_at)
FROM engineering_data.gold.fact_orders VERSION AS OF 3;

-- Or by timestamp
SELECT COUNT(*)
FROM engineering_data.gold.fact_orders
TIMESTAMP AS OF '2026-06-27 10:00:00';
```

**3. Restore to a previous version**

```sql
-- Restore the table to version 3
RESTORE TABLE engineering_data.gold.fact_orders TO VERSION AS OF 3;

-- Confirm the restore
SELECT COUNT(*) FROM engineering_data.gold.fact_orders;
DESCRIBE HISTORY engineering_data.gold.fact_orders LIMIT 3;
```

**4. After restoring, re-run the Gold job** to replay from the current Silver state:

```bash
python -m gold.job
```

---

## Handling DQ Failures

When Silver blocks promotion due to a CRITICAL DQ rule:

**Diagnose the failure:**

```bash
# Run Silver with verbose logging to see which rule failed
LOG_LEVEL=DEBUG python -m silver.job 2>&1 | grep -E "CRITICAL|DQCriticalFailure|rule_name"
```

**Option A — Fix the source data in Bronze**

If Bronze contains incorrect data that triggered the DQ failure:

```sql
-- Inspect the failing records in Bronze
SELECT *
FROM engineering_data.bronze.customers
WHERE email IS NULL  -- example: null email triggered a CRITICAL rule
LIMIT 20;
```

Fix the upstream issue (API response or Bronze transformer), re-run Bronze, then re-run Silver.

**Option B — Adjust the DQ threshold temporarily**

If the data quality issue is expected and temporary (e.g., API returned degraded data for one day):

```bash
# Temporarily lower the CRITICAL blocking threshold (environment override)
DQ_CRITICAL_FAIL_THRESHOLD=0.8 python -m silver.job
```

Document the reason in a GitHub issue and restore the threshold before the next commit.

**Option C — Skip the failing domain**

If one domain is failing but others are healthy, run Silver for specific domains:

```bash
python -c "
from silver.job import SilverJob
from silver.products.transformer import SilverProductsTransformer
# Run Silver for products only, skipping the failing customers domain
job.run(SilverProductsTransformer())
"
```

---

## Re-processing a Specific Date Range

To re-process data for a historical date range (e.g., backfill after a fix):

**1. Identify the date range to re-process**

```sql
-- Find ingestion dates in the Raw layer
SELECT DISTINCT ingestion_date
FROM delta.`data/raw/fakestoreapi/products/`
ORDER BY ingestion_date;
```

**2. Re-trigger ingestion for missing dates** (if the raw files were lost)

```bash
# Ingestion always captures current data — for historical dates, use Time Travel or archived files
```

**3. Re-run Bronze for the affected date partition**

Bronze re-reads all raw files under `RAW_LAYER_PATH`. If raw files for the target dates exist, they will be picked up on the next Bronze run.

**4. Re-run Silver and Gold** as described in [Re-running the Full Pipeline](#re-running-the-full-pipeline).

---

## Post-Re-run Verification

After any re-run or rollback, verify data integrity:

```sql
-- 1. Check record counts are within expected range
SELECT COUNT(*) AS order_count FROM engineering_data.gold.fact_orders;
-- Expected: 15–25 for FakeStore API

-- 2. Verify no orphaned fact records (FK = -1 should be minimal)
SELECT
    COUNT(*) AS total_orders,
    SUM(CASE WHEN customer_sk = -1 THEN 1 ELSE 0 END) AS unknown_customer
FROM engineering_data.gold.fact_orders;

-- 3. Verify SCD2 dimensions have exactly one current record per entity
SELECT customer_id, COUNT(*) AS current_count
FROM engineering_data.gold.dim_customer
WHERE _is_current = true
GROUP BY customer_id
HAVING COUNT(*) > 1;
-- Expected: 0 rows (no duplicates)

-- 4. Verify agg totals match fact table
SELECT
    (SELECT SUM(total_amount) FROM engineering_data.gold.fact_orders) AS fact_total,
    (SELECT SUM(total_revenue) FROM engineering_data.gold.agg_revenue_daily) AS agg_total;
-- Expected: fact_total = agg_total
```

---

## Escalation

If the pipeline is consistently failing and the above steps do not resolve it:

1. Check GitHub Actions CI logs for recent changes that may have introduced a regression
2. Open an issue on GitHub with: the error message, the affected layer, and the `_batch_id` of the failing run
3. Roll back to the last known-good version using Delta Time Travel while investigating
