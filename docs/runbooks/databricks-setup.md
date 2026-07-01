# Runbook — Databricks Setup

**Audience:** Data Engineers setting up the production environment for the first time.  
**Time to complete:** ~45 minutes.  
**Last updated:** 2026-06-28

---

## Prerequisites

- [ ] Databricks account (Free Edition or higher)
- [ ] GitHub account with access to this repository
- [ ] Databricks CLI installed: `pip install databricks-cli`
- [ ] Python 3.12+ installed locally

---

## Step 1 — Create a Databricks Workspace

1. Go to [databricks.com](https://databricks.com) and sign in
2. Create a new workspace (Free Edition supports Unity Catalog)
3. Choose your cloud provider (AWS, Azure, or GCP)
4. Note the **Workspace URL** — format: `https://<workspace-id>.cloud.databricks.com`

---

## Step 2 — Configure the Databricks CLI

```bash
# Authenticate the CLI against your workspace
databricks configure --token

# Prompted fields:
# Databricks Host: https://<workspace-id>.cloud.databricks.com
# Token: <personal access token>
```

**Generate a Personal Access Token:**

1. In Databricks UI → Click your profile (top right) → Settings
2. Developer → Access tokens → Generate new token
3. Set an expiry (90 days recommended for development)
4. Copy and store the token securely — it is shown only once

**Verify the CLI works:**

```bash
databricks clusters list
```

---

## Step 3 — Configure Git Integration

This project uses **Databricks Git Integration** to pull code directly from GitHub. No manual uploads.

1. In Databricks UI → Settings → Git Integration
2. Provider: **GitHub**
3. Click **Add a personal access token**
4. In GitHub → Settings → Developer Settings → Personal Access Tokens → Fine-grained tokens
5. Grant: `Read access to code and metadata` for this repository
6. Paste the token in Databricks

**To create a Databricks Repo:**

1. In Databricks UI → Workspace → Repos → Add Repo
2. URL: `https://github.com/renan-rodrigues/engineering-data-project.git`
3. Branch: `main`

---

## Step 4 — Configure Databricks Secrets

All sensitive values must be stored in Databricks Secrets — never in `.env` files or code committed to Git.

**Create a Secret Scope:**

```bash
databricks secrets create-scope --scope engineering-data
```

**Add secrets:**

```bash
# API configuration (if using private APIs in the future)
databricks secrets put --scope engineering-data --key http-timeout
databricks secrets put --scope engineering-data --key http-max-retries

# Storage paths (for production Unity Catalog)
databricks secrets put --scope engineering-data --key raw-layer-path
databricks secrets put --scope engineering-data --key bronze-layer-path
databricks secrets put --scope engineering-data --key silver-layer-path
databricks secrets put --scope engineering-data --key gold-layer-path
```

**Access secrets in notebooks and jobs:**

```python
import os

raw_path = dbutils.secrets.get(scope="engineering-data", key="raw-layer-path")
```

**List configured secrets (keys only — values are redacted):**

```bash
databricks secrets list --scope engineering-data
```

---

## Step 5 — Set Up Unity Catalog

Unity Catalog provides fine-grained access control and data lineage for all Delta tables.

**Create a catalog and schemas:**

```sql
-- Run in Databricks SQL Editor
CREATE CATALOG IF NOT EXISTS engineering_data
    COMMENT 'Engineering Data Project — e-commerce analytics platform';

CREATE SCHEMA IF NOT EXISTS engineering_data.bronze
    COMMENT 'Bronze Layer — schema-enforced raw data';

CREATE SCHEMA IF NOT EXISTS engineering_data.silver
    COMMENT 'Silver Layer — cleaned and DQ-validated data';

CREATE SCHEMA IF NOT EXISTS engineering_data.gold
    COMMENT 'Gold Layer — Star Schema for Power BI consumption';
```

**Update your `.env` (or Secret Scope) to use Unity Catalog paths:**

```bash
RAW_LAYER_PATH=/Volumes/engineering_data/raw/files
BRONZE_LAYER_PATH=engineering_data.bronze
SILVER_LAYER_PATH=engineering_data.silver
GOLD_LAYER_PATH=engineering_data.gold
```

---

## Step 6 — Configure Clusters

The project uses **Job Clusters** for production (created and destroyed per run) and **Interactive Clusters** for development.

### Development / Interactive Cluster

Create via Databricks UI → Compute → Create Compute:

| Setting | Value |
|---|---|
| Runtime | Databricks Runtime 14.3 LTS |
| Node type | Single node (development) |
| Termination | Auto-terminate after 60 minutes |
| Libraries | Install from `pyproject.toml` |

**Install project libraries on the cluster:**

```bash
# In cluster → Libraries → Install New → PyPI
engineering-data-project[spark]   # or the wheel from dist/
```

### Production / Job Cluster

Job clusters are defined in `infra/databricks/clusters/` as JSON and referenced by Workflows. They are created automatically when a job starts and terminated when it finishes.

```json
{
  "new_cluster": {
    "spark_version": "14.3.x-scala2.12",
    "node_type_id": "Standard_DS3_v2",
    "num_workers": 2,
    "spark_conf": {
      "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
      "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    }
  }
}
```

---

## Step 7 — Deploy Workflows

Pipeline workflows are defined as Infrastructure-as-Code in `infra/databricks/workflows/`.

**Deploy all workflows:**

```bash
databricks bundle deploy
```

This creates or updates the following jobs in your workspace:

| Workflow | Schedule | Description |
|---|---|---|
| `ingestion-pipeline` | Daily at 02:00 UTC | Extract → Raw Layer |
| `bronze-pipeline` | Daily at 02:30 UTC | Raw → Bronze Layer |
| `silver-pipeline` | Daily at 03:00 UTC | Bronze → Silver Layer (DQ gates) |
| `gold-pipeline` | Daily at 03:30 UTC | Silver → Gold Layer (Star Schema) |

**Trigger a manual run:**

```bash
# Run the full pipeline manually
databricks jobs run-now --job-id <ingestion-job-id>

# Check run status
databricks runs get --run-id <run-id>
```

---

## Step 8 — Verify the Setup

Run the ingestion job manually and verify data flows through all layers:

```bash
# 1. Trigger ingestion
databricks jobs run-now --job-id <ingestion-job-id>

# 2. Wait for completion and check status
databricks runs get --run-id <run-id>

# 3. Verify Raw files landed
databricks fs ls dbfs:/Volumes/engineering_data/raw/files/

# 4. Check Bronze tables exist
databricks sql statement --statement "SHOW TABLES IN engineering_data.bronze"

# 5. Check Gold tables are populated
databricks sql statement --statement "SELECT COUNT(*) FROM engineering_data.gold.fact_orders"
```

Expected output for `fact_orders`: 15–25 rows (FakeStore has 20 carts).

---

## Troubleshooting

### Cluster fails to start

- Verify the Databricks Runtime version is 14.3 LTS (not ML or GPU variants)
- Check that Delta Lake libraries are installed: `delta-spark>=3.2.0,<3.3`
- Review cluster logs under Compute → {cluster} → Driver logs

### Silver job exits with `DQCriticalFailure`

- Check the Silver job output for the failing DQ rules
- Query the Bronze table to inspect the violating records:

```sql
SELECT * FROM engineering_data.bronze.customers
WHERE email IS NULL
LIMIT 10;
```

- If data is genuinely bad, adjust `DQ_CRITICAL_FAIL_THRESHOLD` or fix the upstream API issue
- If data is fine, the DQ rule may need recalibration — open a PR

### Gold job fails with FK resolution errors

- Verify Silver tables have `_is_valid = true` records:

```sql
SELECT domain, COUNT(*) AS valid_count
FROM (
    SELECT 'customers' AS domain, _is_valid FROM engineering_data.silver.customers
    UNION ALL
    SELECT 'products', _is_valid FROM engineering_data.silver.products
)
WHERE _is_valid = true
GROUP BY domain;
```

### Rolling back a bad pipeline run

Use Delta Lake Time Travel to restore a table to a previous version:

```sql
-- View available versions
DESCRIBE HISTORY engineering_data.gold.fact_orders;

-- Restore to version before the bad run
RESTORE TABLE engineering_data.gold.fact_orders TO VERSION AS OF <version_number>;
```

See also: [`runbooks/pipeline-rerun.md`](pipeline-rerun.md)

---

## Access Control

| Role | Access |
|---|---|
| Data Engineer | Full access to all schemas and job configurations |
| Data Analyst | Read-only on `gold.*` schema |
| Power BI Service | Read-only on `gold.*` schema via SQL Warehouse |

Grant access in Databricks UI → Data → engineering_data → gold → Permissions.
