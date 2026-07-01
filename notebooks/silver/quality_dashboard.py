# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — Data Quality Dashboard
# MAGIC
# MAGIC Monitors DQ health across all Silver domains using the `silver.dq_audit_log` table.
# MAGIC Also profiles current Silver table completeness and validity rates.
# MAGIC
# MAGIC **Sources:**
# MAGIC - `silver.dq_audit_log` — DQ audit entries written by SilverJob
# MAGIC - `silver.orders`, `silver.products`, `silver.customers`, `silver.payments`

# COMMAND ----------

# MAGIC %md ## Setup

# COMMAND ----------

from pyspark.sql import functions as F

SILVER_PATH = spark.conf.get("silver.layer.path", "/mnt/silver")
AUDIT_LOG_PATH = f"{SILVER_PATH}/dq_audit_log"

orders    = spark.read.format("delta").load(f"{SILVER_PATH}/orders")
products  = spark.read.format("delta").load(f"{SILVER_PATH}/products")
customers = spark.read.format("delta").load(f"{SILVER_PATH}/customers")
payments  = spark.read.format("delta").load(f"{SILVER_PATH}/payments")

# COMMAND ----------

# MAGIC %md ## 1. DQ Audit Log — Run History

# COMMAND ----------

try:
    audit_log = spark.read.format("delta").load(AUDIT_LOG_PATH)
    print(f"Audit log loaded: {audit_log.count():,} run entries")
    audit_log_available = True
except Exception:
    print("Audit log not yet available — run at least one Silver pipeline first.")
    audit_log_available = False

# COMMAND ----------

if audit_log_available:
    print("=== Last 20 Pipeline Runs ===")
    (
        audit_log
        .select(
            "domain",
            "batch_id",
            "run_at",
            "success",
            "records_written",
            "duration_seconds",
            "critical_failures",
            "warning_failures",
        )
        .orderBy(F.col("run_at").desc())
        .limit(20)
    ).show(truncate=False)

# COMMAND ----------

if audit_log_available:
    print("=== DQ Success Rate by Domain ===")
    (
        audit_log
        .groupBy("domain")
        .agg(
            F.count("*").alias("total_runs"),
            F.sum(F.when(F.col("success"), 1).otherwise(0)).alias("successful_runs"),
            F.avg(F.col("duration_seconds")).alias("avg_duration_sec"),
            F.sum("critical_failures").alias("total_critical_failures"),
        )
        .withColumn(
            "success_rate_pct",
            F.round(F.col("successful_runs") / F.col("total_runs") * 100, 1),
        )
        .orderBy("domain")
    ).show()

# COMMAND ----------

if audit_log_available:
    print("=== Recent Failures (if any) ===")
    (
        audit_log
        .filter(~F.col("success"))
        .select("domain", "batch_id", "run_at", "critical_failures", "error")
        .orderBy(F.col("run_at").desc())
        .limit(10)
    ).show(truncate=False)

# COMMAND ----------

# MAGIC %md ## 2. Silver Table — Validity Rates

# COMMAND ----------

print("=== Silver Validity Rates ===")
for domain, df in [("orders", orders), ("products", products), ("customers", customers), ("payments", payments)]:
    total = df.count()
    valid = df.filter(F.col("_is_valid").isTrue()).count()
    invalid = total - valid
    validity_pct = round(valid / max(total, 1) * 100, 2)
    print(f"  {domain}: {total:,} total | {valid:,} valid ({validity_pct}%) | {invalid:,} invalid")

# COMMAND ----------

# MAGIC %md ## 3. Silver Table — Completeness Check

# COMMAND ----------

print("=== Key Column Null Rates ===")
for domain, df, key_col in [
    ("orders", orders, "order_id"),
    ("products", products, "product_id"),
    ("customers", customers, "customer_id"),
    ("payments", payments, "payment_id"),
]:
    total = df.count()
    null_keys = df.filter(F.col(key_col).isNull()).count()
    null_rate = round(null_keys / max(total, 1) * 100, 4)
    print(f"  {domain}.{key_col}: {null_keys:,} nulls / {total:,} total = {null_rate}% null rate")

# COMMAND ----------

# MAGIC %md ## 4. DQ Flags Distribution

# COMMAND ----------

for domain, df in [("orders", orders), ("products", products), ("customers", customers), ("payments", payments)]:
    print(f"\n--- {domain} DQ Flags ---")
    (
        df
        .filter(F.col("_is_valid").isFalse())
        .withColumn("flag", F.explode(F.col("_dq_flags")))
        .groupBy("flag")
        .count()
        .orderBy(F.col("count").desc())
    ).show(truncate=False)

# COMMAND ----------

# MAGIC %md ## 5. Ingestion Freshness

# COMMAND ----------

print("=== Data Freshness — Latest _silver_date per Domain ===")
for domain, df in [("orders", orders), ("products", products), ("customers", customers), ("payments", payments)]:
    latest = df.agg(F.max("_silver_date").alias("latest_date")).first()
    latest_date = latest["latest_date"] if latest else "N/A"
    print(f"  {domain}: {latest_date}")
