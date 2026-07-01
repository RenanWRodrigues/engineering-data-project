# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Data Profiling
# MAGIC
# MAGIC Exploratory profiling of Bronze tables immediately after ingestion.
# MAGIC Use this notebook to validate raw data quality before Silver promotion.
# MAGIC
# MAGIC **Tables:**
# MAGIC - `bronze.orders` — DummyJSON carts
# MAGIC - `bronze.products` — FakeStore products
# MAGIC - `bronze.customers` — DummyJSON users
# MAGIC - `bronze.payments` — Derived from DummyJSON carts

# COMMAND ----------

# MAGIC %md ## Setup

# COMMAND ----------

from pyspark.sql import functions as F

BRONZE_PATH = spark.conf.get("bronze.layer.path", "/mnt/bronze")

orders    = spark.read.format("delta").load(f"{BRONZE_PATH}/orders")
products  = spark.read.format("delta").load(f"{BRONZE_PATH}/products")
customers = spark.read.format("delta").load(f"{BRONZE_PATH}/customers")
payments  = spark.read.format("delta").load(f"{BRONZE_PATH}/payments")

# COMMAND ----------

# MAGIC %md ## 1. Record Counts & Latest Batch

# COMMAND ----------

print("=== Bronze Layer Record Counts ===")
for domain, df in [("orders", orders), ("products", products), ("customers", customers), ("payments", payments)]:
    count = df.count()
    partitions = df.select("_ingestion_date").distinct().count()
    print(f"  {domain}: {count:,} records across {partitions} ingestion dates")

# COMMAND ----------

# MAGIC %md ## 2. Orders — Schema & Completeness

# COMMAND ----------

print("=== Latest Batch ===")
latest_orders = orders.groupBy("_batch_id").agg(
    F.count("order_id").alias("records"),
    F.max("_bronze_ingested_at").alias("last_ingested"),
).orderBy(F.col("last_ingested").desc()).limit(5)
latest_orders.show(truncate=False)

# COMMAND ----------

orders.select(
    F.count("order_id").alias("total"),
    F.count(F.when(F.col("order_id").isNull(), 1)).alias("null_order_id"),
    F.count(F.when(F.col("customer_id").isNull(), 1)).alias("null_customer_id"),
    F.count(F.when(F.col("total").isNull(), 1)).alias("null_total"),
    F.min("total").alias("min_total"),
    F.max("total").alias("max_total"),
    F.avg("total").alias("avg_total"),
).show()

# COMMAND ----------

# MAGIC %md ## 3. Products — Category Distribution

# COMMAND ----------

products.groupBy("category").count().orderBy(F.col("count").desc()).show(truncate=False)

# COMMAND ----------

products.select(
    F.count("product_id").alias("total"),
    F.count(F.when(F.col("title").isNull(), 1)).alias("null_title"),
    F.count(F.when(F.col("price").isNull(), 1)).alias("null_price"),
    F.count(F.when(F.col("price") <= 0, 1)).alias("zero_or_negative_price"),
    F.min("price").alias("min_price"),
    F.max("price").alias("max_price"),
    F.avg("price").alias("avg_price"),
).show()

# COMMAND ----------

# MAGIC %md ## 4. Customers — Address Completeness

# COMMAND ----------

customers.select(
    F.count("customer_id").alias("total"),
    F.count(F.when(F.col("email").isNull(), 1)).alias("null_email"),
    F.count(F.when(F.col("first_name").isNull(), 1)).alias("null_first_name"),
    F.count(F.when(F.col("address_country").isNull(), 1)).alias("null_country"),
    F.countDistinct("address_country").alias("distinct_countries"),
).show()

# COMMAND ----------

customers.groupBy("address_country").count().orderBy(F.col("count").desc()).limit(10).show()

# COMMAND ----------

# MAGIC %md ## 5. Payments — Amount Distribution

# COMMAND ----------

payments.select(
    F.count("payment_id").alias("total"),
    F.count(F.when(F.col("amount_charged").isNull(), 1)).alias("null_amount"),
    F.count(F.when(F.col("amount_charged") <= 0, 1)).alias("zero_or_negative_amount"),
    F.countDistinct("payment_status").alias("distinct_statuses"),
    F.min("amount_charged").alias("min_amount"),
    F.max("amount_charged").alias("max_amount"),
    F.avg("amount_charged").alias("avg_amount"),
).show()

# COMMAND ----------

# MAGIC %md ## 6. Row Hash Change Rate (Re-ingestion Impact)

# COMMAND ----------

print("=== Hash Change Rate by Domain (last 7 days) ===")
for domain, df in [("orders", orders), ("products", products), ("customers", customers), ("payments", payments)]:
    total = df.count()
    distinct_hashes = df.select("_row_hash").distinct().count()
    change_rate = round((total - distinct_hashes) / max(total, 1) * 100, 2)
    print(f"  {domain}: {total:,} total | {distinct_hashes:,} unique hashes | {change_rate}% re-ingested unchanged")
