# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer — Revenue & Customer Analysis
# MAGIC
# MAGIC Exploratory analysis of the Gold Layer star schema.
# MAGIC Connects exclusively to Gold tables — never Silver or Bronze.
# MAGIC
# MAGIC **Tables used:**
# MAGIC - `fact_orders` — order grain (one row per cart)
# MAGIC - `fact_order_items` — line-item grain (one row per product per order)
# MAGIC - `dim_customer` — SCD Type 2 customer dimension
# MAGIC - `dim_product` — SCD Type 2 product dimension
# MAGIC - `dim_category` — SCD Type 1 category dimension
# MAGIC - `agg_revenue_daily` — pre-aggregated daily revenue

# COMMAND ----------

# MAGIC %md ## Setup

# COMMAND ----------

from pyspark.sql import functions as F

GOLD_PATH = spark.conf.get("gold.layer.path", "/mnt/gold")

fact_orders       = spark.read.format("delta").load(f"{GOLD_PATH}/fact_orders")
fact_order_items  = spark.read.format("delta").load(f"{GOLD_PATH}/fact_order_items")
dim_customer      = spark.read.format("delta").load(f"{GOLD_PATH}/dim_customer")
dim_product       = spark.read.format("delta").load(f"{GOLD_PATH}/dim_product")
dim_category      = spark.read.format("delta").load(f"{GOLD_PATH}/dim_category")
agg_revenue_daily = spark.read.format("delta").load(f"{GOLD_PATH}/agg_revenue_daily")

# COMMAND ----------

# MAGIC %md ## 1. Revenue Overview

# COMMAND ----------

# MAGIC %md ### Total Revenue, Orders and Average Order Value

# COMMAND ----------

fact_orders.agg(
    F.count("order_id").alias("total_orders"),
    F.sum("total_amount").cast("decimal(18,2)").alias("total_revenue"),
    F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    F.sum("discount_amount").cast("decimal(18,2)").alias("total_discounts"),
).show()

# COMMAND ----------

# MAGIC %md ### Monthly Revenue Trend

# COMMAND ----------

(
    fact_orders
    .groupBy("year", "month")
    .agg(
        F.sum("total_amount").cast("decimal(18,2)").alias("revenue"),
        F.count("order_id").alias("orders"),
    )
    .orderBy("year", "month")
).show(24)

# COMMAND ----------

# MAGIC %md ## 2. Product & Category Performance

# COMMAND ----------

# MAGIC %md ### Revenue by Category

# COMMAND ----------

current_products = dim_product.filter(F.col("_is_current").isTrue())

(
    fact_order_items
    .join(F.broadcast(current_products.select("product_sk", "product_id", "category")),
          on="product_sk", how="left")
    .groupBy("category")
    .agg(
        F.sum("line_total").cast("decimal(18,2)").alias("category_revenue"),
        F.countDistinct("order_id").alias("orders_with_category"),
        F.sum("quantity").alias("units_sold"),
    )
    .orderBy(F.col("category_revenue").desc())
).show()

# COMMAND ----------

# MAGIC %md ### Top 10 Products by Revenue

# COMMAND ----------

(
    fact_order_items
    .join(F.broadcast(current_products.select("product_sk", "product_id", "title")),
          on="product_sk", how="left")
    .groupBy("product_id", "title")
    .agg(
        F.sum("line_total").cast("decimal(18,2)").alias("product_revenue"),
        F.sum("quantity").alias("units_sold"),
    )
    .orderBy(F.col("product_revenue").desc())
    .limit(10)
).show(truncate=False)

# COMMAND ----------

# MAGIC %md ## 3. Customer Analysis

# COMMAND ----------

# MAGIC %md ### Customer Lifetime Value (Top 20)

# COMMAND ----------

current_customers = dim_customer.filter(F.col("_is_current").isTrue())

(
    fact_orders
    .groupBy("customer_sk")
    .agg(
        F.count("order_id").alias("order_count"),
        F.sum("total_amount").cast("decimal(18,2)").alias("lifetime_value"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    )
    .join(
        F.broadcast(current_customers.select("customer_sk", "full_name", "country")),
        on="customer_sk",
        how="left",
    )
    .orderBy(F.col("lifetime_value").desc())
    .select("full_name", "country", "order_count", "lifetime_value", "avg_order_value")
    .limit(20)
).show(truncate=False)

# COMMAND ----------

# MAGIC %md ### Customer Segmentation by Order Count

# COMMAND ----------

customer_orders = (
    fact_orders
    .groupBy("customer_sk")
    .agg(F.count("order_id").alias("order_count"))
)

(
    customer_orders
    .withColumn(
        "segment",
        F.when(F.col("order_count") == 1, "One-time")
        .when(F.col("order_count") <= 3, "Occasional")
        .otherwise("Frequent"),
    )
    .groupBy("segment")
    .agg(
        F.count("customer_sk").alias("customer_count"),
        F.round(F.avg("order_count"), 1).alias("avg_orders"),
    )
    .orderBy("segment")
).show()

# COMMAND ----------

# MAGIC %md ## 4. Daily Revenue (Pre-Aggregated)

# COMMAND ----------

# MAGIC %md ### Last 30 Days — from agg_revenue_daily

# COMMAND ----------

(
    agg_revenue_daily
    .orderBy(F.col("agg_date").desc())
    .select(
        "agg_date", "total_revenue", "gross_revenue",
        "total_discount", "total_orders", "avg_order_value",
    )
    .limit(30)
).show()

# COMMAND ----------

# MAGIC %md ### Data Quality Summary

# COMMAND ----------

print("=== Gold Layer Record Counts ===")
for table_name, df in [
    ("fact_orders", fact_orders),
    ("fact_order_items", fact_order_items),
    ("dim_customer (current)", current_customers),
    ("dim_product (current)", current_products),
    ("dim_category", dim_category),
    ("agg_revenue_daily", agg_revenue_daily),
]:
    print(f"  {table_name}: {df.count():,} records")

unknown_customers = fact_orders.filter(F.col("customer_sk") == -1).count()
unknown_products  = fact_order_items.filter(F.col("product_sk") == -1).count()
print(f"\n=== Unknown Member (-1) Distribution ===")
print(f"  fact_orders with unknown customer_sk: {unknown_customers:,}")
print(f"  fact_order_items with unknown product_sk: {unknown_products:,}")
