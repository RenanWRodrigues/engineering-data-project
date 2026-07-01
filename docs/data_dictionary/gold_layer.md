# Data Dictionary — Gold Layer

**Layer:** Gold  
**Technology:** Delta Lake on Databricks (Unity Catalog)  
**Access pattern:** Power BI DirectQuery — read-only  
**Owner:** Data Engineering  
**Updated:** 2026-06-28

---

## Table Index

| Table | Type | Grain | Source |
|---|---|---|---|
| [`fact_orders`](#fact_orders) | Fact — Transactional | One row per order | `silver.orders` + `dim_customer` |
| [`fact_order_items`](#fact_order_items) | Fact — Transactional | One row per order line item | `silver.orders` + `dim_product` |
| [`dim_customer`](#dim_customer) | Dimension — SCD Type 2 | One row per customer per version | `silver.customers` |
| [`dim_product`](#dim_product) | Dimension — SCD Type 2 | One row per product per version | `silver.products` + `dim_category` |
| [`dim_category`](#dim_category) | Dimension — SCD Type 1 | One row per category (current only) | `silver.products` |
| [`dim_date`](#dim_date) | Dimension — Static | One row per calendar day | Generated (no Silver source) |
| [`agg_revenue_daily`](#agg_revenue_daily) | Aggregation | One row per calendar day | `fact_orders` |

---

## fact_orders

**Description:** Records one completed order (DummyJSON cart = purchase session). Header-level metrics only — line items live in `fact_order_items` to avoid fan-out errors.

**Grain:** One row per order (`order_id`).

**Partitioned by:** `year`, `month`

**ZORDER by:** `customer_sk`, `order_date_sk`

| Column | Type | Nullable | Description |
|---|---|---|---|
| `order_sk` | BIGINT | NOT NULL | Surrogate key — `ABS(XXHASH64(order_id))`. Deterministic across re-runs. Primary key. |
| `order_id` | BIGINT | NOT NULL | Natural key — DummyJSON cart ID. Unique per row. |
| `customer_sk` | BIGINT | NOT NULL | FK → `dim_customer.customer_sk`. `-1` = unknown customer. |
| `order_date_sk` | INTEGER | NOT NULL | FK → `dim_date.date_sk` (YYYYMMDD format). |
| `order_date` | DATE | NOT NULL | Calendar date of the order. |
| `subtotal` | DECIMAL(18,2) | NOT NULL | Pre-discount order total (sum of item prices × quantities). |
| `discount_amount` | DECIMAL(18,2) | NOT NULL | Total discount applied across all items. Always ≥ 0. |
| `total_amount` | DECIMAL(18,2) | NOT NULL | Post-discount order total (`subtotal - discount_amount`). |
| `total_products` | INTEGER | NOT NULL | Count of distinct product lines in the order. |
| `total_quantity` | INTEGER | NOT NULL | Sum of quantities across all line items. |
| `year` | INTEGER | NOT NULL | Partition column — extracted from `order_date`. |
| `month` | INTEGER | NOT NULL | Partition column — extracted from `order_date`. |
| `_batch_id` | STRING | NOT NULL | Pipeline run identifier for traceability. |
| `_gold_created_at` | TIMESTAMP | NOT NULL | Timestamp when this record was written to Gold. |

**Known limitations:**
- `order_date` is proxied from the Bronze ingestion date — the FakeStore API does not expose an actual order timestamp.

---

## fact_order_items

**Description:** Records one line item within an order. Enables product-level analysis without fan-out risk when joining to `fact_orders`.

**Grain:** One row per (order, product) combination.

**Partitioned by:** `year`, `month`

**ZORDER by:** `product_sk`, `order_sk`

| Column | Type | Nullable | Description |
|---|---|---|---|
| `item_sk` | BIGINT | NOT NULL | Surrogate key — `ABS(XXHASH64(order_id, product_id))`. Primary key. |
| `order_sk` | BIGINT | NOT NULL | FK → `fact_orders.order_sk`. |
| `product_sk` | BIGINT | NOT NULL | FK → `dim_product.product_sk`. `-1` = unknown product. |
| `order_date_sk` | INTEGER | NOT NULL | FK → `dim_date.date_sk`. Denormalized for direct date filtering on items. |
| `quantity` | INTEGER | NOT NULL | Number of units of this product in the order. Always ≥ 1. |
| `unit_price` | DECIMAL(18,2) | NOT NULL | Price per unit at the time of the order. |
| `discount_percentage` | DECIMAL(5,2) | NOT NULL | Discount rate applied to this line item (0.00–100.00). |
| `total_price` | DECIMAL(18,2) | NOT NULL | `quantity × unit_price × (1 - discount_percentage / 100)`. |
| `year` | INTEGER | NOT NULL | Partition column — from `order_date_sk`. |
| `month` | INTEGER | NOT NULL | Partition column — from `order_date_sk`. |
| `_batch_id` | STRING | NOT NULL | Pipeline run identifier. |
| `_gold_created_at` | TIMESTAMP | NOT NULL | Timestamp when this record was written to Gold. |

---

## dim_customer

**Description:** Customer dimension with SCD Type 2 — each row represents one version of a customer's attributes. When a customer's address or name changes, the existing row is expired and a new row is inserted.

**Grain:** One row per customer version.

**Partitioned by:** None (small dimension — full scan is fast).

| Column | Type | Nullable | Description |
|---|---|---|---|
| `customer_sk` | BIGINT | NOT NULL | Surrogate key — `ABS(XXHASH64(customer_id))`. Stable across re-runs. Primary key. |
| `customer_id` | BIGINT | NOT NULL | Natural key — DummyJSON user ID. |
| `username` | STRING | NULL | Login username. |
| `full_name` | STRING | NULL | `first_name || ' ' || last_name`. |
| `first_name` | STRING | NULL | First name as received from API. |
| `last_name` | STRING | NULL | Last name as received from API. |
| `email` | STRING | NULL | Email address (lowercased). |
| `phone` | STRING | NULL | Phone number (standardized format). |
| `age` | INTEGER | NULL | Age at time of record capture. |
| `gender` | STRING | NULL | Gender as provided by API (`male`, `female`, other). |
| `city` | STRING | NULL | City from user's address. |
| `state` | STRING | NULL | State/province from user's address. |
| `country` | STRING | NULL | Country from user's address. |
| `company_name` | STRING | NULL | Employer name. |
| `department` | STRING | NULL | Department within company. |
| `_is_current` | BOOLEAN | NOT NULL | `true` = this is the active version of the customer. |
| `_valid_from` | TIMESTAMP | NOT NULL | Timestamp when this version became active. |
| `_valid_to` | TIMESTAMP | NOT NULL | Timestamp when this version was superseded. `9999-12-31` for current records. |
| `_batch_id` | STRING | NOT NULL | Pipeline run that created this record. |
| `_gold_created_at` | TIMESTAMP | NOT NULL | Timestamp of the Gold write. |

**SCD2 change detection columns:** `email`, `city`, `state`, `country`, `company_name`

**Unknown member:** `customer_sk = -1` is pre-populated with a sentinel record for unresolved FK joins.

---

## dim_product

**Description:** Product dimension with SCD Type 2 — captures historical prices and category assignments. When a product's price or category changes, the existing row is expired.

**Grain:** One row per product version.

**Partitioned by:** None.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `product_sk` | BIGINT | NOT NULL | Surrogate key — `ABS(XXHASH64(product_id))`. Primary key. |
| `product_id` | BIGINT | NOT NULL | Natural key — FakeStore product ID. |
| `category_sk` | BIGINT | NOT NULL | FK → `dim_category.category_sk`. |
| `title` | STRING | NULL | Product name as received from API. |
| `description` | STRING | NULL | Full product description. |
| `price` | DECIMAL(18,2) | NULL | Unit price at the time this version was active. |
| `image_url` | STRING | NULL | URL to the product image. |
| `rating_rate` | DOUBLE | NULL | Average customer rating (0.0–5.0). |
| `rating_count` | INTEGER | NULL | Number of customer ratings. |
| `_is_current` | BOOLEAN | NOT NULL | `true` = this is the active version. |
| `_valid_from` | TIMESTAMP | NOT NULL | Timestamp this version became active. |
| `_valid_to` | TIMESTAMP | NOT NULL | `9999-12-31` for current records. |
| `_batch_id` | STRING | NOT NULL | Pipeline run that created this record. |
| `_gold_created_at` | TIMESTAMP | NOT NULL | Timestamp of the Gold write. |

**SCD2 change detection columns:** `price`, `category`

**Unknown member:** `product_sk = -1` reserved for unresolved FK joins.

---

## dim_category

**Description:** Product category dimension. SCD Type 1 — overwrites on change, no history retained. Categories are stable enough that history is not required.

**Grain:** One row per category (current state only).

**Partitioned by:** None (very small — 5–10 rows).

| Column | Type | Nullable | Description |
|---|---|---|---|
| `category_sk` | BIGINT | NOT NULL | Surrogate key — `ABS(XXHASH64(category_slug))`. Primary key. |
| `category_id` | STRING | NOT NULL | Natural key — normalized lowercase slug (e.g., `"electronics"`). |
| `category_name` | STRING | NOT NULL | Title-cased display name (e.g., `"Electronics"`). |
| `category_slug` | STRING | NOT NULL | Raw slug used for FK joins from `dim_product`. |
| `_gold_created_at` | TIMESTAMP | NOT NULL | Timestamp of the Gold write. |

---

## dim_date

**Description:** Calendar dimension covering years 2020–2030. Generated by the pipeline — no external source. Enables time-intelligence queries in Power BI without date table configuration.

**Grain:** One row per calendar day.

**Partitioned by:** `year`

| Column | Type | Nullable | Description |
|---|---|---|---|
| `date_sk` | INTEGER | NOT NULL | Surrogate key in `YYYYMMDD` format (e.g., `20260628`). Human-readable. Primary key. |
| `date` | DATE | NOT NULL | Calendar date. |
| `year` | INTEGER | NOT NULL | 4-digit year. Partition column. |
| `quarter` | INTEGER | NOT NULL | Quarter number (1–4). |
| `month` | INTEGER | NOT NULL | Month number (1–12). |
| `month_name` | STRING | NOT NULL | Full month name (`January`–`December`). |
| `month_name_short` | STRING | NOT NULL | 3-letter abbreviation (`Jan`–`Dec`). |
| `week_of_year` | INTEGER | NOT NULL | ISO week number (1–53). |
| `day_of_month` | INTEGER | NOT NULL | Day of month (1–31). |
| `day_of_week` | INTEGER | NOT NULL | Day number within week (1=Sunday, 7=Saturday — Spark default). |
| `day_of_week_name` | STRING | NOT NULL | Full day name (`Monday`–`Sunday`). |
| `is_weekend` | BOOLEAN | NOT NULL | `true` if `day_of_week` ∈ {1, 7} (Spark: 1=Sunday, 7=Saturday). |
| `is_leap_year` | BOOLEAN | NOT NULL | `true` if the year has 366 days. |

**Why YYYYMMDD as `date_sk`:**
- Deterministic and human-readable — no lookup required to understand the key
- Eliminates the need for a date lookup join in most DAX time-intelligence patterns
- Integers sort correctly as dates without casting

---

## agg_revenue_daily

**Description:** Pre-aggregated daily revenue metrics derived from `fact_orders`. Exists to avoid full `fact_orders` scans on Power BI dashboards that only need daily totals.

**Grain:** One row per calendar day.

**Partitioned by:** `year`, `month`

**Update strategy:** `overwrite_partition` — idempotent re-computation per (year, month) partition.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `date_sk` | INTEGER | NOT NULL | FK → `dim_date.date_sk`. Part of composite PK. |
| `full_date` | DATE | NOT NULL | Denormalized for convenience in Power BI. |
| `year` | INTEGER | NOT NULL | Partition column. |
| `month` | INTEGER | NOT NULL | Partition column. |
| `order_count` | INTEGER | NOT NULL | Number of orders placed on this date. |
| `total_revenue` | DECIMAL(18,2) | NOT NULL | Sum of `fact_orders.total_amount`. |
| `total_discount` | DECIMAL(18,2) | NOT NULL | Sum of `fact_orders.discount_amount`. |
| `avg_order_value` | DECIMAL(18,2) | NOT NULL | `total_revenue / order_count`. `0.00` when `order_count = 0`. |
| `total_quantity` | INTEGER | NOT NULL | Sum of `fact_orders.total_quantity`. |
| `_batch_id` | STRING | NOT NULL | Pipeline run that computed this partition. |
| `_gold_created_at` | TIMESTAMP | NOT NULL | Timestamp of the Gold write. |

---

## Column Conventions

| Prefix / Suffix | Meaning |
|---|---|
| `_sk` | Surrogate key — synthetic integer, pipeline-generated |
| `_id` | Natural key — identifier from the source system |
| `_is_*` | Boolean flag |
| `_valid_from`, `_valid_to` | SCD2 validity window |
| `_is_current` | SCD2 current-version flag |
| `_batch_id` | Pipeline run UUID for traceability |
| `_gold_created_at` | Write timestamp for the Gold layer |
| `date_sk` | Integer in YYYYMMDD format — FK to `dim_date` |
| `year`, `month` | Partition columns — always integers |
