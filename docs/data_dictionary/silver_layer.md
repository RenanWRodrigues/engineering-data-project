# Data Dictionary — Silver Layer

**Layer:** Silver  
**Technology:** Delta Lake (Databricks Unity Catalog)  
**Access pattern:** Read by Gold layer pipeline only — not exposed to BI tools  
**Owner:** Data Engineering  
**Updated:** 2026-06-30

---

## Overview

The Silver layer stores **cleaned, deduplicated, and validated** records from the Bronze layer. Every domain table passes through:

1. **Schema enforcement** — only known columns are selected (extra Bronze columns dropped)
2. **Standardization** — email lowercase, names title-cased, dates parsed to proper types
3. **Deduplication** — one record per natural key; latest by `_bronze_ingested_at` wins
4. **Data Quality** — CRITICAL rules block promotion; WARNING rules flag records but allow through
5. **DQ metadata** — `_is_valid`, `_dq_flags`, `_silver_processed_at` added to every record

---

## Table Index

| Table | Source | Natural Key | Partition |
|---|---|---|---|
| [`silver.orders`](#silverorders) | `bronze.orders` | `order_id` | `_silver_date` |
| [`silver.products`](#silverproducts) | `bronze.products` | `product_id` | `_silver_date` |
| [`silver.customers`](#silvercustomers) | `bronze.customers` | `customer_id` | `_silver_date` |
| [`silver.payments`](#silverpayments) | `bronze.payments` | `payment_id` | `_silver_date` |

---

## silver.orders

**Description:** Cleaned order (cart) records from DummyJSON. Each row is one completed purchase session with header-level metrics. Line items (nested `order_items` array) are preserved for Gold to explode into `fact_order_items`.

**Source:** `bronze.orders`  
**Natural Key:** `order_id`  
**Merge Key:** `order_id`  
**Partition:** `_silver_date`

| Column | Type | Nullable | DQ | Description |
|---|---|---|---|---|
| `order_id` | BIGINT | NOT NULL | CRITICAL | Natural key — DummyJSON cart ID. Unique per run. |
| `customer_id` | BIGINT | NOT NULL | CRITICAL | FK to `silver.customers`. Null = orphan order. |
| `order_items` | ARRAY\<STRUCT\> | NULL | — | Nested line items. Gold explodes into `fact_order_items`. |
| `subtotal` | DECIMAL(18,2) | NULL | — | Pre-discount total (renamed from Bronze `total`). |
| `total_amount` | DECIMAL(18,2) | NULL | CRITICAL: > 0 | Post-discount amount actually paid (renamed from `discounted_total`). |
| `discount_amount` | DECIMAL(18,2) | NULL | — | Derived: `subtotal - total_amount`. |
| `total_products` | INTEGER | NULL | — | Count of distinct product lines in the cart. |
| `total_quantity` | INTEGER | NULL | — | Sum of quantities across all line items. |
| `_row_hash` | STRING | NULL | — | SHA-256 of business columns — inherited from Bronze. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Bronze ingestion timestamp — used for deduplication window. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID from ingestion. |
| `_source` | STRING | NULL | — | Source system name (e.g., `dummyjson`). |
| `_dq_flags` | ARRAY\<STRING\> | NULL | — | Names of failed DQ rules for this record. Empty if valid. |
| `_is_valid` | BOOLEAN | NULL | — | `false` if any CRITICAL rule failed. WARNING rules do not affect this flag. |
| `_silver_processed_at` | TIMESTAMP | NULL | — | Timestamp of Silver processing run. |
| `_silver_date` | DATE | NULL | — | Partition column — date portion of `_silver_processed_at`. |

**DQ Rules:**

| Rule | Severity | Expression |
|---|---|---|
| `order_id_not_null` | CRITICAL | `order_id IS NOT NULL` |
| `customer_id_not_null` | CRITICAL | `customer_id IS NOT NULL` |
| `total_amount_positive` | CRITICAL | `total_amount > 0` |
| `discounted_does_not_exceed_original` | WARNING | `total_amount <= subtotal` |

---

## silver.products

**Description:** Cleaned product records from FakeStore API. Categories are lowercased and trimmed for consistent joins with `dim_category` in Gold.

**Source:** `bronze.products`  
**Natural Key:** `product_id`  
**Merge Key:** `product_id`  
**Partition:** `_silver_date`

| Column | Type | Nullable | DQ | Description |
|---|---|---|---|---|
| `product_id` | BIGINT | NOT NULL | CRITICAL | Natural key — FakeStore product ID. |
| `title` | STRING | NULL | CRITICAL: not empty | Product name (trimmed). |
| `price` | DECIMAL(18,2) | NULL | CRITICAL: > 0 | Unit price. |
| `description` | STRING | NULL | — | Product description (trimmed). |
| `category` | STRING | NULL | — | Lowercased, trimmed category slug (e.g., `"electronics"`). |
| `image_url` | STRING | NULL | — | URL to product image. |
| `rating_rate` | DOUBLE | NULL | WARNING: 0–5 | Average customer rating. NULL allowed (no ratings yet). |
| `rating_count` | INTEGER | NULL | — | Number of customer ratings. |
| `_row_hash` | STRING | NULL | — | SHA-256 of business columns. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Bronze ingestion timestamp. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID. |
| `_source` | STRING | NULL | — | Source system name (`fakestoreapi`). |
| `_dq_flags` | ARRAY\<STRING\> | NULL | — | Failed DQ rule names. |
| `_is_valid` | BOOLEAN | NULL | — | `false` if any CRITICAL rule failed. |
| `_silver_processed_at` | TIMESTAMP | NULL | — | Timestamp of Silver processing. |
| `_silver_date` | DATE | NULL | — | Partition column. |

**DQ Rules:**

| Rule | Severity | Expression |
|---|---|---|
| `product_id_not_null` | CRITICAL | `product_id IS NOT NULL` |
| `title_not_null` | CRITICAL | `title IS NOT NULL AND LENGTH(TRIM(title)) > 0` |
| `price_positive` | CRITICAL | `price > 0` |
| `rating_rate_valid_range` | WARNING | `rating_rate IS NULL OR (rating_rate >= 0 AND rating_rate <= 5)` |

---

## silver.customers

**Description:** Cleaned customer (user) records from DummyJSON. Names are title-cased; `full_name` is derived; email is lowercased and validated; birth date is parsed to `DATE`.

**Source:** `bronze.customers`  
**Natural Key:** `customer_id`  
**Merge Key:** `customer_id`  
**Partition:** `_silver_date`

| Column | Type | Nullable | DQ | Description |
|---|---|---|---|---|
| `customer_id` | BIGINT | NOT NULL | CRITICAL | Natural key — DummyJSON user ID. |
| `first_name` | STRING | NULL | WARNING: not null | Title-cased first name (trimmed). |
| `last_name` | STRING | NULL | — | Title-cased last name (trimmed). |
| `full_name` | STRING | NULL | — | Derived: `INITCAP(first_name) || ' ' || INITCAP(last_name)`. |
| `email` | STRING | NOT NULL | CRITICAL: not empty | Lowercased, trimmed email address. |
| `phone` | STRING | NULL | — | Phone number (trimmed). |
| `username` | STRING | NULL | — | Lowercased login username. |
| `birth_date` | DATE | NULL | — | Parsed from raw string using format `yyyy-MM-dd`. |
| `address_street` | STRING | NULL | — | Street address (trimmed). |
| `address_city` | STRING | NULL | — | City (trimmed). |
| `address_state` | STRING | NULL | — | State/province (trimmed). |
| `address_country` | STRING | NULL | — | Country (trimmed). |
| `address_postal_code` | STRING | NULL | — | Postal code (trimmed). |
| `_row_hash` | STRING | NULL | — | SHA-256 of business columns. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Bronze ingestion timestamp. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID. |
| `_source` | STRING | NULL | — | Source system name (`dummyjson`). |
| `_dq_flags` | ARRAY\<STRING\> | NULL | — | Failed DQ rule names. |
| `_is_valid` | BOOLEAN | NULL | — | `false` if any CRITICAL rule failed. |
| `_silver_processed_at` | TIMESTAMP | NULL | — | Timestamp of Silver processing. |
| `_silver_date` | DATE | NULL | — | Partition column. |

**DQ Rules:**

| Rule | Severity | Expression |
|---|---|---|
| `customer_id_not_null` | CRITICAL | `customer_id IS NOT NULL` |
| `email_not_null` | CRITICAL | `email IS NOT NULL AND LENGTH(TRIM(email)) > 0` |
| `email_valid_format` | WARNING | `email RLIKE '^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$'` |
| `first_name_not_null` | WARNING | `first_name IS NOT NULL` |

---

## silver.payments

**Description:** Cleaned payment records derived from DummyJSON cart data. Since DummyJSON does not expose a payment API, payment records are synthesized from carts: `payment_id = order_id`, `amount_charged = discounted_total`, `payment_status = COMPLETED`.

**Source:** `bronze.payments`  
**Natural Key:** `payment_id`  
**Merge Key:** `payment_id`  
**Partition:** `_silver_date`

| Column | Type | Nullable | DQ | Description |
|---|---|---|---|---|
| `payment_id` | BIGINT | NOT NULL | CRITICAL | Natural key — same as `order_id` (one payment per order). |
| `order_id` | BIGINT | NULL | — | FK to `silver.orders`. |
| `customer_id` | BIGINT | NULL | — | FK to `silver.customers`. |
| `amount_charged` | DECIMAL(18,2) | NULL | CRITICAL: > 0 | Amount actually charged (= `discounted_total` from cart). |
| `original_amount` | DECIMAL(18,2) | NULL | — | Pre-discount cart total. |
| `discount_amount` | DECIMAL(18,2) | NULL | WARNING: >= 0 | Derived discount (`original_amount - amount_charged`). |
| `payment_status` | STRING | NULL | WARNING: valid enum | Synthetic — always `COMPLETED` (DummyJSON carts are completed purchases). |
| `payment_method` | STRING | NULL | — | Synthetic — `UNKNOWN` (DummyJSON does not expose payment method). |
| `_row_hash` | STRING | NULL | — | SHA-256 of business columns. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Bronze ingestion timestamp. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID. |
| `_source` | STRING | NULL | — | Source system name (`dummyjson`). |
| `_dq_flags` | ARRAY\<STRING\> | NULL | — | Failed DQ rule names. |
| `_is_valid` | BOOLEAN | NULL | — | `false` if any CRITICAL rule failed. |
| `_silver_processed_at` | TIMESTAMP | NULL | — | Timestamp of Silver processing. |
| `_silver_date` | DATE | NULL | — | Partition column. |

**DQ Rules:**

| Rule | Severity | Expression |
|---|---|---|
| `payment_id_not_null` | CRITICAL | `payment_id IS NOT NULL` |
| `amount_charged_positive` | CRITICAL | `amount_charged > 0` |
| `discount_not_negative` | WARNING | `discount_amount >= 0` |
| `charged_does_not_exceed_original` | WARNING | `amount_charged <= original_amount` |
| `payment_status_valid` | WARNING | `payment_status IN ('COMPLETED', 'PENDING', 'FAILED', 'REFUNDED')` |

---

## Column Conventions

| Prefix / Suffix | Meaning |
|---|---|
| `_id` | Natural key — business identifier from source |
| `_is_*` | Boolean flag |
| `_row_hash` | SHA-256 of business columns — used for change detection in Bronze |
| `_bronze_ingested_at` | Timestamp when record was written to Bronze — deduplication window column |
| `_batch_id` | Pipeline run UUID for traceability (from ingestion) |
| `_source` | Source system name (e.g., `dummyjson`, `fakestoreapi`) |
| `_dq_flags` | Array of DQ rule names that failed for this record |
| `_is_valid` | `false` when any CRITICAL DQ rule fails; WARNING failures do not affect this flag |
| `_silver_processed_at` | Timestamp of the Silver pipeline run |
| `_silver_date` | Date portion of `_silver_processed_at` — used as partition column |

---

## DQ Severity Reference

| Severity | Behavior | Usage |
|---|---|---|
| `CRITICAL` | Blocks layer promotion if `fail_rate > threshold` (default 50%) | Primary keys, required FKs, business-critical amounts |
| `WARNING` | Flags record via `_dq_flags`; sets `_is_valid = false`; does NOT block | Format checks, optional fields, soft constraints |
| `INFO` | Informational only — no flags, no blocking | Metrics and observations |
