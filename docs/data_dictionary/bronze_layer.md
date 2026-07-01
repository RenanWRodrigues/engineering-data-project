# Data Dictionary — Bronze Layer

**Layer:** Bronze  
**Technology:** Delta Lake (Databricks Unity Catalog)  
**Access pattern:** Read by Silver layer pipeline only — not exposed to BI tools  
**Owner:** Data Engineering  
**Updated:** 2026-06-30

---

## Overview

The Bronze layer stores **raw-faithful** records extracted from the Raw layer NDJSON files. Each domain table preserves source data as-is while adding:

1. **Type casting** — all fields cast to explicit types (no schema inference in production)
2. **Field renaming** — camelCase → snake_case; ambiguous names clarified (e.g., `id` → `order_id`)
3. **Struct flattening** — nested structs flattened for simpler downstream processing (e.g., `rating.rate` → `rating_rate`)
4. **Row hash** — SHA-256 of business columns for change detection during deduplication in Silver
5. **Metadata columns** — `_bronze_ingested_at`, `_ingestion_date`, `_batch_id`, `_source` added to every record

**No cleaning, no quality validation, no business rules** — all of that belongs in Silver.

---

## Table Index

| Table | Source System | Source File Pattern | Merge Key | Partition |
|---|---|---|---|---|
| [`bronze.orders`](#bronzeorders) | DummyJSON | `dummyjson/orders/**/*.ndjson` | `order_id` | `_ingestion_date` |
| [`bronze.products`](#bronzeproducts) | FakeStore API | `fakestoreapi/products/**/*.ndjson` | `product_id` | `_ingestion_date` |
| [`bronze.customers`](#bronzecustomers) | DummyJSON | `dummyjson/customers/**/*.ndjson` | `customer_id` | `_ingestion_date` |
| [`bronze.payments`](#bronzepayments) | DummyJSON (derived) | `dummyjson/payments/**/*.ndjson` | `payment_id` | `_ingestion_date` |

---

## bronze.orders

**Description:** One row per DummyJSON cart (completed purchase session). The `order_items` column preserves the nested product array — Silver will validate it; Gold will explode it into `fact_order_items`.

**Source:** DummyJSON `/carts` endpoint  
**Source Schema:** `id`, `userId`, `products (ARRAY<STRUCT>)`, `total`, `discountedTotal`, `totalProducts`, `totalQuantity`  
**Merge Key:** `order_id` (idempotent MERGE — same cart re-extracted updates, not duplicates)  
**Partition:** `_ingestion_date`

| Column | Type | Nullable | Source Field | Description |
|---|---|---|---|---|
| `order_id` | BIGINT | NULL | `id` | DummyJSON cart ID — natural key. Cast from INTEGER. |
| `customer_id` | BIGINT | NULL | `userId` | DummyJSON user ID. Cast from INTEGER. |
| `order_items` | ARRAY\<STRUCT\> | NULL | `products` | Nested product array. Preserved as-is from source. |
| `total` | DECIMAL(18,2) | NULL | `total` | Pre-discount cart total. Cast from DOUBLE. |
| `discounted_total` | DECIMAL(18,2) | NULL | `discountedTotal` | Post-discount total (amount paid). Cast from DOUBLE. |
| `total_products` | INTEGER | NULL | `totalProducts` | Count of distinct product lines. |
| `total_quantity` | INTEGER | NULL | `totalQuantity` | Sum of quantities across all items. |
| `_row_hash` | STRING | NULL | — | SHA-256 of `order_id`, `customer_id`, `total`, `discounted_total`. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Timestamp of Bronze pipeline run. Used for Silver deduplication. |
| `_ingestion_date` | DATE | NULL | — | Date partition — from `_bronze_ingested_at`. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID for cross-layer traceability. |
| `_source` | STRING | NULL | — | Source system identifier (`dummyjson`). |

**Hash columns:** `order_id`, `customer_id`, `total`, `discounted_total`

---

## bronze.products

**Description:** One row per FakeStore product. The nested `rating` struct is flattened at Bronze — Silver receives flat columns.

**Source:** FakeStore API `/products` endpoint  
**Source Schema:** `id`, `title`, `price`, `description`, `category`, `image`, `rating (STRUCT<rate, count>)`  
**Merge Key:** `product_id`  
**Partition:** `_ingestion_date`

| Column | Type | Nullable | Source Field | Description |
|---|---|---|---|---|
| `product_id` | BIGINT | NULL | `id` | FakeStore product ID — natural key. Cast from INTEGER to LONG. |
| `title` | STRING | NULL | `title` | Product name. Preserved as-is. |
| `price` | DECIMAL(18,2) | NULL | `price` | Unit price. Cast from DOUBLE. |
| `description` | STRING | NULL | `description` | Full product description. Preserved as-is. |
| `category` | STRING | NULL | `category` | Category slug (e.g., `"electronics"`). Preserved as-is — Silver lowercases it. |
| `image_url` | STRING | NULL | `image` | Product image URL. Renamed from `image`. |
| `rating_rate` | DOUBLE | NULL | `rating.rate` | Average customer rating (0.0–5.0). Flattened from struct. |
| `rating_count` | INTEGER | NULL | `rating.count` | Number of customer ratings. Flattened from struct. |
| `_row_hash` | STRING | NULL | — | SHA-256 of `product_id`, `title`, `price`, `category`. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Timestamp of Bronze pipeline run. |
| `_ingestion_date` | DATE | NULL | — | Date partition. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID. |
| `_source` | STRING | NULL | — | Source system identifier (`fakestoreapi`). |

**Hash columns:** `product_id`, `title`, `price`, `category`

---

## bronze.customers

**Description:** One row per DummyJSON user. The nested `address` struct is flattened. Birth date is preserved as raw string — Silver handles date parsing.

**Source:** DummyJSON `/users` endpoint  
**Source Schema:** `id`, `firstName`, `lastName`, `email`, `phone`, `username`, `birthDate`, `address (STRUCT<address, city, state, country, postalCode>)`  
**Merge Key:** `customer_id`  
**Partition:** `_ingestion_date`

| Column | Type | Nullable | Source Field | Description |
|---|---|---|---|---|
| `customer_id` | BIGINT | NULL | `id` | DummyJSON user ID — natural key. |
| `first_name` | STRING | NULL | `firstName` | First name. camelCase renamed. Preserved as-is — Silver title-cases it. |
| `last_name` | STRING | NULL | `lastName` | Last name. camelCase renamed. |
| `email` | STRING | NULL | `email` | Email address. Preserved as-is — Silver lowercases it. |
| `phone` | STRING | NULL | `phone` | Phone number. Preserved as-is. |
| `username` | STRING | NULL | `username` | Login username. Preserved as-is. |
| `birth_date_raw` | STRING | NULL | `birthDate` | Birth date as raw string. Silver parses to DATE with format `yyyy-MM-dd`. |
| `address_street` | STRING | NULL | `address.address` | Street address. Flattened from nested struct. |
| `address_city` | STRING | NULL | `address.city` | City name. |
| `address_state` | STRING | NULL | `address.state` | State or province. |
| `address_country` | STRING | NULL | `address.country` | Country name. |
| `address_postal_code` | STRING | NULL | `address.postalCode` | Postal code. camelCase renamed. |
| `_row_hash` | STRING | NULL | — | SHA-256 of `customer_id`, `email`, `first_name`, `last_name`. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Timestamp of Bronze pipeline run. |
| `_ingestion_date` | DATE | NULL | — | Date partition. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID. |
| `_source` | STRING | NULL | — | Source system identifier (`dummyjson`). |

**Hash columns:** `customer_id`, `email`, `first_name`, `last_name`

---

## bronze.payments

**Description:** Synthetic payment records derived from DummyJSON cart data. DummyJSON does not expose a payment API — payments are inferred: one payment per cart, always COMPLETED, method UNKNOWN.

**Design note:** `payment_id = order_id` (1:1 relationship). `amount_charged = discounted_total`. `original_amount = total`. `discount_amount = total - discounted_total`.

**Source:** DummyJSON `/carts` endpoint (subset of cart fields)  
**Source Schema:** `id`, `userId`, `total`, `discountedTotal`  
**Merge Key:** `payment_id`  
**Partition:** `_ingestion_date`

| Column | Type | Nullable | Source Field | Description |
|---|---|---|---|---|
| `payment_id` | BIGINT | NULL | `id` | Payment ID — same as cart ID (natural key). |
| `order_id` | BIGINT | NULL | `id` | FK to `bronze.orders.order_id`. Intentionally equal to `payment_id`. |
| `customer_id` | BIGINT | NULL | `userId` | FK to `bronze.customers.customer_id`. |
| `amount_charged` | DECIMAL(18,2) | NULL | `discountedTotal` | Amount actually charged (after discount). |
| `original_amount` | DECIMAL(18,2) | NULL | `total` | Pre-discount cart total. |
| `discount_amount` | DECIMAL(18,2) | NULL | `total - discountedTotal` | Computed difference. Always >= 0 when data is valid. |
| `payment_status` | STRING | NULL | synthetic | Always `COMPLETED` — DummyJSON only exposes successful carts. |
| `payment_method` | STRING | NULL | synthetic | Always `UNKNOWN` — DummyJSON does not expose payment method. |
| `_row_hash` | STRING | NULL | — | SHA-256 of `payment_id`, `order_id`, `customer_id`, `amount_charged`. |
| `_bronze_ingested_at` | TIMESTAMP | NULL | — | Timestamp of Bronze pipeline run. |
| `_ingestion_date` | DATE | NULL | — | Date partition. |
| `_batch_id` | STRING | NULL | — | Pipeline run UUID. |
| `_source` | STRING | NULL | — | Source system identifier (`dummyjson`). |

**Hash columns:** `payment_id`, `order_id`, `customer_id`, `amount_charged`

**Limitation:** Since `payment_id = order_id`, joining `bronze.payments` to `bronze.orders` on `payment_id = order_id` will always produce a 1:1 match. There is no FK orphan risk at the Bronze level.

---

## Column Conventions

| Prefix / Suffix | Meaning |
|---|---|
| `_id` | Natural key — business identifier from source system |
| `_raw` | Raw string preserved for typed parsing in Silver (e.g., `birth_date_raw`) |
| `_row_hash` | SHA-256 of declared `hash_columns` — used by Silver deduplication |
| `_bronze_ingested_at` | Timestamp when record was written to Bronze — deduplication window column |
| `_ingestion_date` | Date portion of `_bronze_ingested_at` — partition column |
| `_batch_id` | Pipeline run UUID — correlates records across all layers |
| `_source` | Source system name — enables multi-source queries on union tables |

---

## Hash Column Policy

Each Bronze transformer declares its `hash_columns` — the subset of business fields included in `_row_hash`. The hash is used by the Silver `_deduplicate()` step to identify the latest version of a record.

**Included in hash:** Fields that represent the business state (amounts, names, emails, categories).  
**Excluded from hash:** Metadata fields (`_bronze_ingested_at`, `_batch_id`, `_source`) — these change on every run and would cause unnecessary Silver re-inserts even when the business data is unchanged.
