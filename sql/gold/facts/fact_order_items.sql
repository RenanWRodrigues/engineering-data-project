-- =============================================================================
-- Table   : gold.fact_order_items
-- Layer   : Gold
-- Type    : Fact — Transactional (line-item grain)
-- Grain   : One row per (order, product) combination
-- Source  : silver.orders (order_items array) + gold.dim_product (current)
-- Owner   : Data Engineering
-- Updated : 2026-06-27
-- =============================================================================
-- Modeling decisions:
--   Why a separate fact table — fact_orders is at order grain; one order may
--   contain N products from M categories. To answer "revenue by category" we
--   need product-level rows. Exploding order_items into fact_orders would
--   violate the single-grain rule and break order-level aggregations (double-
--   counting subtotal). A separate line-item fact avoids both problems.
--
--   Galaxy schema — fact_orders and fact_order_items share dim_customer and
--   dim_date. This is the Kimball "bus architecture" / constellation pattern.
--   Power BI resolves this by defining table relationships at the model level.
--
--   category_sk denormalization — category_sk is copied from dim_product into
--   this fact table. This avoids a three-way join (fact → dim_product →
--   dim_category) on every category query. It is the correct Star Schema
--   approach: denormalize FKs into the fact, not into the dimension.
--
--   Surrogate key — ABS(XXHASH64(order_id, product_id)). DummyJSON does not
--   produce duplicate products per cart, so this is unique at source grain.
-- =============================================================================

CREATE TABLE IF NOT EXISTS gold.fact_order_items (

    -- ── Surrogate key (PK) ─────────────────────────────────────────────────
    order_item_sk       BIGINT          NOT NULL    COMMENT 'Surrogate key — ABS(XXHASH64(order_id, product_id))',

    -- ── Natural keys ───────────────────────────────────────────────────────
    order_id            BIGINT          NOT NULL    COMMENT 'Natural key (order) — DummyJSON cart ID; FK → fact_orders.order_id',
    product_id          BIGINT          NOT NULL    COMMENT 'Natural key (product) — FakeStore product ID',

    -- ── Foreign keys ───────────────────────────────────────────────────────
    order_sk            BIGINT          NOT NULL    COMMENT 'FK → gold.fact_orders.order_sk',
    product_sk          BIGINT          NOT NULL    COMMENT 'FK → gold.dim_product.product_sk (current version at ingestion); -1 = unknown',
    category_sk         BIGINT          NOT NULL    COMMENT 'FK → gold.dim_category.category_sk (denormalized from dim_product); -1 = unknown',
    order_date_sk       INTEGER         NOT NULL    COMMENT 'FK → gold.dim_date.date_sk',

    -- ── Degenerate dimensions ──────────────────────────────────────────────
    order_date          DATE            NOT NULL    COMMENT 'Calendar date of the order (proxy: Bronze ingestion date)',

    -- ── Additive measures ──────────────────────────────────────────────────
    quantity            INTEGER         NOT NULL    COMMENT 'Number of units of this product in the order',
    unit_price          DECIMAL(18, 2)  NOT NULL    COMMENT 'Price per unit as returned by DummyJSON cart API',
    line_subtotal       DECIMAL(18, 2)  NOT NULL    COMMENT 'Pre-discount line total: unit_price × quantity',
    discount_percentage DOUBLE          NOT NULL    COMMENT 'Discount percentage applied to this line item (0 – 100)',
    line_total          DECIMAL(18, 2)  NOT NULL    COMMENT 'Post-discount line total (what was charged for this line)',

    -- ── Partition columns ──────────────────────────────────────────────────
    year                INTEGER         NOT NULL    COMMENT 'Partition key — calendar year of order_date',
    month               INTEGER         NOT NULL    COMMENT 'Partition key — calendar month of order_date',

    -- ── Audit ──────────────────────────────────────────────────────────────
    _batch_id           STRING          NOT NULL    COMMENT 'Pipeline run identifier',
    _gold_created_at    TIMESTAMP       NOT NULL    COMMENT 'Pipeline timestamp when this row was written to the Gold layer'

)
USING DELTA
PARTITIONED BY (year, month)
COMMENT 'Order line-item fact — one row per (order, product); bridges fact_orders to dim_product and dim_category; supports category and product-level revenue analysis'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite'  = 'true',
    'delta.autoOptimize.autoCompact'    = 'true',
    'delta.minReaderVersion'            = '2',
    'delta.minWriterVersion'            = '5'
);

-- OPTIMIZE gold.fact_order_items ZORDER BY (product_sk, category_sk, order_date_sk);
