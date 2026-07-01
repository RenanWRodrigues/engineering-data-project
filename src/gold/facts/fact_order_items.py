from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import GoldTransformer

_DATE_SK_FORMAT = "yyyyMMdd"
_UNKNOWN_SK = -1

# Silver orders carry order_items as an array inherited from DummyJSON carts.
# Exploding this array here — not in Silver — keeps Silver domain-pure and
# lets the Gold layer control the fact grain.
_ITEM_FIELDS = [
    ("id", T.LongType(), "product_id"),
    ("quantity", T.IntegerType(), "quantity"),
    ("price", T.DecimalType(18, 2), "unit_price"),
    ("total", T.DecimalType(18, 2), "line_subtotal"),
    ("discountPercentage", T.DoubleType(), "discount_percentage"),
    ("discountedTotal", T.DecimalType(18, 2), "line_total"),
]


class FactOrderItemsTransformer(GoldTransformer):
    """Builds fact_order_items — the line-item grain of the order fact.

    Grain: one row per (order, product) combination.
    Source: silver.orders (order_items array) + dim_product (current) for product_sk.

    This is the bridge between fact_orders and dim_product / dim_category.
    Without this table, category-level analytics would require a cross-layer
    query against Silver, violating the Gold boundary.

    Surrogate key: ABS(XXHASH64(order_id, product_id)) — deterministic and
    idempotent; handles the case where the same product appears in the same
    order (DummyJSON does not produce duplicates, but the hash guards against it).
    """

    @property
    def output_table(self) -> str:
        return "fact_order_items"

    @property
    def merge_key(self) -> str:
        return "order_item_sk"

    @property
    def partition_columns(self) -> list[str]:
        return ["year", "month"]

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        orders_df, dim_product_df = source_dfs[0], source_dfs[1]
        valid_orders = self._valid_only(orders_df)

        exploded = self._explode_items(valid_orders)
        enriched = self._join_product_dim(exploded, dim_product_df)
        return self._add_metadata(self._select_fact_columns(enriched))

    def _explode_items(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("order_id"),
            F.col("customer_id"),
            F.col("_bronze_ingested_at"),
            F.col("_batch_id"),
            F.explode(F.col("order_items")).alias("item"),
        ).select(
            F.col("order_id"),
            F.col("customer_id"),
            F.col("_bronze_ingested_at"),
            F.col("_batch_id"),
            *[F.col(f"item.{src}").cast(dtype).alias(alias) for src, dtype, alias in _ITEM_FIELDS],
        )

    def _join_product_dim(self, df: DataFrame, dim_product: DataFrame) -> DataFrame:
        current_products = dim_product.filter(F.col("_is_current").isTrue())
        slim = current_products.select(
            F.col("product_sk"),
            F.col("category_sk"),
            F.col("product_id").alias("_dim_product_id"),
        )
        return df.join(
            F.broadcast(slim),
            df.product_id == slim._dim_product_id,
            how="left",
        ).drop("_dim_product_id")

    def _select_fact_columns(self, df: DataFrame) -> DataFrame:
        order_item_sk = F.abs(F.xxhash64(F.col("order_id"), F.col("product_id")))
        order_sk = F.abs(F.xxhash64(F.col("order_id")))
        order_date = F.to_date(F.col("_bronze_ingested_at"))
        date_sk = F.date_format(order_date, _DATE_SK_FORMAT).cast(T.IntegerType())
        unknown_sk = F.lit(_UNKNOWN_SK).cast(T.LongType())

        return df.select(
            order_item_sk.alias("order_item_sk"),
            order_sk.alias("order_sk"),
            F.col("order_id"),
            F.col("product_id"),
            F.coalesce(F.col("product_sk"), unknown_sk).alias("product_sk"),
            F.coalesce(F.col("category_sk"), unknown_sk).alias("category_sk"),
            date_sk.alias("order_date_sk"),
            order_date.alias("order_date"),
            F.col("quantity"),
            F.col("unit_price"),
            F.col("line_subtotal"),
            F.col("discount_percentage"),
            F.col("line_total"),
            F.year(order_date).alias("year"),
            F.month(order_date).alias("month"),
            F.col("_batch_id"),
        )
