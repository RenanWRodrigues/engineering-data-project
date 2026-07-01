from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import GoldTransformer

_DATE_SK_FORMAT = "yyyyMMdd"


class FactOrdersTransformer(GoldTransformer):
    """Builds the fact_orders table from Silver orders and dimension lookups.

    Joins orders with dim_customers (current version) and builds a date_sk
    from the Silver processing timestamp (DummyJSON carts have no order date).

    Grain: one row per order (cart). Line items live in fact_order_items
    (exploded from the order_items array).
    """

    @property
    def output_table(self) -> str:
        return "fact_orders"

    @property
    def merge_key(self) -> str:
        return "order_sk"

    @property
    def partition_columns(self) -> list[str]:
        return ["year", "month"]

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        orders_df, dim_customers_df = source_dfs[0], source_dfs[1]
        valid_orders = self._valid_only(orders_df)
        current_customers = dim_customers_df.filter(F.col("_is_current").isTrue())

        joined = self._join_dimensions(valid_orders, current_customers)
        return self._add_metadata(self._select_fact_columns(joined))

    def _join_dimensions(self, orders: DataFrame, customers: DataFrame) -> DataFrame:
        slim_customers = customers.select(
            F.col("customer_sk"),
            F.col("customer_id").alias("_cust_id"),
        )
        return orders.join(
            F.broadcast(slim_customers),
            orders.customer_id == slim_customers._cust_id,
            how="left",
        ).drop("_cust_id")

    def _select_fact_columns(self, df: DataFrame) -> DataFrame:
        order_sk = F.abs(F.xxhash64(F.col("order_id")))
        order_date = F.to_date(F.col("_bronze_ingested_at"))
        date_sk = F.date_format(order_date, _DATE_SK_FORMAT).cast(T.IntegerType())

        return df.select(
            order_sk.alias("order_sk"),
            F.col("order_id"),
            F.coalesce(F.col("customer_sk"), F.lit(-1).cast(T.LongType())).alias("customer_sk"),
            date_sk.alias("order_date_sk"),
            order_date.alias("order_date"),
            F.col("subtotal"),
            F.col("discount_amount"),
            F.col("total_amount"),
            F.col("total_products"),
            F.col("total_quantity"),
            F.year(order_date).alias("year"),
            F.month(order_date).alias("month"),
            F.col("_batch_id"),
        )
