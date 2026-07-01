from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import AggGoldTransformer


class AggRevenueDailyTransformer(AggGoldTransformer):
    """Builds a daily revenue aggregation from fact_orders.

    Grain: one row per calendar day.
    Idempotent: uses partition overwrite so re-running a day replaces it cleanly.

    Metrics:
    - total_revenue: sum of discounted order totals (what customers paid)
    - gross_revenue: sum of original pre-discount totals
    - total_discount: sum of all discounts applied
    - total_orders: distinct order count
    - total_items: sum of all line item quantities
    - avg_order_value: mean total_amount per order
    """

    @property
    def output_table(self) -> str:
        return "agg_revenue_daily"

    @property
    def merge_key(self) -> str:
        return "agg_date"

    @property
    def partition_columns(self) -> list[str]:
        return ["year"]

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        fact_df = source_dfs[0]
        aggregated = self._aggregate(fact_df)
        return self._add_metadata(aggregated)

    def _aggregate(self, df: DataFrame) -> DataFrame:
        return df.groupBy(F.col("order_date").alias("agg_date"), F.col("year")).agg(
            F.sum("total_amount").cast(T.DecimalType(18, 2)).alias("total_revenue"),
            F.sum("subtotal").cast(T.DecimalType(18, 2)).alias("gross_revenue"),
            F.sum("discount_amount").cast(T.DecimalType(18, 2)).alias("total_discount"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("total_quantity").alias("total_items"),
            F.round(F.avg("total_amount"), 2).cast(T.DecimalType(18, 2)).alias("avg_order_value"),
        )
