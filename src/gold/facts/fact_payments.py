from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import GoldTransformer

_DATE_SK_FORMAT = "yyyyMMdd"


class FactPaymentsTransformer(GoldTransformer):
    """Builds the fact_payments table from Silver payments and dimension lookups.

    Joins payments with dim_customers (current version) and builds a date_sk
    from the Silver _bronze_ingested_at timestamp (same proxy as fact_orders,
    because FakeStore API payment records carry no independent timestamp).

    Grain: one row per payment transaction.
    """

    @property
    def output_table(self) -> str:
        return "fact_payments"

    @property
    def merge_key(self) -> str:
        return "payment_sk"

    @property
    def partition_columns(self) -> list[str]:
        return ["year", "month"]

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        payments_df, dim_customers_df = source_dfs[0], source_dfs[1]
        valid_payments = self._valid_only(payments_df)
        current_customers = dim_customers_df.filter(F.col("_is_current").isTrue())

        joined = self._join_dimensions(valid_payments, current_customers)
        return self._add_metadata(self._select_fact_columns(joined))

    def _join_dimensions(self, payments: DataFrame, customers: DataFrame) -> DataFrame:
        slim_customers = customers.select(
            F.col("customer_sk"),
            F.col("customer_id").alias("_cust_id"),
        )
        return payments.join(
            F.broadcast(slim_customers),
            payments.customer_id == slim_customers._cust_id,
            how="left",
        ).drop("_cust_id")

    def _select_fact_columns(self, df: DataFrame) -> DataFrame:
        payment_sk = F.abs(F.xxhash64(F.col("payment_id")))
        order_sk = F.abs(F.xxhash64(F.col("order_id")))
        order_date = F.to_date(F.col("_bronze_ingested_at"))
        date_sk = F.date_format(order_date, _DATE_SK_FORMAT).cast(T.IntegerType())

        return df.select(
            payment_sk.alias("payment_sk"),
            order_sk.alias("order_sk"),
            F.coalesce(F.col("customer_sk"), F.lit(-1).cast(T.LongType())).alias("customer_sk"),
            date_sk.alias("order_date_sk"),
            order_date.alias("order_date"),
            F.col("amount_charged"),
            F.col("original_amount"),
            F.col("discount_amount"),
            F.col("payment_status"),
            F.col("payment_method"),
            F.year(order_date).alias("year"),
            F.month(order_date).alias("month"),
            F.col("_batch_id"),
        )
