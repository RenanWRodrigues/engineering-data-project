from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bronze.base import BronzeTransformer

# Reuses the cart schema — payments are derived from completed carts.
RAW_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType(), True),
        T.StructField("userId", T.LongType(), True),
        T.StructField("total", T.DoubleType(), True),
        T.StructField("discountedTotal", T.DoubleType(), True),
    ]
)

_PAYMENT_STATUS_COMPLETED = "COMPLETED"
_PAYMENT_METHOD_UNKNOWN = "UNKNOWN"


class BronzePaymentsTransformer(BronzeTransformer):
    """Derives payment records from DummyJSON cart data.

    Each cart represents a completed purchase. The ``discountedTotal`` is the
    amount actually charged (after promotions). Method and status are synthetic
    since DummyJSON does not expose payment details.
    """

    @property
    def domain(self) -> str:
        return "payments"

    @property
    def source(self) -> str:
        return "dummyjson"

    @property
    def merge_key(self) -> str:
        return "payment_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_ingestion_date"]

    @property
    def hash_columns(self) -> list[str]:
        return ["payment_id", "order_id", "customer_id", "amount_charged"]

    @property
    def raw_schema(self) -> T.StructType:
        return RAW_SCHEMA

    def _transform(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("id").cast(T.LongType()).alias("payment_id"),
            F.col("id").cast(T.LongType()).alias("order_id"),
            F.col("userId").cast(T.LongType()).alias("customer_id"),
            F.col("discountedTotal").cast(T.DecimalType(18, 2)).alias("amount_charged"),
            F.col("total").cast(T.DecimalType(18, 2)).alias("original_amount"),
            (F.col("total").cast(T.DecimalType(18, 2)) - F.col("discountedTotal").cast(T.DecimalType(18, 2))).alias(
                "discount_amount"
            ),
            F.lit(_PAYMENT_STATUS_COMPLETED).alias("payment_status"),
            F.lit(_PAYMENT_METHOD_UNKNOWN).alias("payment_method"),
        )
