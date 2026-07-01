from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bronze.base import BronzeTransformer

_CART_PRODUCT_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType(), True),
        T.StructField("title", T.StringType(), True),
        T.StructField("price", T.DoubleType(), True),
        T.StructField("quantity", T.IntegerType(), True),
        T.StructField("total", T.DoubleType(), True),
        T.StructField("discountPercentage", T.DoubleType(), True),
        T.StructField("discountedTotal", T.DoubleType(), True),
    ]
)

RAW_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType(), True),
        T.StructField("userId", T.LongType(), True),
        T.StructField("products", T.ArrayType(_CART_PRODUCT_SCHEMA), True),
        T.StructField("total", T.DoubleType(), True),
        T.StructField("discountedTotal", T.DoubleType(), True),
        T.StructField("totalProducts", T.IntegerType(), True),
        T.StructField("totalQuantity", T.IntegerType(), True),
    ]
)


class BronzeOrdersTransformer(BronzeTransformer):
    """Maps DummyJSON cart records to Bronze orders schema.

    DummyJSON carts model a completed shopping session (order). The nested
    ``products`` array is preserved — Silver will explode it into line items.
    """

    @property
    def domain(self) -> str:
        return "orders"

    @property
    def source(self) -> str:
        return "dummyjson"

    @property
    def merge_key(self) -> str:
        return "order_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_ingestion_date"]

    @property
    def hash_columns(self) -> list[str]:
        return ["order_id", "customer_id", "total", "discounted_total"]

    @property
    def raw_schema(self) -> T.StructType:
        return RAW_SCHEMA

    def _transform(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("id").cast(T.LongType()).alias("order_id"),
            F.col("userId").cast(T.LongType()).alias("customer_id"),
            F.col("products").alias("order_items"),
            F.col("total").cast(T.DecimalType(18, 2)),
            F.col("discountedTotal").cast(T.DecimalType(18, 2)).alias("discounted_total"),
            F.col("totalProducts").cast(T.IntegerType()).alias("total_products"),
            F.col("totalQuantity").cast(T.IntegerType()).alias("total_quantity"),
        )
