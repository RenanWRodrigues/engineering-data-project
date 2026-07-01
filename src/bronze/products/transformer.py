from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bronze.base import BronzeTransformer

RAW_SCHEMA = T.StructType(
    [
        T.StructField("id", T.IntegerType(), True),
        T.StructField("title", T.StringType(), True),
        T.StructField("price", T.DoubleType(), True),
        T.StructField("description", T.StringType(), True),
        T.StructField("category", T.StringType(), True),
        T.StructField("image", T.StringType(), True),
        T.StructField(
            "rating",
            T.StructType(
                [
                    T.StructField("rate", T.DoubleType(), True),
                    T.StructField("count", T.IntegerType(), True),
                ]
            ),
            True,
        ),
    ]
)


class BronzeProductsTransformer(BronzeTransformer):
    """Maps FakeStore raw product records to Bronze schema.

    Flattens the nested ``rating`` struct and casts types.
    No business validation — that belongs in Silver.
    """

    @property
    def domain(self) -> str:
        return "products"

    @property
    def source(self) -> str:
        return "fakestoreapi"

    @property
    def merge_key(self) -> str:
        return "product_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_ingestion_date"]

    @property
    def hash_columns(self) -> list[str]:
        return ["product_id", "title", "price", "category"]

    @property
    def raw_schema(self) -> T.StructType:
        return RAW_SCHEMA

    def _transform(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("id").cast(T.LongType()).alias("product_id"),
            F.col("title"),
            F.col("price").cast(T.DecimalType(18, 2)),
            F.col("description"),
            F.col("category"),
            F.col("image").alias("image_url"),
            F.col("rating.rate").cast(T.DoubleType()).alias("rating_rate"),
            F.col("rating.count").cast(T.IntegerType()).alias("rating_count"),
        )
