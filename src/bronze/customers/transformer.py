from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bronze.base import BronzeTransformer

RAW_SCHEMA = T.StructType(
    [
        T.StructField("id", T.LongType(), True),
        T.StructField("firstName", T.StringType(), True),
        T.StructField("lastName", T.StringType(), True),
        T.StructField("email", T.StringType(), True),
        T.StructField("phone", T.StringType(), True),
        T.StructField("username", T.StringType(), True),
        T.StructField("birthDate", T.StringType(), True),
        T.StructField(
            "address",
            T.StructType(
                [
                    T.StructField("address", T.StringType(), True),
                    T.StructField("city", T.StringType(), True),
                    T.StructField("state", T.StringType(), True),
                    T.StructField("country", T.StringType(), True),
                    T.StructField("postalCode", T.StringType(), True),
                ]
            ),
            True,
        ),
    ]
)


class BronzeCustomersTransformer(BronzeTransformer):
    """Maps DummyJSON user records to Bronze customers schema.

    Flattens the ``address`` struct and converts camelCase fields to snake_case.
    Birth date is preserved as raw string — Silver handles date parsing.
    """

    @property
    def domain(self) -> str:
        return "customers"

    @property
    def source(self) -> str:
        return "dummyjson"

    @property
    def merge_key(self) -> str:
        return "customer_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_ingestion_date"]

    @property
    def hash_columns(self) -> list[str]:
        return ["customer_id", "email", "first_name", "last_name"]

    @property
    def raw_schema(self) -> T.StructType:
        return RAW_SCHEMA

    def _transform(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("id").cast(T.LongType()).alias("customer_id"),
            F.col("firstName").alias("first_name"),
            F.col("lastName").alias("last_name"),
            F.col("email"),
            F.col("phone"),
            F.col("username"),
            F.col("birthDate").alias("birth_date_raw"),
            F.col("address.address").alias("address_street"),
            F.col("address.city").alias("address_city"),
            F.col("address.state").alias("address_state"),
            F.col("address.country").alias("address_country"),
            F.col("address.postalCode").alias("address_postal_code"),
        )
