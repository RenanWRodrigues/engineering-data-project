from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import SCD2_END_DATE, Scd2GoldTransformer

_CHANGE_COLUMNS = ["email", "first_name", "last_name", "address_city", "address_country"]


class DimCustomersTransformer(Scd2GoldTransformer):
    """Builds the Customer dimension with SCD Type 2 support.

    SCD2 tracks: email, name, and address changes. A new dimension row is
    created for each change, preserving the full history of customer attributes.

    Surrogate key: deterministic hash of (customer_id, _valid_from) so that
    re-running the same batch is idempotent.
    """

    @property
    def output_table(self) -> str:
        return "dim_customer"

    @property
    def merge_key(self) -> str:
        return "customer_sk"

    @property
    def natural_key(self) -> str:
        return "customer_id"

    @property
    def partition_columns(self) -> list[str]:
        return []

    @property
    def scd2_change_columns(self) -> list[str]:
        return _CHANGE_COLUMNS

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        silver_df = self._valid_only(source_dfs[0])
        mapped = self._map_columns(silver_df)
        return self._add_metadata(mapped)

    def _map_columns(self, df: DataFrame) -> DataFrame:
        valid_from = F.current_date()
        valid_to = F.lit(SCD2_END_DATE).cast(T.DateType())
        customer_sk = F.abs(F.xxhash64(F.col("customer_id"), F.date_format(valid_from, "yyyyMMdd")))

        return df.select(
            customer_sk.alias("customer_sk"),
            F.col("customer_id"),
            F.col("first_name"),
            F.col("last_name"),
            F.col("full_name"),
            F.col("email"),
            F.col("phone"),
            F.col("username"),
            F.col("birth_date"),
            F.col("address_city").alias("city"),
            F.col("address_state").alias("state"),
            F.col("address_country").alias("country"),
            F.col("address_postal_code").alias("postal_code"),
            F.lit(True).alias("_is_current"),
            valid_from.alias("_valid_from"),
            valid_to.alias("_valid_to"),
        )
