from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import GoldTransformer

_DATE_SK_FORMAT = "yyyyMMdd"
_DATE_RANGE_START = "2020-01-01"
_DATE_RANGE_END = "2030-12-31"


class DimDateTransformer(GoldTransformer):
    """Generates the Date dimension for the entire date range.

    Computed entirely in Spark — no Silver source required.
    Idempotent: re-running overwrites the same records.
    """

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark

    @property
    def output_table(self) -> str:
        return "dim_date"

    @property
    def merge_key(self) -> str:
        return "date_sk"

    @property
    def partition_columns(self) -> list[str]:
        return ["year"]

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        dates = self._generate_date_spine()
        return self._add_metadata(self._enrich(dates))

    def _generate_date_spine(self) -> DataFrame:
        return self._spark.sql(
            f"SELECT SEQUENCE(DATE '{_DATE_RANGE_START}', DATE '{_DATE_RANGE_END}', INTERVAL 1 DAY) AS dates"
        ).select(F.explode(F.col("dates")).alias("date"))

    def _enrich(self, df: DataFrame) -> DataFrame:
        year = F.year("date")
        return df.select(
            F.date_format(F.col("date"), _DATE_SK_FORMAT).cast(T.IntegerType()).alias("date_sk"),
            F.col("date"),
            year.alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.date_format("date", "MMM").alias("month_name_short"),
            F.weekofyear("date").alias("week_of_year"),
            F.dayofmonth("date").alias("day_of_month"),
            F.dayofweek("date").alias("day_of_week"),
            F.date_format("date", "EEEE").alias("day_of_week_name"),
            (F.dayofweek("date").isin(1, 7)).alias("is_weekend"),
            (((year % 4 == 0) & (year % 100 != 0)) | (year % 400 == 0)).alias("is_leap_year"),
        )
