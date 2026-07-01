from abc import ABC, abstractmethod

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SCD2_END_DATE = "9999-12-31"


class GoldTransformer(ABC):
    """Contract for all Gold layer transformers.

    Gold transformers only read from Silver (filtering ``_is_valid = true``).
    They never access Bronze or Raw layers directly.

    Responsibilities:
    - Build Star Schema artifacts: facts, SCD2 dimensions, aggregations
    - Assign surrogate keys
    - Add Gold metadata (_gold_created_at)
    - No data cleaning — Silver guarantees clean, valid records
    """

    @property
    @abstractmethod
    def output_table(self) -> str:
        """Output table name (e.g. ``fact_orders``, ``dim_customers``)."""

    @property
    @abstractmethod
    def merge_key(self) -> str:
        """Column used as MERGE condition key when writing to Gold Delta."""

    @property
    @abstractmethod
    def partition_columns(self) -> list[str]:
        """Columns used to partition the Gold Delta table."""

    @abstractmethod
    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        """Build the Gold artifact from one or more Silver DataFrames."""

    def _add_metadata(self, df: DataFrame) -> DataFrame:
        return df.withColumn("_gold_created_at", F.current_timestamp())

    def _valid_only(self, df: DataFrame) -> DataFrame:
        """Filter Silver records to those that passed all CRITICAL DQ rules."""
        return df.filter(F.col("_is_valid").isTrue())


class Scd2GoldTransformer(GoldTransformer, ABC):
    """Contract for Gold transformers that apply SCD Type 2 logic.

    Subclasses must declare the natural key used to match existing dimension
    records and the columns whose changes trigger a new SCD2 version row.
    GoldJob uses isinstance(transformer, Scd2GoldTransformer) to route writes
    to upsert_scd2 — no getattr or string introspection required.
    """

    @property
    @abstractmethod
    def natural_key(self) -> str:
        """Business key column used to match existing dimension records."""

    @property
    @abstractmethod
    def scd2_change_columns(self) -> list[str]:
        """Columns whose changes trigger a new SCD2 version row."""


class AggGoldTransformer(GoldTransformer, ABC):
    """Marker contract for Gold aggregation transformers.

    Aggregations are written via overwrite_partition (idempotent per partition),
    not MERGE. GoldJob uses isinstance(transformer, AggGoldTransformer) to route
    writes to overwrite_partition using the transformer's partition_columns.
    """
