from abc import ABC, abstractmethod

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

_HASH_SEPARATOR = "|"
_HASH_BITS = 256


class BronzeTransformer(ABC):
    """Contract for all Bronze layer transformers.

    Subclasses implement ``_transform()`` to map raw fields to Bronze schema.
    The base class adds standard metadata (hash, timestamps, batch tracking).

    Responsibilities:
    - Read raw data (NDJSON with explicit schema)
    - Rename / cast / flatten columns
    - Add metadata columns (_row_hash, _bronze_ingested_at, _batch_id, _source)
    - No business rules, no cleaning, no quality checks
    """

    @property
    @abstractmethod
    def domain(self) -> str:
        """Domain name used as subdirectory in the Bronze layer (e.g. ``products``)."""

    @property
    @abstractmethod
    def source(self) -> str:
        """Source system name (e.g. ``fakestoreapi``)."""

    @property
    @abstractmethod
    def merge_key(self) -> str:
        """Column used as MERGE condition key for idempotent upserts."""

    @property
    @abstractmethod
    def partition_columns(self) -> list[str]:
        """Columns used to partition the Bronze Delta table."""

    @property
    @abstractmethod
    def hash_columns(self) -> list[str]:
        """Business columns included in the row hash (excludes metadata)."""

    @property
    @abstractmethod
    def raw_schema(self) -> T.StructType:
        """Schema for reading raw NDJSON files from the Raw Layer."""

    @abstractmethod
    def _transform(self, df: DataFrame) -> DataFrame:
        """Apply domain-specific mapping from raw schema to Bronze schema."""

    def transform(self, df: DataFrame, batch_id: str) -> DataFrame:
        """Full Bronze pipeline: map fields → add metadata. Pure function."""
        mapped = self._transform(df)
        return self._add_metadata(mapped, batch_id)

    def _add_metadata(self, df: DataFrame, batch_id: str) -> DataFrame:
        row_hash = _compute_hash(df, self.hash_columns)
        return (
            df.withColumn("_row_hash", row_hash)
            .withColumn("_bronze_ingested_at", F.current_timestamp())
            .withColumn("_ingestion_date", F.current_date())
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_source", F.lit(self.source))
        )


def _compute_hash(df: DataFrame, columns: list[str]) -> F.Column:
    """SHA-256 of concatenated column values — stable identifier for deduplication."""
    coalesced = [F.coalesce(F.col(c).cast(T.StringType()), F.lit("")) for c in columns]
    return F.sha2(F.concat_ws(_HASH_SEPARATOR, *coalesced), _HASH_BITS)
