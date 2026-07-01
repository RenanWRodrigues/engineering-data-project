from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from shared.quality.checker import DQChecker
from shared.quality.rules import DQResult, DQRule

_DQ_TIMESTAMP = "_silver_processed_at"
_DQ_DATE = "_silver_date"


class SilverTransformer(ABC):
    """Contract for all Silver layer transformers.

    Subclasses implement ``_clean_and_standardize()`` and declare ``dq_rules``.
    The base class handles deduplication (by row_hash + natural_key) and DQ.

    Responsibilities:
    - Read from Bronze Delta
    - Clean nulls, trim whitespace, standardize formats
    - Normalize derived fields (e.g. full_name = first_name + last_name)
    - Deduplicate using the natural key (keep latest by _bronze_ingested_at)
    - Apply Data Quality checks with blocking logic for CRITICAL failures
    - Add Silver metadata (_silver_processed_at, _is_valid, _dq_flags)
    """

    @property
    @abstractmethod
    def domain(self) -> str:
        """Domain name (must match Bronze domain name)."""

    @property
    @abstractmethod
    def natural_key(self) -> str:
        """Business key column used for deduplication."""

    @property
    @abstractmethod
    def merge_key(self) -> str:
        """Column used as MERGE condition key when writing to Silver Delta."""

    @property
    @abstractmethod
    def partition_columns(self) -> list[str]:
        """Columns used to partition the Silver Delta table."""

    @property
    @abstractmethod
    def dq_rules(self) -> list[DQRule]:
        """Data Quality rules applied before writing to Silver."""

    @abstractmethod
    def _clean_and_standardize(self, df: DataFrame) -> DataFrame:
        """Apply domain-specific cleaning, standardization and normalization."""

    def transform(
        self,
        df: DataFrame,
        critical_fail_threshold: float = 0.5,
    ) -> tuple[DataFrame, list[DQResult]]:
        """Full Silver pipeline: clean → deduplicate → DQ → add metadata.

        Raises DQCriticalFailure if CRITICAL rules exceed the threshold.
        """
        cleaned = self._clean_and_standardize(df)
        deduped = self._deduplicate(cleaned)
        # deduped is used twice: once in DQChecker._collect_metrics (Spark action)
        # and once when the caller materializes the returned silver_df. The Window
        # function deduplication is the most expensive step — persist avoids recomputing it.
        deduped.persist()
        checker = DQChecker(
            domain=self.domain,
            rules=self.dq_rules,
            critical_fail_threshold=critical_fail_threshold,
        )
        checked, results = checker.check(deduped)
        return self._add_metadata(checked), results

    def _deduplicate(self, df: DataFrame) -> DataFrame:
        """Keep one record per natural key — the latest by _bronze_ingested_at."""
        window = Window.partitionBy(self.natural_key).orderBy(F.col("_bronze_ingested_at").desc())
        return df.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")

    def _add_metadata(self, df: DataFrame) -> DataFrame:
        return df.withColumn(_DQ_TIMESTAMP, F.current_timestamp()).withColumn(_DQ_DATE, F.current_date())
