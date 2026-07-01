from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class ReferentialResult:
    """Outcome of a referential integrity check.

    source_key     — column name that should match target_key
    target_table   — human-readable name of the target table/domain
    total_count    — number of rows in source with a non-null FK value
    orphan_count   — rows whose FK does not appear in target
    orphan_examples — a sample of orphan key values (for debugging)

    is_valid — False when any orphan exists.  The caller decides whether
               to fail hard or log a warning.
    """

    source_key: str
    target_table: str
    total_count: int
    orphan_count: int
    orphan_examples: tuple[str, ...]

    @property
    def is_valid(self) -> bool:
        return self.orphan_count == 0

    @property
    def orphan_rate(self) -> float:
        return self.orphan_count / self.total_count if self.total_count > 0 else 0.0


class ReferentialChecker:
    """Validates that every FK value in a source column exists in a target set.

    Pure-Python core (``check``) tests against an in-memory set — no Spark
    dependency, so it is fast and unit-testable.

    Spark adapter (``check_df``) materialises the target key set via a
    LEFT ANTI JOIN, which is the correct Spark idiom for FK validation:
    it returns only rows that do NOT match the target, without broadcasting
    the full target DataFrame unless it is small enough.

    NULL FK values are excluded from both total_count and orphan_count.
    Null FKs are handled separately by completeness DQ rules — mixing the
    two checks would conflate "missing FK" with "invalid FK".
    """

    _MAX_EXAMPLES = 5

    def check(
        self,
        source_keys: list[str | int],
        valid_keys: set[str | int],
        source_key: str,
        target_table: str,
    ) -> ReferentialResult:
        non_null = [k for k in source_keys if k is not None]
        orphans = [k for k in non_null if k not in valid_keys]
        return ReferentialResult(
            source_key=source_key,
            target_table=target_table,
            total_count=len(non_null),
            orphan_count=len(orphans),
            orphan_examples=tuple(str(k) for k in orphans[: self._MAX_EXAMPLES]),
        )

    def check_df(
        self,
        source_df: DataFrame,
        target_df: DataFrame,
        source_col: str,
        target_col: str,
        target_table: str,
    ) -> ReferentialResult:
        """Spark-based FK check using LEFT ANTI JOIN.

        Only non-null source rows are considered (NULL FK = completeness issue,
        not referential integrity).
        """
        source_non_null = source_df.filter(F.col(source_col).isNotNull())
        target_keys = target_df.select(F.col(target_col).alias("__target_key__")).distinct()

        orphan_df = source_non_null.join(
            target_keys,
            source_non_null[source_col] == target_keys["__target_key__"],
            how="left_anti",
        )

        total = source_non_null.count()
        orphans = orphan_df.select(F.col(source_col)).limit(self._MAX_EXAMPLES)
        orphan_rows = orphans.collect()

        return ReferentialResult(
            source_key=source_col,
            target_table=target_table,
            total_count=total,
            orphan_count=orphan_df.count(),
            orphan_examples=tuple(str(r[source_col]) for r in orphan_rows),
        )
