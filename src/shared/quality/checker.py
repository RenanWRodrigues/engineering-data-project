from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
import structlog

from shared.quality.rules import DQResult, DQRule, DQSeverity


class DQCriticalFailure(Exception):
    """Raised when CRITICAL DQ rules exceed the allowed fail threshold.

    Propagating this exception blocks promotion to the next layer.
    The ``results`` attribute carries structured DQ metrics so callers
    can log or surface which rule(s) caused the block without re-running.
    """

    def __init__(self, message: str, results: list[DQResult] | None = None) -> None:
        super().__init__(message)
        self.results: list[DQResult] = results or []


class DQChecker:
    """Applies a set of DQRules to a DataFrame, tags records, and reports metrics.

    Flow:
    1. Tag each record with pass/fail per rule (intermediate columns).
    2. Compute aggregate metrics in a single Spark action.
    3. Raise DQCriticalFailure if any CRITICAL rule exceeds the threshold.
    4. Build output DataFrame with ``_dq_flags`` and ``_is_valid`` columns.
    """

    def __init__(
        self,
        domain: str,
        rules: list[DQRule],
        critical_fail_threshold: float = 0.5,
    ) -> None:
        self._domain = domain
        self._rules = rules
        self._threshold = critical_fail_threshold
        self._log = structlog.get_logger().bind(domain=domain, checker="DQChecker")

    def check(self, df: DataFrame) -> tuple[DataFrame, list[DQResult]]:
        """Apply all rules. Returns (flagged_df, results). Raises DQCriticalFailure if needed."""
        tagged = self._tag_records(df)
        metrics = self._collect_metrics(tagged)
        self._log_metrics(metrics)
        self._check_critical_thresholds(metrics)
        output = self._build_output(tagged)
        return output, metrics

    def _tag_records(self, df: DataFrame) -> DataFrame:
        tagged = df
        for rule in self._rules:
            is_failed = ~F.coalesce(F.expr(rule.column_expression), F.lit(False))
            tagged = tagged.withColumn(f"_dq_fail_{rule.name}", is_failed)
        return tagged

    def _collect_metrics(self, tagged: DataFrame) -> list[DQResult]:
        agg_exprs = [F.count("*").alias("total_count")]
        for rule in self._rules:
            agg_exprs.append(F.sum(F.col(f"_dq_fail_{rule.name}").cast(T.IntegerType())).alias(f"fail_{rule.name}"))

        row = tagged.agg(*agg_exprs).first()
        if row is None:
            return []

        total = row["total_count"]
        return [
            DQResult(
                rule_name=rule.name,
                dimension=rule.dimension,
                severity=rule.severity,
                total_count=total,
                passed_count=total - (row[f"fail_{rule.name}"] or 0),
                failed_count=row[f"fail_{rule.name}"] or 0,
            )
            for rule in self._rules
        ]

    def _check_critical_thresholds(self, results: list[DQResult]) -> None:
        for result in results:
            if result.severity != DQSeverity.CRITICAL:
                continue
            if result.fail_rate > self._threshold:
                raise DQCriticalFailure(
                    f"[{self._domain}] Rule '{result.rule_name}' failed "
                    f"{result.failed_count}/{result.total_count} records "
                    f"({result.fail_rate:.1%}) — threshold is {self._threshold:.1%}.",
                    results=results,
                )

    def _build_output(self, tagged: DataFrame) -> DataFrame:
        flag_exprs = [F.when(F.col(f"_dq_fail_{rule.name}"), F.lit(rule.name)) for rule in self._rules]
        dq_flags = F.array_compact(F.array(*flag_exprs))

        critical_fail_cols = [
            F.col(f"_dq_fail_{rule.name}") for rule in self._rules if rule.severity == DQSeverity.CRITICAL
        ]
        is_valid = ~_any(critical_fail_cols) if critical_fail_cols else F.lit(True)

        drop_cols = [f"_dq_fail_{rule.name}" for rule in self._rules]
        return tagged.withColumn("_dq_flags", dq_flags).withColumn("_is_valid", is_valid).drop(*drop_cols)

    def _log_metrics(self, results: list[DQResult]) -> None:
        for result in results:
            level = "warning" if result.fail_rate > 0 else "debug"
            getattr(self._log, level)(
                "dq_rule_result",
                rule=result.rule_name,
                severity=result.severity.value,
                passed=result.passed_count,
                failed=result.failed_count,
                fail_rate=f"{result.fail_rate:.1%}",
            )


def _any(cols: list) -> F.Column:
    result = cols[0]
    for col in cols[1:]:
        result = result | col
    return result
