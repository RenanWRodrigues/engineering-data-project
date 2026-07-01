from dataclasses import dataclass
import time

from pyspark.sql import DataFrame, SparkSession
import structlog

from shared.delta.repository import DeltaRepository
from shared.quality.audit import DQAuditLog
from shared.quality.checker import DQCriticalFailure
from shared.quality.report import DQReport, DQReportGenerator
from shared.quality.rules import DQResult
from shared.quality.schema_validator import SchemaValidationResult
from silver.base import SilverTransformer


@dataclass(frozen=True)
class SilverJobResult:
    domain: str
    records_written: int
    success: bool
    dq_results: list[DQResult]
    dq_report: DQReport | None = None
    duration_seconds: float = 0.0
    error: str | None = None


class SilverJob:
    """Reads from Bronze Delta, applies Silver transformations, writes to Silver Delta.

    If a CRITICAL DQ rule exceeds the allowed threshold, the domain is NOT promoted —
    the Silver table remains unchanged and an error is returned.

    A DQ audit report is generated for every run (success or DQ-blocked) and persisted
    to silver.dq_audit_log when ``dq_audit_log_path`` is provided.
    """

    def __init__(
        self,
        spark: SparkSession,
        repository: DeltaRepository,
        bronze_layer_path: str,
        silver_layer_path: str,
        dq_critical_fail_threshold: float = 0.5,
        dq_audit_log_path: str | None = None,
    ) -> None:
        self._spark = spark
        self._repository = repository
        self._bronze_path = bronze_layer_path
        self._silver_path = silver_layer_path
        self._dq_threshold = dq_critical_fail_threshold
        self._audit_log = DQAuditLog(spark, dq_audit_log_path) if dq_audit_log_path else None
        self._log = structlog.get_logger().bind(job="SilverJob")

    def run(self, transformer: SilverTransformer) -> SilverJobResult:
        """Execute Silver pipeline for one domain. Returns result without raising."""
        start = time.perf_counter()
        self._log.info("silver_started", domain=transformer.domain)
        batch_id = "unknown"

        try:
            bronze_df = self._spark.read.format("delta").load(f"{self._bronze_path}/{transformer.domain}")
            batch_id = self._resolve_batch_id(bronze_df)

            silver_df, dq_results = transformer.transform(
                bronze_df,
                critical_fail_threshold=self._dq_threshold,
            )

            silver_df.cache()
            try:
                table_path = f"{self._silver_path}/{transformer.domain}"
                self._repository.upsert(
                    df=silver_df,
                    table_path=table_path,
                    merge_key=transformer.merge_key,
                    partition_by=transformer.partition_columns,
                )
                count = silver_df.count()
            finally:
                silver_df.unpersist()

            duration = time.perf_counter() - start
            report = self._generate_report(transformer.domain, dq_results)
            self._persist_audit(report, batch_id, count, duration, success=True)

            self._log.info(
                "silver_completed",
                domain=transformer.domain,
                records=count,
                batch_id=batch_id,
                duration_seconds=round(duration, 3),
            )
            return SilverJobResult(
                domain=transformer.domain,
                records_written=count,
                success=True,
                dq_results=dq_results,
                dq_report=report,
                duration_seconds=round(duration, 3),
            )

        except DQCriticalFailure as err:
            duration = time.perf_counter() - start
            report = self._generate_report(transformer.domain, err.results)
            self._persist_audit(report, batch_id, 0, duration, success=False, error=str(err))

            self._log.error(
                "silver_blocked_by_dq",
                domain=transformer.domain,
                error=str(err),
                batch_id=batch_id,
                failed_rules=[r.rule_name for r in err.results if r.failed_count > 0],
                duration_seconds=round(duration, 3),
            )
            return SilverJobResult(
                domain=transformer.domain,
                records_written=0,
                success=False,
                dq_results=err.results,
                dq_report=report,
                duration_seconds=round(duration, 3),
                error=str(err),
            )

        except Exception as err:
            duration = time.perf_counter() - start
            self._log.error(
                "silver_failed",
                domain=transformer.domain,
                error=str(err),
                duration_seconds=round(duration, 3),
            )
            return SilverJobResult(
                domain=transformer.domain,
                records_written=0,
                success=False,
                dq_results=[],
                duration_seconds=round(duration, 3),
                error=str(err),
            )

    def _resolve_batch_id(self, df: DataFrame) -> str:
        rows = df.select("_batch_id").limit(1).collect()
        if not rows:
            return "unknown"
        raw_batch_id = rows[0]["_batch_id"]
        return str(raw_batch_id) if raw_batch_id is not None else "unknown"

    def _generate_report(self, domain: str, dq_results: list[DQResult]) -> DQReport:
        schema_result = SchemaValidationResult(is_valid=True, issues=())
        return DQReportGenerator().generate(
            domain=domain,
            schema_result=schema_result,
            dq_results=dq_results,
        )

    def _persist_audit(
        self,
        report: DQReport,
        batch_id: str,
        records_written: int,
        duration: float,
        success: bool,
        error: str | None = None,
    ) -> None:
        if self._audit_log is None:
            return
        try:
            entry = DQAuditLog.build_entry(
                report=report,
                batch_id=batch_id,
                records_written=records_written,
                duration_seconds=duration,
                success=success,
                error=error,
            )
            self._audit_log.write(entry)
        except Exception as audit_err:
            self._log.warning("audit_log_write_failed", error=str(audit_err))
