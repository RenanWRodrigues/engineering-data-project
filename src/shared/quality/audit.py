from dataclasses import dataclass
from datetime import UTC, datetime
import json

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from shared.quality.report import DQReport

_AUDIT_SCHEMA = T.StructType(
    [
        T.StructField("batch_id", T.StringType(), True),
        T.StructField("domain", T.StringType(), True),
        T.StructField("run_at", T.StringType(), True),
        T.StructField("success", T.BooleanType(), True),
        T.StructField("records_written", T.LongType(), True),
        T.StructField("duration_seconds", T.DoubleType(), True),
        T.StructField("schema_valid", T.BooleanType(), True),
        T.StructField("total_rules", T.IntegerType(), True),
        T.StructField("passed_rules", T.IntegerType(), True),
        T.StructField("failed_rules", T.IntegerType(), True),
        T.StructField("critical_failures", T.IntegerType(), True),
        T.StructField("warning_failures", T.IntegerType(), True),
        T.StructField("report_json", T.StringType(), True),
        T.StructField("error", T.StringType(), True),
    ]
)


@dataclass(frozen=True)
class DQAuditEntry:
    batch_id: str
    domain: str
    run_at: str
    success: bool
    records_written: int
    duration_seconds: float
    schema_valid: bool
    total_rules: int
    passed_rules: int
    failed_rules: int
    critical_failures: int
    warning_failures: int
    report_json: str
    error: str | None


class DQAuditLog:
    """Persists DQ audit entries as append-only Delta records.

    Each Silver pipeline run (success or DQ-blocked failure) produces one row.
    Write failures are non-fatal — callers catch and log a warning.
    """

    def __init__(self, spark: SparkSession, audit_log_path: str) -> None:
        self._spark = spark
        self._path = audit_log_path

    def write(self, entry: DQAuditEntry) -> None:
        row = {
            "batch_id": entry.batch_id,
            "domain": entry.domain,
            "run_at": entry.run_at,
            "success": entry.success,
            "records_written": entry.records_written,
            "duration_seconds": entry.duration_seconds,
            "schema_valid": entry.schema_valid,
            "total_rules": entry.total_rules,
            "passed_rules": entry.passed_rules,
            "failed_rules": entry.failed_rules,
            "critical_failures": entry.critical_failures,
            "warning_failures": entry.warning_failures,
            "report_json": entry.report_json,
            "error": entry.error,
        }
        (
            self._spark.createDataFrame([row], schema=_AUDIT_SCHEMA)
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(self._path)
        )

    @staticmethod
    def build_entry(
        report: DQReport,
        batch_id: str,
        records_written: int,
        duration_seconds: float,
        success: bool,
        error: str | None = None,
    ) -> DQAuditEntry:
        return DQAuditEntry(
            batch_id=batch_id,
            domain=report.domain,
            run_at=datetime.now(tz=UTC).isoformat(),
            success=success,
            records_written=records_written,
            duration_seconds=round(duration_seconds, 3),
            schema_valid=report.schema.is_valid,
            total_rules=report.data_quality.total_rules,
            passed_rules=report.data_quality.passed_rules,
            failed_rules=report.data_quality.failed_rules,
            critical_failures=report.data_quality.critical_failures,
            warning_failures=report.data_quality.warning_failures,
            report_json=json.dumps(report.to_dict()),
            error=error,
        )
