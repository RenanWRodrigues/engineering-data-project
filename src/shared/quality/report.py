from dataclasses import asdict, dataclass

from shared.quality.referential_checker import ReferentialResult
from shared.quality.rules import DQResult, DQSeverity
from shared.quality.schema_validator import SchemaValidationResult


@dataclass
class DQRuleSummary:
    rule_name: str
    dimension: str
    severity: str
    total_records: int
    passed: int
    failed: int
    fail_rate: float
    pass_rate: float


@dataclass
class DQReportSection:
    total_rules: int
    passed_rules: int
    failed_rules: int
    critical_failures: int
    warning_failures: int
    rules: list[DQRuleSummary]


@dataclass
class SchemaSummary:
    is_valid: bool
    missing_fields: int
    type_mismatches: int
    extra_fields: int
    issues: list[dict[str, str | None]]


@dataclass
class ReferentialSummary:
    source_key: str
    target_table: str
    total_count: int
    orphan_count: int
    orphan_rate: float
    is_valid: bool
    orphan_examples: list[str]


@dataclass
class DQReport:
    """Aggregated quality report for one pipeline run.

    Combines schema validation, DQ rule metrics, and referential
    integrity into a single document that can be serialized to JSON
    and stored alongside the Delta table metadata.
    """

    domain: str
    schema: SchemaSummary
    data_quality: DQReportSection
    referential_integrity: list[ReferentialSummary]

    @property
    def is_valid(self) -> bool:
        return (
            self.schema.is_valid
            and self.data_quality.critical_failures == 0
            and all(r.is_valid for r in self.referential_integrity)
        )

    def to_dict(self) -> dict:
        return asdict(self)


class DQReportGenerator:
    """Assembles a DQReport from individual checker results.

    All inputs are plain Python objects (no Spark dependency) —
    callers run the Spark operations first, then pass the results here.

    Usage:
        schema_result = SchemaValidator().validate(df.schema, EXPECTED_SCHEMA)
        dq_result_df, dq_results = DQChecker("orders", rules).check(df)
        ri_result = ReferentialChecker().check_df(df, customers_df, "customer_id", "id", "customers")

        report = DQReportGenerator().generate(
            domain="orders",
            schema_result=schema_result,
            dq_results=dq_results,
            referential_results=[ri_result],
        )
    """

    def generate(
        self,
        domain: str,
        schema_result: SchemaValidationResult,
        dq_results: list[DQResult],
        referential_results: list[ReferentialResult] | None = None,
    ) -> DQReport:
        return DQReport(
            domain=domain,
            schema=self._build_schema_summary(schema_result),
            data_quality=self._build_dq_section(dq_results),
            referential_integrity=self._build_ri_section(referential_results or []),
        )

    def _build_schema_summary(self, result: SchemaValidationResult) -> SchemaSummary:
        return SchemaSummary(
            is_valid=result.is_valid,
            missing_fields=len(result.missing_fields),
            type_mismatches=len(result.type_mismatches),
            extra_fields=len(result.extra_fields),
            issues=[
                {
                    "field": i.field_name,
                    "kind": i.kind.value,
                    "expected_type": i.expected_type,
                    "actual_type": i.actual_type,
                }
                for i in result.issues
            ],
        )

    def _build_dq_section(self, results: list[DQResult]) -> DQReportSection:
        rules = [
            DQRuleSummary(
                rule_name=r.rule_name,
                dimension=r.dimension.value,
                severity=r.severity.value,
                total_records=r.total_count,
                passed=r.passed_count,
                failed=r.failed_count,
                fail_rate=round(r.fail_rate, 4),
                pass_rate=round(r.pass_rate, 4),
            )
            for r in results
        ]
        critical_failures = sum(1 for r in results if r.severity == DQSeverity.CRITICAL and r.failed_count > 0)
        warning_failures = sum(1 for r in results if r.severity == DQSeverity.WARNING and r.failed_count > 0)
        return DQReportSection(
            total_rules=len(results),
            passed_rules=sum(1 for r in results if r.failed_count == 0),
            failed_rules=sum(1 for r in results if r.failed_count > 0),
            critical_failures=critical_failures,
            warning_failures=warning_failures,
            rules=rules,
        )

    def _build_ri_section(self, results: list[ReferentialResult]) -> list[ReferentialSummary]:
        return [
            ReferentialSummary(
                source_key=r.source_key,
                target_table=r.target_table,
                total_count=r.total_count,
                orphan_count=r.orphan_count,
                orphan_rate=round(r.orphan_rate, 4),
                is_valid=r.is_valid,
                orphan_examples=list(r.orphan_examples),
            )
            for r in results
        ]
