"""
DQ Report Generator Unit Tests
================================

DQReportGenerator assembles a DQReport from the outputs of individual
quality checkers.  It is a pure-Python aggregator — no Spark dependency.

The report is the single artifact that a data consumer or data platform
tool can inspect to understand:
  1. Whether the schema matches the contract (schema section)
  2. How many records passed / failed each DQ rule (data_quality section)
  3. Whether FKs resolve to known dimension values (referential_integrity section)
  4. An overall is_valid flag that gates layer promotion

Tests validate correctness of aggregation logic and JSON serializability.
"""

import json

import pytest

from shared.quality.referential_checker import ReferentialResult
from shared.quality.report import DQReportGenerator
from shared.quality.schema_validator import FieldIssue, FieldIssueKind, SchemaValidationResult

# ── Helpers ──────────────────────────────────────────────────────────────────


def _valid_schema() -> SchemaValidationResult:
    return SchemaValidationResult(is_valid=True, issues=())


def _invalid_schema() -> SchemaValidationResult:
    return SchemaValidationResult(
        is_valid=False,
        issues=(FieldIssue("order_id", FieldIssueKind.MISSING_FIELD, expected_type="bigint"),),
    )


def _clean_ri() -> ReferentialResult:
    return ReferentialResult(
        source_key="customer_id",
        target_table="customers",
        total_count=100,
        orphan_count=0,
        orphan_examples=(),
    )


def _orphan_ri() -> ReferentialResult:
    return ReferentialResult(
        source_key="product_id",
        target_table="products",
        total_count=50,
        orphan_count=5,
        orphan_examples=("99", "100"),
    )


# ── Tests ────────────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_report_is_valid_when_all_checks_pass(perfect_dq_result):
    """is_valid = True only when schema, DQ rules, and RI all pass."""
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[perfect_dq_result],
        referential_results=[_clean_ri()],
    )

    assert report.is_valid is True


@pytest.mark.unit
def test_report_invalid_when_schema_fails(perfect_dq_result):
    """is_valid = False when schema has missing or mismatched fields.

    WHY: a broken schema means downstream SQL will either crash or silently
    compute wrong results.  Even perfect DQ rule results cannot compensate
    for a structurally invalid DataFrame.
    """
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_invalid_schema(),
        dq_results=[perfect_dq_result],
        referential_results=[_clean_ri()],
    )

    assert report.is_valid is False
    assert report.schema.missing_fields == 1


@pytest.mark.unit
def test_report_invalid_when_critical_dq_rule_fails(failing_critical_result):
    """is_valid = False when any CRITICAL DQ rule has failures.

    WHY: CRITICAL rules enforce data invariants that break downstream
    computations (e.g. order_id IS NOT NULL — a NULL order_id cannot be
    aggregated or joined).  Even a single failure must block promotion.
    """
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[failing_critical_result],
    )

    assert report.is_valid is False
    assert report.data_quality.critical_failures == 1


@pytest.mark.unit
def test_report_valid_when_only_warning_rules_fail(failing_warning_result):
    """is_valid = True when only WARNING rules fail (not CRITICAL).

    WHY: WARNING rules catch data quality issues that should be monitored
    but that do not block the pipeline.  For example, a customer email that
    does not match the regex pattern is flagged but the order is still usable
    for revenue analysis.
    """
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[failing_warning_result],
    )

    assert report.is_valid is True
    assert report.data_quality.warning_failures == 1
    assert report.data_quality.critical_failures == 0


@pytest.mark.unit
def test_report_invalid_when_referential_integrity_fails(perfect_dq_result):
    """is_valid = False when any FK check returns orphans.

    WHY: orphan fact rows (FK not in dim table) appear as NULL in GROUP BY,
    silently removing revenue from category/customer reports.
    """
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[perfect_dq_result],
        referential_results=[_orphan_ri()],
    )

    assert report.is_valid is False
    ri_summary = report.referential_integrity[0]
    assert ri_summary.orphan_count == 5
    assert ri_summary.is_valid is False


@pytest.mark.unit
def test_report_dq_section_counts_rules_correctly(perfect_dq_result, failing_warning_result):
    """DQ section aggregates total/passed/failed rule counts."""
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[perfect_dq_result, failing_warning_result],
    )

    dq = report.data_quality
    assert dq.total_rules == 2
    assert dq.passed_rules == 1
    assert dq.failed_rules == 1


@pytest.mark.unit
def test_report_to_dict_is_json_serializable(perfect_dq_result):
    """DQReport.to_dict() produces a dict that json.dumps can serialize.

    WHY: reports are stored as metadata files alongside Delta tables.
    They must be JSON-serializable without custom encoders.
    """
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[perfect_dq_result],
        referential_results=[_clean_ri()],
    )

    as_dict = report.to_dict()
    serialized = json.dumps(as_dict)
    parsed = json.loads(serialized)

    assert parsed["domain"] == "orders"
    assert "schema" in parsed
    assert "data_quality" in parsed
    assert "referential_integrity" in parsed


@pytest.mark.unit
def test_report_rule_summary_has_correct_rates(failing_critical_result):
    """Each DQRuleSummary has fail_rate and pass_rate rounded to 4 decimal places."""
    report = DQReportGenerator().generate(
        domain="orders",
        schema_result=_valid_schema(),
        dq_results=[failing_critical_result],
    )

    rule_summary = report.data_quality.rules[0]
    assert rule_summary.fail_rate == pytest.approx(0.10, abs=1e-4)
    assert rule_summary.pass_rate == pytest.approx(0.90, abs=1e-4)
    assert rule_summary.severity == "CRITICAL"
    assert rule_summary.dimension == "completeness"
