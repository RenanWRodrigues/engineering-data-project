"""
DQ Rule and DQResult Unit Tests
================================

These tests verify the pure-Python data structures used throughout the
quality framework.  No Spark is required — this suite covers:

  DQRule    — immutable rule definition with name, dimension, severity
  DQResult  — metrics computed by DQChecker; fail_rate / pass_rate properties
  DQSeverity / DQDimension — enumeration values

DQRule.column_expression is a Spark SQL string; its correctness is verified
in integration tests (test_dq_checker.py) where a SparkSession evaluates it.
"""

import pytest

from shared.quality.rules import DQDimension, DQResult, DQSeverity


@pytest.mark.unit
def test_dq_rule_is_immutable(critical_rule):
    """DQRule is a frozen dataclass — no attribute mutation allowed.

    WHY: rules are defined at module level and shared across jobs.
    Mutable rules would allow one job to accidentally modify another's behavior.
    """
    with pytest.raises((AttributeError, TypeError)):
        critical_rule.name = "modified"  # type: ignore[misc]


@pytest.mark.unit
def test_dq_result_fail_rate_zero_when_all_pass(perfect_dq_result):
    """fail_rate == 0.0 when every record passes the rule."""
    assert perfect_dq_result.fail_rate == pytest.approx(0.0)
    assert perfect_dq_result.pass_rate == pytest.approx(1.0)


@pytest.mark.unit
def test_dq_result_fail_rate_correct_on_partial_failure(failing_critical_result):
    """fail_rate = failed / total — the inverse of pass_rate."""
    assert failing_critical_result.fail_rate == pytest.approx(0.10)
    assert failing_critical_result.pass_rate == pytest.approx(0.90)


@pytest.mark.unit
def test_dq_result_fail_rate_is_zero_on_empty_dataset():
    """fail_rate returns 0.0 (not ZeroDivisionError) when total_count == 0.

    WHY: empty DataFrames can appear in dev/staging pipelines when the source
    API returns no records.  The checker must not crash; it should report
    a clean 0% failure rate.
    """
    result = DQResult(
        rule_name="order_id_not_null",
        dimension=DQDimension.COMPLETENESS,
        severity=DQSeverity.CRITICAL,
        total_count=0,
        passed_count=0,
        failed_count=0,
    )
    assert result.fail_rate == pytest.approx(0.0)


@pytest.mark.unit
def test_dq_severity_values_are_strings():
    """DQSeverity enum values are plain strings for logging and JSON output."""
    assert DQSeverity.CRITICAL.value == "CRITICAL"
    assert DQSeverity.WARNING.value == "WARNING"
    assert DQSeverity.INFO.value == "INFO"


@pytest.mark.unit
def test_dq_dimension_values_are_lowercase_strings():
    """DQDimension enum values are lowercase for consistent report formatting."""
    assert DQDimension.COMPLETENESS.value == "completeness"
    assert DQDimension.UNIQUENESS.value == "uniqueness"
    assert DQDimension.VALIDITY.value == "validity"
    assert DQDimension.CONSISTENCY.value == "consistency"
    assert DQDimension.TIMELINESS.value == "timeliness"
