"""Unit tests for DQCriticalFailure — verifies the results contract.

These tests run without Spark and validate that the exception carries
structured DQ results so callers don't lose context after a DQ block.
"""

import pytest

from shared.quality.checker import DQCriticalFailure
from shared.quality.rules import DQDimension, DQResult, DQSeverity


def _make_result(
    rule_name: str = "order_id_not_null",
    failed: int = 10,
    total: int = 100,
    severity: DQSeverity = DQSeverity.CRITICAL,
) -> DQResult:
    return DQResult(
        rule_name=rule_name,
        dimension=DQDimension.COMPLETENESS,
        severity=severity,
        total_count=total,
        passed_count=total - failed,
        failed_count=failed,
    )


@pytest.mark.unit
def test_dq_critical_failure_when_no_results_then_empty_list() -> None:
    err = DQCriticalFailure("something failed")
    assert err.results == []


@pytest.mark.unit
def test_dq_critical_failure_when_results_provided_then_accessible() -> None:
    results = [_make_result("order_id_not_null", failed=5, total=10)]
    err = DQCriticalFailure("blocked", results=results)
    assert len(err.results) == 1
    assert err.results[0].rule_name == "order_id_not_null"


@pytest.mark.unit
def test_dq_critical_failure_message_is_preserved() -> None:
    message = "[orders] Rule 'order_id_not_null' failed 50/100 (50.0%) — threshold is 30.0%."
    err = DQCriticalFailure(message, results=[_make_result()])
    assert str(err) == message


@pytest.mark.unit
def test_dq_critical_failure_results_includes_non_critical_rules() -> None:
    results = [
        _make_result("order_id_not_null", failed=5, severity=DQSeverity.CRITICAL),
        _make_result("amount_warning", failed=2, severity=DQSeverity.WARNING),
    ]
    err = DQCriticalFailure("blocked", results=results)
    rule_names = {r.rule_name for r in err.results}
    assert "order_id_not_null" in rule_names
    assert "amount_warning" in rule_names


@pytest.mark.unit
def test_dq_critical_failure_failed_count_preserved_in_results() -> None:
    results = [_make_result(failed=42, total=100)]
    err = DQCriticalFailure("blocked", results=results)
    assert err.results[0].failed_count == 42
    assert err.results[0].fail_rate == pytest.approx(0.42)


@pytest.mark.unit
def test_dq_critical_failure_is_exception_subclass() -> None:
    err = DQCriticalFailure("blocked")
    assert isinstance(err, Exception)


@pytest.mark.unit
def test_dq_critical_failure_can_be_raised_and_caught_with_results() -> None:
    results = [_make_result(failed=10, total=20)]

    with pytest.raises(DQCriticalFailure) as exc_info:
        raise DQCriticalFailure("blocked", results=results)

    assert exc_info.value.results[0].fail_rate == pytest.approx(0.5)
