"""Unit tests for SilverJobResult dataclass.

The SilverJobResult contract is richer than BronzeJobResult — it carries DQ
results even on failure (via DQCriticalFailure.results). These tests ensure
the caller can always access dq_results without None-checking.
"""

import pytest

from shared.quality.rules import DQDimension, DQResult, DQSeverity
from silver.job import SilverJobResult


def _make_dq_result(rule_name: str, failed: int = 0, total: int = 100) -> DQResult:
    return DQResult(
        rule_name=rule_name,
        dimension=DQDimension.COMPLETENESS,
        severity=DQSeverity.CRITICAL,
        total_count=total,
        passed_count=total - failed,
        failed_count=failed,
    )


@pytest.mark.unit
class TestSilverJobResultConstruction:
    def test_success_result_has_dq_results(self) -> None:
        dq = [_make_dq_result("order_id_not_null")]
        result = SilverJobResult(domain="orders", records_written=80, success=True, dq_results=dq)
        assert len(result.dq_results) == 1
        assert result.error is None

    def test_failure_result_carries_dq_results(self) -> None:
        dq = [_make_dq_result("order_id_not_null", failed=60)]
        result = SilverJobResult(
            domain="orders",
            records_written=0,
            success=False,
            dq_results=dq,
            error="CRITICAL DQ rule exceeded threshold",
        )
        assert result.success is False
        assert len(result.dq_results) == 1
        assert result.dq_results[0].failed_count == 60

    def test_dq_results_is_empty_list_by_default_on_unexpected_error(self) -> None:
        result = SilverJobResult(
            domain="customers",
            records_written=0,
            success=False,
            dq_results=[],
            error="Unexpected NullPointerException",
        )
        assert result.dq_results == []

    def test_result_is_immutable(self) -> None:
        result = SilverJobResult(domain="orders", records_written=10, success=True, dq_results=[])
        with pytest.raises((AttributeError, TypeError)):
            result.domain = "products"  # type: ignore[misc]

    def test_records_written_is_positive_on_success(self) -> None:
        result = SilverJobResult(domain="products", records_written=42, success=True, dq_results=[])
        assert result.records_written == 42

    def test_domain_preserved(self) -> None:
        result = SilverJobResult(domain="payments", records_written=0, success=True, dq_results=[])
        assert result.domain == "payments"
