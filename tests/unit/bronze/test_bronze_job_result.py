"""Unit tests for BronzeJobResult dataclass.

Tests guard the result contract: callers pattern-match on success/error to
decide whether to continue the pipeline. Breaking the dataclass shape breaks
all downstream orchestrators.
"""

import pytest

from bronze.job import BronzeJobResult


@pytest.mark.unit
class TestBronzeJobResultConstruction:
    def test_success_result_has_no_error(self) -> None:
        result = BronzeJobResult(domain="orders", records_written=50, success=True)
        assert result.error is None

    def test_failure_result_captures_error_message(self) -> None:
        result = BronzeJobResult(
            domain="products",
            records_written=0,
            success=False,
            error="Connection timeout",
        )
        assert result.error == "Connection timeout"
        assert result.success is False

    def test_result_is_immutable(self) -> None:
        result = BronzeJobResult(domain="orders", records_written=10, success=True)
        with pytest.raises((AttributeError, TypeError)):
            result.domain = "products"  # type: ignore[misc]

    def test_records_written_is_zero_on_failure(self) -> None:
        result = BronzeJobResult(domain="orders", records_written=0, success=False, error="err")
        assert result.records_written == 0

    def test_domain_preserved(self) -> None:
        result = BronzeJobResult(domain="payments", records_written=5, success=True)
        assert result.domain == "payments"
