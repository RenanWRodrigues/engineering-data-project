"""Unit tests for Settings — validates field defaults, constraints and env override."""

from pydantic import ValidationError
import pytest

from shared.config.settings import Settings


@pytest.mark.unit
def test_settings_defaults_are_valid() -> None:
    s = Settings()
    assert s.http_timeout == 30
    assert s.http_max_retries == 3
    assert s.dq_critical_fail_threshold == 0.5
    assert s.log_level == "INFO"
    assert s.log_format == "json"


@pytest.mark.unit
def test_settings_log_level_accepts_valid_values() -> None:
    for level in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        s = Settings(log_level=level)
        assert s.log_level == level


@pytest.mark.unit
def test_settings_log_level_rejects_invalid_value() -> None:
    with pytest.raises(ValidationError):
        Settings(log_level="VERBOSE")


@pytest.mark.unit
def test_settings_log_format_accepts_json_and_console() -> None:
    assert Settings(log_format="json").log_format == "json"
    assert Settings(log_format="console").log_format == "console"


@pytest.mark.unit
def test_settings_log_format_rejects_invalid_value() -> None:
    with pytest.raises(ValidationError):
        Settings(log_format="xml")


@pytest.mark.unit
def test_settings_http_timeout_minimum_boundary() -> None:
    s = Settings(http_timeout=1)
    assert s.http_timeout == 1


@pytest.mark.unit
def test_settings_http_timeout_rejects_below_minimum() -> None:
    with pytest.raises(ValidationError):
        Settings(http_timeout=0)


@pytest.mark.unit
def test_settings_dq_threshold_boundary_values() -> None:
    assert Settings(dq_critical_fail_threshold=0.0).dq_critical_fail_threshold == 0.0
    assert Settings(dq_critical_fail_threshold=1.0).dq_critical_fail_threshold == 1.0


@pytest.mark.unit
def test_settings_dq_threshold_rejects_above_one() -> None:
    with pytest.raises(ValidationError):
        Settings(dq_critical_fail_threshold=1.1)


@pytest.mark.unit
def test_settings_layer_paths_have_defaults() -> None:
    s = Settings()
    assert s.raw_layer_path == "data/raw"
    assert s.bronze_layer_path == "data/bronze"
    assert s.silver_layer_path == "data/silver"
    assert s.gold_layer_path == "data/gold"
