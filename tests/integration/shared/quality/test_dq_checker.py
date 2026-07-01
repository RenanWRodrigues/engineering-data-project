"""
DQChecker Integration Tests
============================

DQChecker applies DQRules to a Spark DataFrame.  These tests run against a
local SparkSession and exercise the full Spark code path.

All DataFrames are created via spark.sql("SELECT ... UNION ALL ...") instead
of spark.createDataFrame([...]) to avoid the Python-to-JVM data transfer path
which requires winutils.exe on Windows.

Validations covered:

1. NULL detection (COMPLETENESS)
   - Rows with NULL primary keys are flagged; _is_valid = False for CRITICAL

2. Invalid value detection (VALIDITY)
   - Rows with negative amounts flagged by WARNING rule
   - _is_valid stays True when only WARNING rules fire

3. CRITICAL threshold breach
   - When fail_rate > threshold, DQCriticalFailure is raised
   - This blocks layer promotion

4. Output DataFrame structure
   - _dq_flags: array<string> of triggered rule names (compact, no nulls)
   - _is_valid: False only for CRITICAL failures
   - _dq_fail_* temporary columns are removed
"""

from pyspark.sql import functions as F
import pytest

from shared.quality.checker import DQChecker, DQCriticalFailure
from shared.quality.rules import DQDimension, DQRule, DQSeverity


@pytest.mark.integration
def test_valid_data_produces_zero_failures(spark, valid_orders_df, order_critical_rules):
    """Clean data — all rules pass, no records flagged."""
    result_df, metrics = DQChecker("orders", order_critical_rules).check(valid_orders_df)

    assert all(m.failed_count == 0 for m in metrics)
    assert result_df.filter(~F.col("_is_valid")).count() == 0
    assert result_df.count() == 3


@pytest.mark.integration
def test_null_order_id_flagged_as_critical(spark, orders_with_nulls_df, order_critical_rules):
    """NULL order_id triggers the CRITICAL completeness rule.

    _is_valid = False for 2 rows; _dq_flags contains 'order_id_not_null'.
    """
    result_df, metrics = DQChecker("orders", order_critical_rules, critical_fail_threshold=0.9).check(
        orders_with_nulls_df
    )

    metric = next(m for m in metrics if m.rule_name == "order_id_not_null")
    assert metric.failed_count == 2

    invalid_count = result_df.filter(~F.col("_is_valid")).count()
    assert invalid_count == 2

    flagged = result_df.filter(F.array_contains(F.col("_dq_flags"), "order_id_not_null"))
    assert flagged.count() == 2


@pytest.mark.integration
def test_negative_amount_triggers_warning_only(spark, orders_with_invalid_amount_df, amount_warning_rule):
    """Negative total_amount fires WARNING rule.

    _is_valid stays True — only CRITICAL rules make records invalid.
    """
    result_df, metrics = DQChecker("orders", [amount_warning_rule]).check(orders_with_invalid_amount_df)

    metric = metrics[0]
    assert metric.failed_count == 2
    assert metric.severity == DQSeverity.WARNING
    assert result_df.filter(~F.col("_is_valid")).count() == 0


@pytest.mark.integration
def test_critical_threshold_breach_raises_exception(spark, orders_with_nulls_df):
    """When CRITICAL fail rate > 0.5 (default), DQCriticalFailure is raised.

    2/3 = 66% null order_ids exceeds 50% threshold → exception raised.
    """
    critical_rule = DQRule(
        name="order_id_not_null",
        description="Order ID must not be null",
        dimension=DQDimension.COMPLETENESS,
        severity=DQSeverity.CRITICAL,
        column_expression="order_id IS NOT NULL",
        error_message="order_id is null",
    )

    with pytest.raises(DQCriticalFailure, match="order_id_not_null"):
        DQChecker("orders", [critical_rule], critical_fail_threshold=0.5).check(orders_with_nulls_df)


@pytest.mark.integration
def test_critical_threshold_not_breached_does_not_raise(spark, orders_with_nulls_df):
    """When fail rate <= threshold, check() completes without exception."""
    critical_rule = DQRule(
        name="order_id_not_null",
        description="Order ID must not be null",
        dimension=DQDimension.COMPLETENESS,
        severity=DQSeverity.CRITICAL,
        column_expression="order_id IS NOT NULL",
        error_message="order_id is null",
    )

    # 2/3 = 0.67 fail rate, threshold = 0.9 → should NOT raise
    _result_df, metrics = DQChecker("orders", [critical_rule], critical_fail_threshold=0.9).check(orders_with_nulls_df)

    assert metrics[0].failed_count == 2


@pytest.mark.integration
def test_output_preserves_original_columns(spark, valid_orders_df, order_critical_rules):
    """All original columns are present; _dq_fail_* columns are removed."""
    result_df, _ = DQChecker("orders", order_critical_rules).check(valid_orders_df)

    columns = set(result_df.columns)
    assert "order_id" in columns
    assert "customer_id" in columns
    assert "total_amount" in columns
    assert "status" in columns
    assert "_dq_flags" in columns
    assert "_is_valid" in columns
    assert not any(c.startswith("_dq_fail_") for c in columns)


@pytest.mark.integration
def test_dq_flags_array_is_compact(spark, orders_with_nulls_df):
    """_dq_flags contains only triggered rule names — no null entries."""
    rules = [
        DQRule(
            "order_id_not_null",
            "id null",
            DQDimension.COMPLETENESS,
            DQSeverity.CRITICAL,
            "order_id IS NOT NULL",
            "null id",
        ),
        DQRule(
            "status_not_null",
            "status null",
            DQDimension.COMPLETENESS,
            DQSeverity.WARNING,
            "status IS NOT NULL",
            "null status",
        ),
    ]

    result_df, _ = DQChecker("orders", rules, critical_fail_threshold=0.9).check(orders_with_nulls_df)

    # All flag arrays should be non-null and contain no null entries
    rows = result_df.select("_dq_flags").collect()
    for row in rows:
        if row["_dq_flags"]:
            assert all(entry is not None for entry in row["_dq_flags"])
