from pyspark.sql import types as T
import pytest

from shared.quality.rules import DQDimension, DQResult, DQRule, DQSeverity

# ── Schema fixtures ──────────────────────────────────────────────────────────


@pytest.fixture
def expected_schema() -> T.StructType:
    return T.StructType(
        [
            T.StructField("order_id", T.LongType(), nullable=False),
            T.StructField("customer_id", T.LongType(), nullable=False),
            T.StructField("total_amount", T.DecimalType(18, 2), nullable=True),
            T.StructField("status", T.StringType(), nullable=True),
        ]
    )


@pytest.fixture
def matching_schema(expected_schema) -> T.StructType:
    return expected_schema


@pytest.fixture
def schema_with_missing_field() -> T.StructType:
    return T.StructType(
        [
            T.StructField("order_id", T.LongType(), nullable=False),
            T.StructField("status", T.StringType(), nullable=True),
            # customer_id and total_amount are absent
        ]
    )


@pytest.fixture
def schema_with_type_mismatch() -> T.StructType:
    return T.StructType(
        [
            T.StructField("order_id", T.StringType(), nullable=False),  # LongType expected
            T.StructField("customer_id", T.LongType(), nullable=False),
            T.StructField("total_amount", T.DecimalType(18, 2), nullable=True),
            T.StructField("status", T.StringType(), nullable=True),
        ]
    )


@pytest.fixture
def schema_with_extra_field() -> T.StructType:
    return T.StructType(
        [
            T.StructField("order_id", T.LongType(), nullable=False),
            T.StructField("customer_id", T.LongType(), nullable=False),
            T.StructField("total_amount", T.DecimalType(18, 2), nullable=True),
            T.StructField("status", T.StringType(), nullable=True),
            T.StructField("_batch_id", T.StringType(), nullable=True),  # extra
        ]
    )


# ── DQ rule / result fixtures ────────────────────────────────────────────────


@pytest.fixture
def critical_rule() -> DQRule:
    return DQRule(
        name="order_id_not_null",
        description="Order ID must not be null",
        dimension=DQDimension.COMPLETENESS,
        severity=DQSeverity.CRITICAL,
        column_expression="order_id IS NOT NULL",
        error_message="order_id is null",
    )


@pytest.fixture
def warning_rule() -> DQRule:
    return DQRule(
        name="total_amount_positive",
        description="Total amount should be positive",
        dimension=DQDimension.VALIDITY,
        severity=DQSeverity.WARNING,
        column_expression="total_amount > 0",
        error_message="total_amount is not positive",
    )


@pytest.fixture
def perfect_dq_result(critical_rule) -> DQResult:
    return DQResult(
        rule_name=critical_rule.name,
        dimension=critical_rule.dimension,
        severity=critical_rule.severity,
        total_count=100,
        passed_count=100,
        failed_count=0,
    )


@pytest.fixture
def failing_critical_result(critical_rule) -> DQResult:
    return DQResult(
        rule_name=critical_rule.name,
        dimension=critical_rule.dimension,
        severity=critical_rule.severity,
        total_count=100,
        passed_count=90,
        failed_count=10,
    )


@pytest.fixture
def failing_warning_result(warning_rule) -> DQResult:
    return DQResult(
        rule_name=warning_rule.name,
        dimension=warning_rule.dimension,
        severity=warning_rule.severity,
        total_count=100,
        passed_count=85,
        failed_count=15,
    )
