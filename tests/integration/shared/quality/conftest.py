"""
Integration test conftest for quality module.

On Windows without winutils.exe, PySpark's Python-to-JVM data transfer
(createDataFrame from Python lists) fails.  All fixtures here use
spark.sql("SELECT ... UNION ALL ...") which runs entirely in the JVM
and works on any platform.
"""

import os
import sys

from pyspark.sql import DataFrame, SparkSession
import pytest

from shared.quality.rules import DQDimension, DQRule, DQSeverity

# PySpark workers must use the same executable as the driver.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    return (
        SparkSession.builder.appName("test-dq-integration")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )


def _sql_df(spark: SparkSession, sql: str) -> DataFrame:
    """Create a DataFrame via SQL — works on Windows without winutils."""
    return spark.sql(sql)


# ── Data fixtures (SQL-based, no Python worker needed) ───────────────────────


@pytest.fixture
def valid_orders_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS order_id, 10L AS customer_id,
               CAST(99.99  AS DECIMAL(18,2)) AS total_amount, 'COMPLETED' AS status
        UNION ALL
        SELECT 2L, 11L, CAST(49.50  AS DECIMAL(18,2)), 'COMPLETED'
        UNION ALL
        SELECT 3L, 12L, CAST(200.00 AS DECIMAL(18,2)), 'PENDING'
    """,
    )


@pytest.fixture
def orders_with_nulls_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS order_id, 10L AS customer_id,
               CAST(99.99  AS DECIMAL(18,2)) AS total_amount, 'COMPLETED' AS status
        UNION ALL
        SELECT NULL, 11L, CAST(49.50  AS DECIMAL(18,2)), 'COMPLETED'
        UNION ALL
        SELECT NULL, 12L, CAST(200.00 AS DECIMAL(18,2)), 'PENDING'
    """,
    )


@pytest.fixture
def orders_with_invalid_amount_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS order_id, 10L AS customer_id,
               CAST(99.99 AS DECIMAL(18,2)) AS total_amount, 'COMPLETED' AS status
        UNION ALL
        SELECT 2L, 11L, CAST(-5.00 AS DECIMAL(18,2)), 'COMPLETED'
        UNION ALL
        SELECT 3L, 12L, CAST(0.00  AS DECIMAL(18,2)), 'COMPLETED'
    """,
    )


@pytest.fixture
def customers_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 10L AS id, 'Alice' AS name
        UNION ALL
        SELECT 11L, 'Bob'
    """,
    )


@pytest.fixture
def source_with_orphan_fks_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS order_id, 10L AS customer_id
        UNION ALL
        SELECT 2L, 99L
        UNION ALL
        SELECT 3L, 100L
    """,
    )


@pytest.fixture
def source_with_null_fks_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS order_id, 10L AS customer_id
        UNION ALL
        SELECT 2L, NULL
        UNION ALL
        SELECT 3L, NULL
    """,
    )


@pytest.fixture
def empty_source_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS order_id, 10L AS customer_id WHERE 1=0
    """,
    )


@pytest.fixture
def empty_target_df(spark: SparkSession) -> DataFrame:
    return _sql_df(
        spark,
        """
        SELECT 1L AS id WHERE 1=0
    """,
    )


# ── DQ rules ─────────────────────────────────────────────────────────────────


@pytest.fixture
def order_critical_rules() -> list[DQRule]:
    return [
        DQRule(
            name="order_id_not_null",
            description="Order ID must not be null",
            dimension=DQDimension.COMPLETENESS,
            severity=DQSeverity.CRITICAL,
            column_expression="order_id IS NOT NULL",
            error_message="order_id is null",
        ),
    ]


@pytest.fixture
def amount_warning_rule() -> DQRule:
    return DQRule(
        name="total_amount_positive",
        description="Total amount must be positive",
        dimension=DQDimension.VALIDITY,
        severity=DQSeverity.WARNING,
        column_expression="total_amount > 0",
        error_message="total_amount is not positive",
    )
