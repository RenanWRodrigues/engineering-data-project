from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from shared.quality.checker import DQCriticalFailure
from silver.payments.transformer import SilverPaymentsTransformer


@pytest.fixture
def bronze_payments_df(spark: SparkSession):
    """Bronze payments DataFrame using SQL — Windows-safe."""
    return spark.sql("""
        SELECT
            1L   AS payment_id,
            1L   AS order_id,
            10L  AS customer_id,
            CAST(90.00  AS DECIMAL(18,2)) AS amount_charged,
            CAST(100.00 AS DECIMAL(18,2)) AS original_amount,
            CAST(10.00  AS DECIMAL(18,2)) AS discount_amount,
            'completed'  AS payment_status,
            'UNKNOWN'    AS payment_method,
            'hash1'      AS _row_hash,
            CURRENT_TIMESTAMP() AS _bronze_ingested_at,
            'test-batch' AS _batch_id,
            'dummyjson'  AS _source
        UNION ALL
        SELECT
            2L, 2L, 11L,
            CAST(225.00 AS DECIMAL(18,2)), CAST(250.00 AS DECIMAL(18,2)),
            CAST(25.00  AS DECIMAL(18,2)),
            'COMPLETED', 'UNKNOWN',
            'hash2', CURRENT_TIMESTAMP(), 'test-batch', 'dummyjson'
    """)


@pytest.fixture
def bronze_payments_zero_charge_df(spark: SparkSession):
    """Payments with amount_charged = 0 — should trigger CRITICAL DQ failure."""
    return spark.sql("""
        SELECT
            1L AS payment_id, 1L AS order_id, 10L AS customer_id,
            CAST(0.00 AS DECIMAL(18,2)) AS amount_charged,
            CAST(100.00 AS DECIMAL(18,2)) AS original_amount,
            CAST(100.00 AS DECIMAL(18,2)) AS discount_amount,
            'COMPLETED' AS payment_status, 'UNKNOWN' AS payment_method,
            'hash1' AS _row_hash,
            CURRENT_TIMESTAMP() AS _bronze_ingested_at,
            'batch-1' AS _batch_id, 'dummyjson' AS _source
        UNION ALL
        SELECT
            2L, 2L, 11L,
            CAST(0.00 AS DECIMAL(18,2)), CAST(50.00 AS DECIMAL(18,2)),
            CAST(50.00 AS DECIMAL(18,2)),
            'COMPLETED', 'UNKNOWN', 'hash2',
            CURRENT_TIMESTAMP(), 'batch-1', 'dummyjson'
    """)


@pytest.mark.integration
class TestSilverPaymentsTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, bronze_payments_df) -> None:
        result, _ = SilverPaymentsTransformer().transform(bronze_payments_df)
        expected = {
            "payment_id",
            "order_id",
            "customer_id",
            "amount_charged",
            "original_amount",
            "discount_amount",
            "payment_status",
            "payment_method",
            "_is_valid",
            "_dq_flags",
            "_silver_processed_at",
            "_silver_date",
        }
        assert expected.issubset(set(result.columns))

    def test_payment_status_is_uppercased(self, spark: SparkSession, bronze_payments_df) -> None:
        result, _ = SilverPaymentsTransformer().transform(bronze_payments_df)
        row = result.filter(F.col("payment_id") == 1).first()
        assert row is not None
        assert row["payment_status"] == "COMPLETED"

    def test_all_valid_payments_pass_dq(self, spark: SparkSession, bronze_payments_df) -> None:
        result, metrics = SilverPaymentsTransformer().transform(bronze_payments_df)
        assert result.filter(~F.col("_is_valid")).count() == 0
        assert all(m.failed_count == 0 for m in metrics if m.rule_name == "amount_charged_positive")

    def test_zero_charge_raises_dq_critical(self, spark: SparkSession, bronze_payments_zero_charge_df) -> None:
        with pytest.raises(DQCriticalFailure):
            SilverPaymentsTransformer().transform(
                bronze_payments_zero_charge_df,
                critical_fail_threshold=0.5,
            )

    def test_dq_results_contain_payment_rules(self, spark: SparkSession, bronze_payments_df) -> None:
        _, metrics = SilverPaymentsTransformer().transform(bronze_payments_df)
        rule_names = {m.rule_name for m in metrics}
        assert "payment_id_not_null" in rule_names
        assert "amount_charged_positive" in rule_names
        assert "discount_not_negative" in rule_names
        assert "payment_status_valid" in rule_names

    def test_record_count_matches_input(self, spark: SparkSession, bronze_payments_df) -> None:
        result, _ = SilverPaymentsTransformer().transform(bronze_payments_df)
        assert result.count() == 2

    def test_warning_rule_does_not_block_valid_payment(self, spark: SparkSession) -> None:
        df_with_warning = spark.sql("""
            SELECT
                1L AS payment_id, 1L AS order_id, 10L AS customer_id,
                CAST(110.00 AS DECIMAL(18,2)) AS amount_charged,
                CAST(100.00 AS DECIMAL(18,2)) AS original_amount,
                CAST(-10.00 AS DECIMAL(18,2)) AS discount_amount,
                'COMPLETED' AS payment_status, 'UNKNOWN' AS payment_method,
                'hash1' AS _row_hash,
                CURRENT_TIMESTAMP() AS _bronze_ingested_at,
                'batch-1' AS _batch_id, 'dummyjson' AS _source
        """)
        result, metrics = SilverPaymentsTransformer().transform(df_with_warning)
        assert result.count() == 1
        warning_rule = next((m for m in metrics if m.rule_name == "discount_not_negative"), None)
        assert warning_rule is not None
        assert warning_rule.failed_count == 1
