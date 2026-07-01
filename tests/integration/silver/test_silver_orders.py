from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from shared.quality.checker import DQCriticalFailure
from silver.orders.transformer import SilverOrdersTransformer


@pytest.fixture
def bronze_orders_df(spark: SparkSession):
    """Bronze orders DataFrame using SQL — Windows-safe."""
    return spark.sql("""
        SELECT
            1L   AS order_id,
            10L  AS customer_id,
            ARRAY() AS order_items,
            CAST(100.00 AS DECIMAL(18,2)) AS total,
            CAST(90.00  AS DECIMAL(18,2)) AS discounted_total,
            1 AS total_products,
            2 AS total_quantity,
            'abc123' AS _row_hash,
            CURRENT_TIMESTAMP() AS _bronze_ingested_at,
            'test-batch' AS _batch_id,
            'dummyjson'  AS _source
        UNION ALL
        SELECT
            2L, 11L, ARRAY(),
            CAST(200.00 AS DECIMAL(18,2)), CAST(180.00 AS DECIMAL(18,2)),
            2, 3, 'def456', CURRENT_TIMESTAMP(), 'test-batch', 'dummyjson'
    """)


@pytest.fixture
def bronze_orders_with_duplicate_df(spark: SparkSession):
    """Bronze orders with a duplicate order_id (different _bronze_ingested_at)."""
    return spark.sql("""
        SELECT
            1L AS order_id, 10L AS customer_id, ARRAY() AS order_items,
            CAST(100.00 AS DECIMAL(18,2)) AS total,
            CAST(90.00  AS DECIMAL(18,2)) AS discounted_total,
            1 AS total_products, 2 AS total_quantity,
            'hash_old' AS _row_hash,
            TIMESTAMP('2026-01-01 00:00:00') AS _bronze_ingested_at,
            'batch-1' AS _batch_id, 'dummyjson' AS _source
        UNION ALL
        SELECT
            1L, 10L, ARRAY(),
            CAST(110.00 AS DECIMAL(18,2)), CAST(99.00 AS DECIMAL(18,2)),
            1, 2, 'hash_new',
            TIMESTAMP('2026-01-02 00:00:00'),
            'batch-2', 'dummyjson'
    """)


@pytest.fixture
def bronze_orders_null_ids_df(spark: SparkSession):
    """All orders have null order_id — should trigger CRITICAL DQ failure."""
    return spark.sql("""
        SELECT
            CAST(NULL AS BIGINT) AS order_id,
            10L AS customer_id, ARRAY() AS order_items,
            CAST(50.00 AS DECIMAL(18,2)) AS total,
            CAST(45.00 AS DECIMAL(18,2)) AS discounted_total,
            1 AS total_products, 1 AS total_quantity,
            'hash1' AS _row_hash,
            CURRENT_TIMESTAMP() AS _bronze_ingested_at,
            'batch-1' AS _batch_id, 'dummyjson' AS _source
        UNION ALL
        SELECT
            CAST(NULL AS BIGINT), 11L, ARRAY(),
            CAST(60.00 AS DECIMAL(18,2)), CAST(55.00 AS DECIMAL(18,2)),
            1, 1, 'hash2', CURRENT_TIMESTAMP(), 'batch-1', 'dummyjson'
    """)


@pytest.mark.integration
class TestSilverOrdersTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, bronze_orders_df) -> None:
        result, _ = SilverOrdersTransformer().transform(bronze_orders_df)
        expected = {
            "order_id",
            "customer_id",
            "order_items",
            "subtotal",
            "total_amount",
            "discount_amount",
            "total_products",
            "total_quantity",
            "_is_valid",
            "_dq_flags",
            "_silver_processed_at",
            "_silver_date",
        }
        assert expected.issubset(set(result.columns))

    def test_derives_discount_amount(self, spark: SparkSession, bronze_orders_df) -> None:
        result, _ = SilverOrdersTransformer().transform(bronze_orders_df)
        row = result.filter(F.col("order_id") == 1).first()
        assert row is not None
        assert float(row["discount_amount"]) == pytest.approx(10.0, abs=0.01)

    def test_renames_total_to_subtotal(self, spark: SparkSession, bronze_orders_df) -> None:
        result, _ = SilverOrdersTransformer().transform(bronze_orders_df)
        assert "subtotal" in result.columns
        assert "total" not in result.columns

    def test_renames_discounted_total_to_total_amount(self, spark: SparkSession, bronze_orders_df) -> None:
        result, _ = SilverOrdersTransformer().transform(bronze_orders_df)
        assert "total_amount" in result.columns
        assert "discounted_total" not in result.columns

    def test_deduplicates_by_order_id_keeps_latest(self, spark: SparkSession, bronze_orders_with_duplicate_df) -> None:
        result, _ = SilverOrdersTransformer().transform(bronze_orders_with_duplicate_df)
        assert result.count() == 1
        row = result.first()
        assert row is not None
        assert float(row["subtotal"]) == pytest.approx(110.0, abs=0.01)

    def test_valid_data_passes_dq(self, spark: SparkSession, bronze_orders_df) -> None:
        result, metrics = SilverOrdersTransformer().transform(bronze_orders_df)
        assert all(m.failed_count == 0 for m in metrics if m.rule_name == "order_id_not_null")
        assert result.filter(~F.col("_is_valid")).count() == 0

    def test_all_null_order_ids_raises_dq_critical(self, spark: SparkSession, bronze_orders_null_ids_df) -> None:
        with pytest.raises(DQCriticalFailure):
            SilverOrdersTransformer().transform(
                bronze_orders_null_ids_df,
                critical_fail_threshold=0.5,
            )

    def test_dq_results_returned_with_metrics(self, spark: SparkSession, bronze_orders_df) -> None:
        _, metrics = SilverOrdersTransformer().transform(bronze_orders_df)
        rule_names = {m.rule_name for m in metrics}
        assert "order_id_not_null" in rule_names
        assert "customer_id_not_null" in rule_names
