from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from gold.aggregations.agg_revenue_daily import AggRevenueDailyTransformer


@pytest.fixture
def fact_orders_df(spark: SparkSession):
    """Minimal fact_orders for aggregation tests using SQL."""
    return spark.sql("""
        SELECT
            ABS(XXHASH64(1L)) AS order_sk,
            1L  AS order_id,
            ABS(XXHASH64(10L)) AS customer_sk,
            20260315 AS order_date_sk,
            DATE('2026-03-15') AS order_date,
            CAST(100.00 AS DECIMAL(18,2)) AS subtotal,
            CAST(90.00  AS DECIMAL(18,2)) AS total_amount,
            CAST(10.00  AS DECIMAL(18,2)) AS discount_amount,
            1 AS total_products,
            2 AS total_quantity,
            2026 AS year,
            3    AS month,
            'batch-001' AS _batch_id,
            CURRENT_TIMESTAMP() AS _gold_created_at
        UNION ALL
        SELECT
            ABS(XXHASH64(2L)), 2L, ABS(XXHASH64(11L)),
            20260315, DATE('2026-03-15'),
            CAST(200.00 AS DECIMAL(18,2)), CAST(180.00 AS DECIMAL(18,2)),
            CAST(20.00 AS DECIMAL(18,2)),
            2, 3, 2026, 3, 'batch-001', CURRENT_TIMESTAMP()
        UNION ALL
        SELECT
            ABS(XXHASH64(3L)), 3L, ABS(XXHASH64(12L)),
            20260316, DATE('2026-03-16'),
            CAST(50.00 AS DECIMAL(18,2)), CAST(50.00 AS DECIMAL(18,2)),
            CAST(0.00 AS DECIMAL(18,2)),
            1, 1, 2026, 3, 'batch-001', CURRENT_TIMESTAMP()
    """)


@pytest.mark.integration
class TestAggRevenueDailyTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        expected = {
            "agg_date",
            "year",
            "total_revenue",
            "gross_revenue",
            "total_discount",
            "total_orders",
            "total_items",
            "avg_order_value",
            "_gold_created_at",
        }
        assert expected.issubset(set(result.columns))

    def test_groups_by_calendar_date(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        assert result.count() == 2

    def test_total_revenue_is_sum_of_total_amount(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar15 = result.filter(F.col("agg_date") == F.lit("2026-03-15").cast("date")).first()
        assert row_mar15 is not None
        assert float(row_mar15["total_revenue"]) == pytest.approx(270.0, abs=0.01)

    def test_gross_revenue_is_sum_of_subtotal(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar15 = result.filter(F.col("agg_date") == F.lit("2026-03-15").cast("date")).first()
        assert row_mar15 is not None
        assert float(row_mar15["gross_revenue"]) == pytest.approx(300.0, abs=0.01)

    def test_total_discount_is_derived(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar15 = result.filter(F.col("agg_date") == F.lit("2026-03-15").cast("date")).first()
        assert row_mar15 is not None
        assert float(row_mar15["total_discount"]) == pytest.approx(30.0, abs=0.01)

    def test_total_orders_counts_distinct_orders(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar15 = result.filter(F.col("agg_date") == F.lit("2026-03-15").cast("date")).first()
        assert row_mar15 is not None
        assert row_mar15["total_orders"] == 2

    def test_total_items_sums_quantities(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar15 = result.filter(F.col("agg_date") == F.lit("2026-03-15").cast("date")).first()
        assert row_mar15 is not None
        assert row_mar15["total_items"] == 5

    def test_avg_order_value_is_computed(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar15 = result.filter(F.col("agg_date") == F.lit("2026-03-15").cast("date")).first()
        assert row_mar15 is not None
        assert float(row_mar15["avg_order_value"]) == pytest.approx(135.0, abs=0.01)

    def test_single_order_day_has_correct_totals(self, spark: SparkSession, fact_orders_df) -> None:
        result = AggRevenueDailyTransformer().transform(fact_orders_df)
        row_mar16 = result.filter(F.col("agg_date") == F.lit("2026-03-16").cast("date")).first()
        assert row_mar16 is not None
        assert float(row_mar16["total_revenue"]) == pytest.approx(50.0, abs=0.01)
        assert row_mar16["total_orders"] == 1
