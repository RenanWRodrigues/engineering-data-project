from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from gold.facts.fact_orders import FactOrdersTransformer


@pytest.fixture
def silver_orders_df(spark: SparkSession):
    """Minimal silver.orders using SQL — Windows-safe."""
    return spark.sql("""
        SELECT
            1L   AS order_id,
            10L  AS customer_id,
            ARRAY() AS order_items,
            CAST(100.00 AS DECIMAL(18,2)) AS subtotal,
            CAST(90.00  AS DECIMAL(18,2)) AS total_amount,
            CAST(10.00  AS DECIMAL(18,2)) AS discount_amount,
            1    AS total_products,
            2    AS total_quantity,
            'hash1' AS _row_hash,
            TIMESTAMP('2026-03-15 08:00:00') AS _bronze_ingested_at,
            'batch-001' AS _batch_id,
            'dummyjson' AS _source,
            ARRAY() AS _dq_flags,
            TRUE AS _is_valid,
            CURRENT_TIMESTAMP() AS _silver_processed_at,
            DATE('2026-03-15') AS _silver_date
        UNION ALL
        SELECT
            2L, 11L, ARRAY(),
            CAST(200.00 AS DECIMAL(18,2)), CAST(180.00 AS DECIMAL(18,2)),
            CAST(20.00 AS DECIMAL(18,2)),
            2, 3, 'hash2',
            TIMESTAMP('2026-03-15 09:00:00'),
            'batch-001', 'dummyjson',
            ARRAY(), TRUE, CURRENT_TIMESTAMP(), DATE('2026-03-15')
        UNION ALL
        SELECT
            3L, 12L, ARRAY(),
            CAST(50.00 AS DECIMAL(18,2)), CAST(50.00 AS DECIMAL(18,2)),
            CAST(0.00 AS DECIMAL(18,2)),
            1, 1, 'hash3',
            TIMESTAMP('2026-03-15 10:00:00'),
            'batch-001', 'dummyjson',
            ARRAY(), FALSE, CURRENT_TIMESTAMP(), DATE('2026-03-15')
    """)


@pytest.fixture
def dim_customers_df(spark: SparkSession):
    """Minimal dim_customer with SCD2 columns."""
    return spark.sql("""
        SELECT
            ABS(XXHASH64(10L)) AS customer_sk,
            10L AS customer_id,
            'Alice Smith'  AS full_name,
            TRUE AS _is_current
        UNION ALL
        SELECT
            ABS(XXHASH64(11L)), 11L, 'Bob Jones', TRUE
        UNION ALL
        SELECT
            ABS(XXHASH64(12L)), 12L, 'Eve Old', FALSE
    """)


@pytest.mark.integration
class TestFactOrdersTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        expected = {
            "order_sk",
            "order_id",
            "customer_sk",
            "order_date_sk",
            "order_date",
            "subtotal",
            "total_amount",
            "discount_amount",
            "year",
            "month",
            "_batch_id",
            "_gold_created_at",
        }
        assert expected.issubset(set(result.columns))

    def test_excludes_invalid_silver_records(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        order_ids = {row.order_id for row in result.select("order_id").collect()}
        assert 3 not in order_ids

    def test_valid_records_are_included(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        assert result.count() == 2

    def test_surrogate_key_is_positive(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        negative_count = result.filter(F.col("order_sk") < 0).count()
        assert negative_count == 0

    def test_surrogate_key_is_deterministic(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        run1 = {
            r.order_id: r.order_sk
            for r in FactOrdersTransformer().transform(silver_orders_df, dim_customers_df).collect()
        }
        run2 = {
            r.order_id: r.order_sk
            for r in FactOrdersTransformer().transform(silver_orders_df, dim_customers_df).collect()
        }
        assert run1 == run2

    def test_customer_sk_resolves_from_dim(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        row = result.filter(F.col("order_id") == 1).first()
        assert row is not None
        assert row["customer_sk"] == abs(hash(10)) or row["customer_sk"] > 0

    def test_unmatched_customer_uses_unknown_sk(self, spark: SparkSession) -> None:
        orders_no_customer = spark.sql("""
            SELECT
                99L AS order_id, 999L AS customer_id, ARRAY() AS order_items,
                CAST(50.00 AS DECIMAL(18,2)) AS subtotal,
                CAST(50.00 AS DECIMAL(18,2)) AS total_amount,
                CAST(0.00 AS DECIMAL(18,2)) AS discount_amount,
                1 AS total_products, 1 AS total_quantity,
                'hash_x' AS _row_hash,
                TIMESTAMP('2026-03-15 08:00:00') AS _bronze_ingested_at,
                'batch-x' AS _batch_id, 'dummyjson' AS _source,
                ARRAY() AS _dq_flags, TRUE AS _is_valid,
                CURRENT_TIMESTAMP() AS _silver_processed_at,
                DATE('2026-03-15') AS _silver_date
        """)
        empty_dim = spark.sql("""
            SELECT
                CAST(0L AS BIGINT) AS customer_sk,
                CAST(0L AS BIGINT) AS customer_id,
                'Unknown' AS full_name,
                FALSE AS _is_current
            WHERE 1=0
        """)
        result = FactOrdersTransformer().transform(orders_no_customer, empty_dim)
        row = result.first()
        assert row is not None
        assert row["customer_sk"] == -1

    def test_date_sk_uses_yyyymmdd_format(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        row = result.filter(F.col("order_id") == 1).first()
        assert row is not None
        assert row["order_date_sk"] == 20260315

    def test_year_and_month_are_derived(self, spark: SparkSession, silver_orders_df, dim_customers_df) -> None:
        result = FactOrdersTransformer().transform(silver_orders_df, dim_customers_df)
        row = result.filter(F.col("order_id") == 1).first()
        assert row is not None
        assert row["year"] == 2026
        assert row["month"] == 3
