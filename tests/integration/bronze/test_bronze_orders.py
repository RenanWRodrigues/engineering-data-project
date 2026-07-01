from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from bronze.orders.transformer import BronzeOrdersTransformer

_BATCH_ID = "test-batch-001"


@pytest.fixture
def raw_orders_df(spark: SparkSession):
    """Minimal raw orders using SQL — Windows-safe (no Python worker needed)."""
    return spark.sql("""
        SELECT
            1L  AS id,
            10L AS userId,
            ARRAY(
                NAMED_STRUCT(
                    'id', 1L, 'title', 'Phone', 'price', 9.99,
                    'quantity', 2, 'total', 19.98,
                    'discountPercentage', 10.0, 'discountedTotal', 17.98
                )
            ) AS products,
            19.98 AS total,
            17.98 AS discountedTotal,
            1     AS totalProducts,
            2     AS totalQuantity
        UNION ALL
        SELECT
            2L, 11L,
            ARRAY(
                NAMED_STRUCT(
                    'id', 2L, 'title', 'Laptop', 'price', 999.99,
                    'quantity', 1, 'total', 999.99,
                    'discountPercentage', 5.0, 'discountedTotal', 949.99
                )
            ),
            999.99, 949.99, 1, 1
    """)


@pytest.mark.integration
class TestBronzeOrdersTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        expected = {
            "order_id",
            "customer_id",
            "order_items",
            "total",
            "discounted_total",
            "total_products",
            "total_quantity",
            "_row_hash",
            "_bronze_ingested_at",
            "_ingestion_date",
            "_batch_id",
            "_source",
        }
        assert expected.issubset(set(result.columns))

    def test_maps_id_to_order_id(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        order_ids = {row.order_id for row in result.select("order_id").collect()}
        assert order_ids == {1, 2}

    def test_maps_userid_to_customer_id(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        customer_ids = {row.customer_id for row in result.select("customer_id").collect()}
        assert customer_ids == {10, 11}

    def test_batch_id_is_propagated(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        batch_ids = {row._batch_id for row in result.select("_batch_id").collect()}
        assert batch_ids == {_BATCH_ID}

    def test_source_is_dummyjson(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        sources = {row._source for row in result.select("_source").collect()}
        assert sources == {"dummyjson"}

    def test_row_hash_is_populated(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        null_hashes = result.filter(F.col("_row_hash").isNull()).count()
        assert null_hashes == 0

    def test_row_hash_is_stable_across_runs(self, spark: SparkSession, raw_orders_df) -> None:
        run1 = {
            r.order_id: r._row_hash for r in BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID).collect()
        }
        run2 = {
            r.order_id: r._row_hash for r in BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID).collect()
        }
        assert run1 == run2

    def test_record_count_matches_input(self, spark: SparkSession, raw_orders_df) -> None:
        result = BronzeOrdersTransformer().transform(raw_orders_df, _BATCH_ID)
        assert result.count() == 2

    def test_raw_schema_property_returns_struct_type(self) -> None:
        from pyspark.sql import types as T

        schema = BronzeOrdersTransformer().raw_schema
        assert isinstance(schema, T.StructType)
        field_names = {f.name for f in schema.fields}
        assert "id" in field_names
        assert "userId" in field_names
