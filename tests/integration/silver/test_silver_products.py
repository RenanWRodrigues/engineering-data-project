from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from shared.quality.checker import DQCriticalFailure
from silver.products.transformer import SilverProductsTransformer


@pytest.fixture
def bronze_products_df(spark: SparkSession):
    """Bronze products DataFrame using SQL — Windows-safe."""
    return spark.sql("""
        SELECT
            1L          AS product_id,
            'Phone'     AS title,
            CAST(9.99 AS DECIMAL(18,2))  AS price,
            'A phone'   AS description,
            'electronics' AS category,
            'http://img.com/1.jpg' AS image_url,
            4.5         AS rating_rate,
            120         AS rating_count,
            'hash1'     AS _row_hash,
            CURRENT_TIMESTAMP() AS _bronze_ingested_at,
            'test-batch' AS _batch_id,
            'fakestoreapi' AS _source
        UNION ALL
        SELECT
            2L, 'Ring', CAST(150.0 AS DECIMAL(18,2)), 'A ring', 'JEWELERY',
            'http://img.com/2.jpg', 3.8, 45,
            'hash2', CURRENT_TIMESTAMP(), 'test-batch', 'fakestoreapi'
    """)


@pytest.fixture
def bronze_products_duplicate_df(spark: SparkSession):
    """Two records for the same product — older and newer ingestion."""
    return spark.sql("""
        SELECT
            1L AS product_id, 'Phone' AS title,
            CAST(9.99 AS DECIMAL(18,2)) AS price, 'Old desc' AS description,
            'electronics' AS category, 'http://img.com/1.jpg' AS image_url,
            4.5 AS rating_rate, 100 AS rating_count,
            'hash_old' AS _row_hash,
            TIMESTAMP('2026-01-01 00:00:00') AS _bronze_ingested_at,
            'batch-1' AS _batch_id, 'fakestoreapi' AS _source
        UNION ALL
        SELECT
            1L, 'Phone Pro', CAST(19.99 AS DECIMAL(18,2)), 'New desc',
            'electronics', 'http://img.com/1.jpg',
            4.7, 200, 'hash_new',
            TIMESTAMP('2026-02-01 00:00:00'),
            'batch-2', 'fakestoreapi'
    """)


@pytest.fixture
def bronze_products_invalid_price_df(spark: SparkSession):
    """All products have price = 0 — should trigger CRITICAL DQ failure."""
    return spark.sql("""
        SELECT
            1L AS product_id, 'Product A' AS title,
            CAST(0.0 AS DECIMAL(18,2)) AS price, 'Desc' AS description,
            'electronics' AS category, 'http://img.com/1.jpg' AS image_url,
            4.0 AS rating_rate, 10 AS rating_count,
            'hash1' AS _row_hash,
            CURRENT_TIMESTAMP() AS _bronze_ingested_at,
            'batch-1' AS _batch_id, 'fakestoreapi' AS _source
        UNION ALL
        SELECT
            2L, 'Product B', CAST(0.0 AS DECIMAL(18,2)), 'Desc B',
            'clothing', 'http://img.com/2.jpg', 3.5, 5,
            'hash2', CURRENT_TIMESTAMP(), 'batch-1', 'fakestoreapi'
    """)


@pytest.mark.integration
class TestSilverProductsTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, bronze_products_df) -> None:
        result, _ = SilverProductsTransformer().transform(bronze_products_df)
        expected = {
            "product_id",
            "title",
            "price",
            "description",
            "category",
            "image_url",
            "rating_rate",
            "rating_count",
            "_is_valid",
            "_dq_flags",
            "_silver_processed_at",
            "_silver_date",
        }
        assert expected.issubset(set(result.columns))

    def test_category_is_lowercased(self, spark: SparkSession, bronze_products_df) -> None:
        result, _ = SilverProductsTransformer().transform(bronze_products_df)
        row = result.filter(F.col("product_id") == 2).first()
        assert row is not None
        assert row["category"] == "jewelery"

    def test_title_is_trimmed(self, spark: SparkSession, bronze_products_df) -> None:
        result, _ = SilverProductsTransformer().transform(bronze_products_df)
        row = result.filter(F.col("product_id") == 1).first()
        assert row is not None
        assert row["title"] == "Phone"

    def test_deduplicates_by_product_id_keeps_latest(self, spark: SparkSession, bronze_products_duplicate_df) -> None:
        result, _ = SilverProductsTransformer().transform(bronze_products_duplicate_df)
        assert result.count() == 1
        row = result.first()
        assert row is not None
        assert row["title"] == "Phone Pro"
        assert float(row["price"]) == pytest.approx(19.99, abs=0.01)

    def test_valid_data_passes_dq(self, spark: SparkSession, bronze_products_df) -> None:
        result, metrics = SilverProductsTransformer().transform(bronze_products_df)
        assert all(m.failed_count == 0 for m in metrics if m.rule_name == "price_positive")
        assert result.filter(~F.col("_is_valid")).count() == 0

    def test_zero_price_raises_dq_critical(self, spark: SparkSession, bronze_products_invalid_price_df) -> None:
        with pytest.raises(DQCriticalFailure):
            SilverProductsTransformer().transform(
                bronze_products_invalid_price_df,
                critical_fail_threshold=0.5,
            )

    def test_dq_results_contain_price_rule(self, spark: SparkSession, bronze_products_df) -> None:
        _, metrics = SilverProductsTransformer().transform(bronze_products_df)
        rule_names = {m.rule_name for m in metrics}
        assert "price_positive" in rule_names
        assert "product_id_not_null" in rule_names

    def test_rating_warning_does_not_block_promotion(self, spark: SparkSession) -> None:
        df_with_bad_rating = spark.sql("""
            SELECT
                1L AS product_id, 'Widget' AS title,
                CAST(5.0 AS DECIMAL(18,2)) AS price, 'Desc' AS description,
                'tools' AS category, 'http://img.com/1.jpg' AS image_url,
                6.0 AS rating_rate, 10 AS rating_count,
                'hash1' AS _row_hash,
                CURRENT_TIMESTAMP() AS _bronze_ingested_at,
                'batch-1' AS _batch_id, 'fakestoreapi' AS _source
        """)
        result, metrics = SilverProductsTransformer().transform(df_with_bad_rating)
        assert result.count() == 1
        warning_rule = next((m for m in metrics if m.rule_name == "rating_rate_valid_range"), None)
        assert warning_rule is not None
        assert warning_rule.failed_count == 1
