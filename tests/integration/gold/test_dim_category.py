from pyspark.sql import SparkSession
import pytest

from gold.dimensions.dim_category import DimCategoryTransformer


@pytest.fixture
def silver_products_df(spark: SparkSession):
    """Minimal silver.products using SQL — no Python worker needed (Windows-safe)."""
    return spark.sql("""
        SELECT 1L AS product_id, 'electronics' AS category, TRUE AS _is_valid
        UNION ALL
        SELECT 2L, 'jewelery',   TRUE
        UNION ALL
        SELECT 3L, 'electronics', TRUE
        UNION ALL
        SELECT 4L, NULL,          TRUE
        UNION ALL
        SELECT 5L, 'clothing',   FALSE
    """)


@pytest.mark.integration
class TestDimCategoryTransformer:
    def test_deduplicates_categories(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        # electronics + jewelery; clothing excluded (_is_valid=False), null excluded
        assert result.count() == 2

    def test_excludes_invalid_silver_records(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        categories = {row.category_slug for row in result.select("category_slug").collect()}
        assert "clothing" not in categories

    def test_excludes_null_categories(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        null_count = result.filter(result["category_slug"].isNull()).count()
        assert null_count == 0

    def test_surrogate_key_is_deterministic(self, spark: SparkSession, silver_products_df) -> None:
        run1 = {
            r.category_slug: r.category_sk for r in DimCategoryTransformer().transform(silver_products_df).collect()
        }
        run2 = {
            r.category_slug: r.category_sk for r in DimCategoryTransformer().transform(silver_products_df).collect()
        }
        assert run1 == run2

    def test_category_name_is_title_cased(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        row = result.filter(result["category_slug"] == "electronics").first()
        assert row is not None
        assert row["category_name"] == "Electronics"

    def test_category_id_equals_slug(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        for row in result.collect():
            assert row["category_id"] == row["category_slug"]

    def test_schema_contains_expected_columns(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        expected = {"category_sk", "category_id", "category_name", "category_slug", "_gold_created_at"}
        assert expected.issubset(set(result.columns))

    def test_all_surrogate_keys_are_positive(self, spark: SparkSession, silver_products_df) -> None:
        result = DimCategoryTransformer().transform(silver_products_df)
        negative_count = result.filter(result["category_sk"] < 0).count()
        assert negative_count == 0
