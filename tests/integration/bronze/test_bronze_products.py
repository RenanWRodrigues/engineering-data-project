from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import pytest

from bronze.products.transformer import BronzeProductsTransformer

_BATCH_ID = "test-batch-002"


@pytest.fixture
def raw_products_df(spark: SparkSession):
    """Minimal raw products using SQL — Windows-safe (no Python worker needed)."""
    return spark.sql("""
        SELECT
            1         AS id,
            'Phone'   AS title,
            9.99      AS price,
            'A phone' AS description,
            'electronics' AS category,
            'http://img.com/1.jpg' AS image,
            NAMED_STRUCT('rate', 4.5, 'count', 120) AS rating
        UNION ALL
        SELECT
            2, 'Ring', 150.0, 'A ring', 'jewelery',
            'http://img.com/2.jpg',
            NAMED_STRUCT('rate', 3.8, 'count', 45)
    """)


@pytest.mark.integration
class TestBronzeProductsTransformer:
    def test_output_schema_has_required_columns(self, spark: SparkSession, raw_products_df) -> None:
        result = BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID)
        expected = {
            "product_id",
            "title",
            "price",
            "description",
            "category",
            "image_url",
            "rating_rate",
            "rating_count",
            "_row_hash",
            "_bronze_ingested_at",
            "_ingestion_date",
            "_batch_id",
            "_source",
        }
        assert expected.issubset(set(result.columns))

    def test_maps_id_to_product_id(self, spark: SparkSession, raw_products_df) -> None:
        result = BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID)
        product_ids = {row.product_id for row in result.select("product_id").collect()}
        assert product_ids == {1, 2}

    def test_flattens_rating_struct(self, spark: SparkSession, raw_products_df) -> None:
        result = BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID)
        row = result.filter(F.col("product_id") == 1).first()
        assert row is not None
        assert row["rating_rate"] == 4.5
        assert row["rating_count"] == 120

    def test_renames_image_to_image_url(self, spark: SparkSession, raw_products_df) -> None:
        result = BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID)
        assert "image_url" in result.columns
        assert "image" not in result.columns

    def test_source_is_fakestoreapi(self, spark: SparkSession, raw_products_df) -> None:
        result = BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID)
        sources = {row._source for row in result.select("_source").collect()}
        assert sources == {"fakestoreapi"}

    def test_row_hash_is_stable_across_runs(self, spark: SparkSession, raw_products_df) -> None:
        run1 = {
            r.product_id: r._row_hash
            for r in BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID).collect()
        }
        run2 = {
            r.product_id: r._row_hash
            for r in BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID).collect()
        }
        assert run1 == run2

    def test_row_hash_changes_when_price_changes(self, spark: SparkSession, raw_products_df) -> None:
        result1 = BronzeProductsTransformer().transform(raw_products_df, _BATCH_ID)
        hash1 = result1.filter(F.col("product_id") == 1).first()["_row_hash"]

        modified = raw_products_df.withColumn(
            "price",
            F.when(F.col("id") == 1, F.lit(999.0)).otherwise(F.col("price")),
        )
        result2 = BronzeProductsTransformer().transform(modified, _BATCH_ID)
        hash2 = result2.filter(F.col("product_id") == 1).first()["_row_hash"]

        assert hash1 != hash2

    def test_raw_schema_property_returns_struct_type(self) -> None:
        from pyspark.sql import types as T

        schema = BronzeProductsTransformer().raw_schema
        assert isinstance(schema, T.StructType)
        field_names = {f.name for f in schema.fields}
        assert "id" in field_names
        assert "rating" in field_names
