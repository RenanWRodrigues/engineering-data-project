from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from shared.quality.rules import DQDimension, DQRule, DQSeverity
from silver.base import SilverTransformer

_RATING_MAX = 5.0
_RATING_MIN = 0.0
_PRICE_MIN = 0.0


class SilverProductsTransformer(SilverTransformer):
    """Cleans and validates Bronze product records for the Silver layer.

    - Trims whitespace on text fields
    - Lowercases and normalizes category
    - Validates price > 0 and rating within [0, 5]
    """

    @property
    def domain(self) -> str:
        return "products"

    @property
    def natural_key(self) -> str:
        return "product_id"

    @property
    def merge_key(self) -> str:
        return "product_id"

    @property
    def partition_columns(self) -> list[str]:
        return ["_silver_date"]

    @property
    def dq_rules(self) -> list[DQRule]:
        return [
            DQRule(
                name="product_id_not_null",
                description="Product ID must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="product_id IS NOT NULL",
                error_message="Product ID is null",
            ),
            DQRule(
                name="title_not_null",
                description="Product title must not be null",
                dimension=DQDimension.COMPLETENESS,
                severity=DQSeverity.CRITICAL,
                column_expression="title IS NOT NULL AND LENGTH(TRIM(title)) > 0",
                error_message="Product title is null or empty",
            ),
            DQRule(
                name="price_positive",
                description="Price must be greater than zero",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.CRITICAL,
                column_expression=f"price > {_PRICE_MIN}",
                error_message="Price is not positive",
            ),
            DQRule(
                name="rating_rate_valid_range",
                description=f"Rating rate must be between {_RATING_MIN} and {_RATING_MAX}",
                dimension=DQDimension.VALIDITY,
                severity=DQSeverity.WARNING,
                column_expression=(
                    f"rating_rate IS NULL OR (rating_rate >= {_RATING_MIN} AND rating_rate <= {_RATING_MAX})"
                ),
                error_message="Rating rate is outside the 0-5 range",
            ),
        ]

    def _clean_and_standardize(self, df: DataFrame) -> DataFrame:
        return df.select(
            F.col("product_id"),
            F.trim(F.col("title")).alias("title"),
            F.col("price"),
            F.trim(F.col("description")).alias("description"),
            F.lower(F.trim(F.col("category"))).alias("category"),
            F.col("image_url"),
            F.col("rating_rate"),
            F.col("rating_count"),
            F.col("_row_hash"),
            F.col("_bronze_ingested_at"),
            F.col("_batch_id"),
            F.col("_source"),
        )
