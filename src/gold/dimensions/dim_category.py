from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import GoldTransformer


class DimCategoryTransformer(GoldTransformer):
    """Builds the Category dimension from distinct categories in Silver products.

    Source: silver.products (the ``category`` field is already normalized in Silver).
    NK:     category_id = category_slug (normalized lowercase string).
    SK:     ABS(XXHASH64(category_slug)) — stable across reruns; no version suffix
            because SCD1 means no version history.

    SCD Type 1 rationale: category renames (e.g. "men's clothing" → "menswear")
    should retroactively update all products. Keeping old versions would create
    orphaned dim rows and mislead historical analysis.
    """

    @property
    def output_table(self) -> str:
        return "dim_category"

    @property
    def merge_key(self) -> str:
        return "category_sk"

    @property
    def partition_columns(self) -> list[str]:
        return []

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        silver_products = self._valid_only(source_dfs[0])
        categories = self._extract_distinct_categories(silver_products)
        return self._add_metadata(categories)

    def _extract_distinct_categories(self, df: DataFrame) -> DataFrame:
        return (
            df.select(F.col("category").alias("category_slug"))
            .filter(F.col("category_slug").isNotNull())
            .distinct()
            .select(
                F.abs(F.xxhash64(F.col("category_slug"))).cast(T.LongType()).alias("category_sk"),
                F.col("category_slug").alias("category_id"),
                F.initcap(F.col("category_slug")).alias("category_name"),
                F.col("category_slug"),
            )
        )
