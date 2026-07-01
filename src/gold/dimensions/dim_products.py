from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gold.base import SCD2_END_DATE, Scd2GoldTransformer

_CHANGE_COLUMNS = ["title", "price", "category", "description"]


class DimProductsTransformer(Scd2GoldTransformer):
    """Builds the Product dimension with SCD Type 2 support.

    SCD2 tracks: title, price, category, and description changes. This allows
    historical revenue analysis to use the price that was active at order time.

    Surrogate key: ABS(XXHASH64(product_id, valid_from_str)) — deterministic.

    FK category_sk resolves via dim_category JOIN. The category string is kept
    as a denormalized attribute for reports that don't need the full dim_category.
    If category_sk is NULL (no matching dim_category row), -1 is used so that
    GROUP BY queries always produce a row (no silent missing data).
    """

    @property
    def output_table(self) -> str:
        return "dim_product"

    @property
    def merge_key(self) -> str:
        return "product_sk"

    @property
    def natural_key(self) -> str:
        return "product_id"

    @property
    def partition_columns(self) -> list[str]:
        return []

    @property
    def scd2_change_columns(self) -> list[str]:
        return _CHANGE_COLUMNS

    def transform(self, *source_dfs: DataFrame) -> DataFrame:
        silver_df, *rest = source_dfs
        dim_category_df: DataFrame | None = rest[0] if rest else None
        valid_products = self._valid_only(silver_df)
        mapped = self._map_columns(valid_products)
        enriched = self._enrich_category_sk(mapped, dim_category_df)
        return self._add_metadata(enriched)

    def _map_columns(self, df: DataFrame) -> DataFrame:
        valid_from = F.current_date()
        valid_to = F.lit(SCD2_END_DATE).cast(T.DateType())
        product_sk = F.abs(F.xxhash64(F.col("product_id"), F.date_format(valid_from, "yyyyMMdd")))

        return df.select(
            product_sk.alias("product_sk"),
            F.col("product_id"),
            F.col("title"),
            F.col("price"),
            F.col("category"),
            F.col("description"),
            F.col("image_url"),
            F.col("rating_rate"),
            F.col("rating_count"),
            F.lit(True).alias("_is_current"),
            valid_from.alias("_valid_from"),
            valid_to.alias("_valid_to"),
        )

    def _enrich_category_sk(self, df: DataFrame, dim_category: DataFrame | None) -> DataFrame:
        if dim_category is None:
            return df.withColumn("category_sk", F.lit(-1).cast(T.LongType()))

        slim = dim_category.select(
            F.col("category_sk"),
            F.col("category_slug").alias("_cat_slug"),
        )
        unknown_sk = F.lit(-1).cast(T.LongType())
        return (
            df.join(F.broadcast(slim), df["category"] == slim["_cat_slug"], how="left")
            .drop("_cat_slug")
            .withColumn("category_sk", F.coalesce(F.col("category_sk"), unknown_sk))
        )
