from collections.abc import Callable
from dataclasses import dataclass
import time

from pyspark.sql import DataFrame, SparkSession
import structlog

from gold.aggregations.agg_revenue_daily import AggRevenueDailyTransformer
from gold.base import AggGoldTransformer, GoldTransformer, Scd2GoldTransformer
from gold.dimensions.dim_category import DimCategoryTransformer
from gold.dimensions.dim_customers import DimCustomersTransformer
from gold.dimensions.dim_date import DimDateTransformer
from gold.dimensions.dim_products import DimProductsTransformer
from gold.facts.fact_order_items import FactOrderItemsTransformer
from gold.facts.fact_orders import FactOrdersTransformer
from gold.facts.fact_payments import FactPaymentsTransformer
from shared.delta.repository import DeltaRepository


@dataclass(frozen=True)
class GoldJobResult:
    table: str
    records_written: int
    success: bool
    error: str | None = None


class GoldJob:
    """Orchestrates the full Gold layer build in dependency order.

    Execution order:
    1. dim_date          — generated; no Silver source
    2. dim_category      — Silver products (DISTINCT category values)
    3. dim_customer      — Silver customers (SCD2)
    4. dim_product       — Silver products + dim_category (SCD2)
    5. fact_orders       — Silver orders + dim_customer
    6. fact_order_items  — Silver orders + dim_product
    7. fact_payments     — Silver payments + dim_customer
    8. agg_revenue_daily — fact_orders aggregate

    Each table runs independently; one failure logs and continues.

    products_df and orders_df are each read once and cached so that multiple
    transformers sharing the same source do not trigger redundant Delta scans.
    """

    def __init__(
        self,
        spark: SparkSession,
        repository: DeltaRepository,
        silver_layer_path: str,
        gold_layer_path: str,
    ) -> None:
        self._spark = spark
        self._repository = repository
        self._silver_path = silver_layer_path
        self._gold_path = gold_layer_path
        self._log = structlog.get_logger().bind(job="GoldJob")

    def run(self) -> list[GoldJobResult]:
        """Execute all Gold tables in dependency order."""
        products_df = self._read_silver("products").cache()
        orders_df = self._read_silver("orders").cache()

        try:
            return [
                self._execute(DimDateTransformer(self._spark)),
                # dim_category must run before dim_product (provides category_sk FK)
                self._execute(DimCategoryTransformer(), products_df),
                self._execute(DimCustomersTransformer(), self._read_silver("customers")),
                self._execute(DimProductsTransformer(), products_df, self._read_gold("dim_category")),
                self._execute(FactOrdersTransformer(), orders_df, self._read_gold("dim_customer")),
                self._execute(FactOrderItemsTransformer(), orders_df, self._read_gold("dim_product")),
                self._execute(
                    FactPaymentsTransformer(), self._read_silver("payments"), self._read_gold("dim_customer")
                ),
                self._execute(AggRevenueDailyTransformer(), self._read_gold("fact_orders")),
            ]
        finally:
            products_df.unpersist()
            orders_df.unpersist()

    def _execute(self, transformer: GoldTransformer, *sources: DataFrame) -> GoldJobResult:
        """Run one transformer and write to Delta using the appropriate write strategy."""
        partition_by = transformer.partition_columns if transformer.partition_columns else None

        if isinstance(transformer, Scd2GoldTransformer):
            write_fn = self._build_scd2_write_fn(transformer, partition_by)
        elif isinstance(transformer, AggGoldTransformer):
            write_fn = self._build_agg_write_fn(partition_by)
        else:
            write_fn = self._build_upsert_write_fn(transformer, partition_by)

        return self._execute_table(transformer, write_fn, *sources)

    def _execute_table(
        self,
        transformer: GoldTransformer,
        write_fn: Callable[[DataFrame, str], None],
        *sources: DataFrame,
    ) -> GoldJobResult:
        """Shared cache/count/write/log/unpersist pattern for all Gold tables."""
        start = time.perf_counter()
        result_df: DataFrame | None = None
        try:
            result_df = transformer.transform(*sources)
            result_df.cache()
            count = result_df.count()
            path = f"{self._gold_path}/{transformer.output_table}"
            write_fn(result_df, path)
            duration = time.perf_counter() - start
            self._log.info(
                "gold_table_completed",
                table=transformer.output_table,
                records=count,
                duration_seconds=round(duration, 3),
            )
            return GoldJobResult(table=transformer.output_table, records_written=count, success=True)
        except Exception as err:
            duration = time.perf_counter() - start
            self._log.error(
                "gold_table_failed",
                table=transformer.output_table,
                error=str(err),
                duration_seconds=round(duration, 3),
            )
            return GoldJobResult(
                table=transformer.output_table,
                records_written=0,
                success=False,
                error=str(err),
            )
        finally:
            if result_df is not None:
                result_df.unpersist()

    def _build_scd2_write_fn(
        self,
        transformer: Scd2GoldTransformer,
        partition_by: list[str] | None,
    ) -> Callable[[DataFrame, str], None]:
        def write_fn(df: DataFrame, path: str) -> None:
            self._repository.upsert_scd2(
                new_df=df,
                table_path=path,
                natural_key=transformer.natural_key,
                change_columns=transformer.scd2_change_columns,
                partition_by=partition_by,
            )

        return write_fn

    def _build_agg_write_fn(self, partition_by: list[str] | None) -> Callable[[DataFrame, str], None]:
        def write_fn(df: DataFrame, path: str) -> None:
            self._repository.overwrite_partition(
                df=df,
                table_path=path,
                partition_by=partition_by or [],
            )

        return write_fn

    def _build_upsert_write_fn(
        self,
        transformer: GoldTransformer,
        partition_by: list[str] | None,
    ) -> Callable[[DataFrame, str], None]:
        def write_fn(df: DataFrame, path: str) -> None:
            self._repository.upsert(
                df=df,
                table_path=path,
                merge_key=transformer.merge_key,
                partition_by=partition_by,
            )

        return write_fn

    def _read_silver(self, domain: str) -> DataFrame:
        return self._spark.read.format("delta").load(f"{self._silver_path}/{domain}")

    def _read_gold(self, table: str) -> DataFrame:
        return self._spark.read.format("delta").load(f"{self._gold_path}/{table}")
