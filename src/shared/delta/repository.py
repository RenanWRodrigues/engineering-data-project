from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
import structlog


class DeltaRepository:
    """Encapsulates all Delta Lake I/O — no business logic, no schema knowledge.

    Callers provide DataFrames and paths; this class handles MERGE, OPTIMIZE, VACUUM.
    """

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark
        self._log = structlog.get_logger().bind(repository="DeltaRepository")

    def upsert(
        self,
        df: DataFrame,
        table_path: str,
        merge_key: str,
        partition_by: list[str] | None = None,
    ) -> None:
        """Write df to Delta via MERGE. Creates the table on first call."""
        if not DeltaTable.isDeltaTable(self._spark, table_path):
            self._create(df, table_path, partition_by)
            return

        target = DeltaTable.forPath(self._spark, table_path)
        (
            target.alias("target")
            .merge(
                source=df.alias("source"),
                condition=f"target.{merge_key} = source.{merge_key}",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        self._log.debug("upsert_completed", path=table_path, merge_key=merge_key)

    def upsert_scd2(
        self,
        new_df: DataFrame,
        table_path: str,
        natural_key: str,
        change_columns: list[str],
        partition_by: list[str] | None = None,
    ) -> None:
        """Apply SCD Type 2 logic via two-pass strategy.

        Pass 1 (MERGE): expire changed current records (_is_current → false).
        Pass 2 (APPEND): insert new versions for every source row that has no
        active (_is_current = true) counterpart after the expire pass.

        A single-pass MERGE cannot handle this because whenNotMatchedInsertAll
        only fires for source rows that were never matched — rows that matched
        and were expired in the same MERGE are excluded from the insert clause.
        """
        if not DeltaTable.isDeltaTable(self._spark, table_path):
            self._create(new_df, table_path, partition_by)
            return

        target = DeltaTable.forPath(self._spark, table_path)
        change_condition = " OR ".join(f"target.{col} <> source.{col}" for col in change_columns)

        # Pass 1: expire changed current records (unchanged records are untouched)
        (
            target.alias("target")
            .merge(
                source=new_df.alias("source"),
                condition=(f"target.{natural_key} = source.{natural_key} AND target._is_current = true"),
            )
            .whenMatchedUpdate(
                condition=change_condition,
                set={
                    "_is_current": "false",
                    "_valid_to": "source._valid_from",
                },
            )
            .execute()
        )

        # Pass 2: insert source rows with no active target record.
        # After pass 1, expired records have _is_current=false → no active row.
        # Brand-new natural keys also have no active row. Left-anti covers both.
        active_keys = (
            DeltaTable.forPath(self._spark, table_path)
            .toDF()
            .filter(F.col("_is_current").isTrue())
            .select(F.col(natural_key))
        )
        # Dimension tables (customers, products) are small relative to the source df —
        # broadcast makes this join map-side, eliminating shuffle on the larger side.
        records_to_insert = new_df.join(F.broadcast(active_keys), on=natural_key, how="left_anti")

        insert_count = records_to_insert.count()
        if insert_count > 0:
            writer = records_to_insert.write.format("delta").mode("append")
            if partition_by:
                writer = writer.partitionBy(*partition_by)
            writer.save(table_path)

        self._log.debug(
            "upsert_scd2_completed",
            path=table_path,
            natural_key=natural_key,
            new_versions_inserted=insert_count,
        )

    def overwrite_partition(
        self,
        df: DataFrame,
        table_path: str,
        partition_by: list[str],
    ) -> None:
        """Overwrite a single partition — used for aggregations (idempotent re-runs)."""
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", _build_replace_where(df, partition_by))
            .partitionBy(*partition_by)
            .save(table_path)
        )

    def optimize(self, table_path: str, zorder_columns: list[str] | None = None) -> None:
        """Compact small files. Apply ZORDER when filter columns are provided."""
        if zorder_columns:
            cols = ", ".join(zorder_columns)
            self._spark.sql(f"OPTIMIZE delta.`{table_path}` ZORDER BY ({cols})")
        else:
            self._spark.sql(f"OPTIMIZE delta.`{table_path}`")

    def vacuum(self, table_path: str, retain_hours: int = 168) -> None:
        """Remove files older than retain_hours (default 7 days)."""
        self._spark.sql(f"VACUUM delta.`{table_path}` RETAIN {retain_hours} HOURS")

    def _create(
        self,
        df: DataFrame,
        table_path: str,
        partition_by: list[str] | None,
    ) -> None:
        writer = df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(table_path)
        self._log.info("delta_table_created", path=table_path)


def _build_replace_where(df: DataFrame, partition_by: list[str]) -> str:
    """Build replaceWhere predicate from the first row of df for partition overwrite."""
    row: Any = df.select(*partition_by).first()
    if row is None:
        raise ValueError(
            f"Cannot build replaceWhere predicate: DataFrame is empty. "
            f"Ensure the aggregation produced records before calling overwrite_partition. "
            f"Partition columns: {partition_by}"
        )
    clauses = []
    for col_name in partition_by:
        val = row[col_name]
        clause = f"{col_name} = {val}" if isinstance(val, (int, float)) else f"{col_name} = '{val}'"
        clauses.append(clause)
    return " AND ".join(clauses)
