from dataclasses import dataclass
import time

from pyspark.sql import DataFrame, SparkSession
import structlog

from bronze.base import BronzeTransformer
from shared.delta.repository import DeltaRepository


@dataclass(frozen=True)
class BronzeJobResult:
    domain: str
    records_written: int
    success: bool
    duration_seconds: float = 0.0
    error: str | None = None


class BronzeJob:
    """Reads raw NDJSON files for a domain and writes to the Bronze Delta table.

    Each domain runs independently — one failure does not block the others.
    Idempotency is guaranteed by MERGE on the domain's ``merge_key``.
    """

    def __init__(
        self,
        spark: SparkSession,
        repository: DeltaRepository,
        raw_layer_path: str,
        bronze_layer_path: str,
    ) -> None:
        self._spark = spark
        self._repository = repository
        self._raw_path = raw_layer_path
        self._bronze_path = bronze_layer_path
        self._log = structlog.get_logger().bind(job="BronzeJob")

    def run(self, transformer: BronzeTransformer, batch_id: str) -> BronzeJobResult:
        """Execute Bronze pipeline for one domain. Returns result without raising."""
        start = time.perf_counter()
        self._log.info("bronze_started", domain=transformer.domain, batch_id=batch_id)
        try:
            raw_df = self._read_raw(transformer)
            bronze_df = transformer.transform(raw_df, batch_id)
            bronze_df.cache()
            try:
                table_path = f"{self._bronze_path}/{transformer.domain}"
                self._repository.upsert(
                    df=bronze_df,
                    table_path=table_path,
                    merge_key=transformer.merge_key,
                    partition_by=transformer.partition_columns,
                )
                count = bronze_df.count()
            finally:
                bronze_df.unpersist()

            duration = time.perf_counter() - start
            self._log.info(
                "bronze_completed",
                domain=transformer.domain,
                records=count,
                batch_id=batch_id,
                duration_seconds=round(duration, 3),
            )
            return BronzeJobResult(
                domain=transformer.domain,
                records_written=count,
                success=True,
                duration_seconds=round(duration, 3),
            )

        except Exception as err:
            duration = time.perf_counter() - start
            self._log.error(
                "bronze_failed",
                domain=transformer.domain,
                error=str(err),
                duration_seconds=round(duration, 3),
            )
            return BronzeJobResult(
                domain=transformer.domain,
                records_written=0,
                success=False,
                duration_seconds=round(duration, 3),
                error=str(err),
            )

    def _read_raw(self, transformer: BronzeTransformer) -> DataFrame:
        raw_glob = f"{self._raw_path}/{transformer.source}/{transformer.domain}/**/*.ndjson"
        return self._spark.read.schema(transformer.raw_schema).json(raw_glob)
