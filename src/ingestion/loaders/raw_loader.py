from datetime import UTC, datetime
import json
from pathlib import Path

import structlog

from ingestion.types import ExtractionResult, LoadResult

_ENCODING = "utf-8"
_EXTENSION = ".ndjson"  # newline-delimited JSON — native PySpark JSON reader format


class RawLoader:
    """Writes extraction results to the raw layer as newline-delimited JSON (NDJSON).

    Directory structure mirrors Hive-style partitioning so PySpark can read
    partitions directly without any glue code::

        {raw_layer_path}/{source}/{domain}/year={yyyy}/month={mm}/day={dd}/{batch_id}.ndjson

    One file per (domain, batch_id). Files are overwritten if the same
    batch_id is reused — guarantees idempotency within a batch.
    """

    def __init__(self, raw_layer_path: str) -> None:
        self._root = Path(raw_layer_path)
        self._log = structlog.get_logger().bind(loader="RawLoader")

    def _build_path(self, source: str, domain: str, batch_id: str) -> Path:
        now = datetime.now(tz=UTC)
        return (
            self._root
            / source
            / domain
            / f"year={now.year}"
            / f"month={now.month:02d}"
            / f"day={now.day:02d}"
            / f"{batch_id}{_EXTENSION}"
        )

    def load(self, result: ExtractionResult, batch_id: str) -> LoadResult:
        """Persist an ExtractionResult to disk. Never raises — returns failure LoadResult instead."""
        path = self._build_path(result.source, result.domain, batch_id)

        self._log.info(
            "load_started",
            domain=result.domain,
            source=result.source,
            record_count=result.record_count,
            path=str(path),
        )

        try:
            path.parent.mkdir(parents=True, exist_ok=True)

            with path.open("w", encoding=_ENCODING) as fh:
                for record in result.records:
                    fh.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

            self._log.info(
                "load_completed",
                domain=result.domain,
                source=result.source,
                record_count=result.record_count,
                path=str(path),
            )

            return LoadResult(
                domain=result.domain,
                source=result.source,
                path=str(path),
                record_count=result.record_count,
                success=True,
                batch_id=batch_id,
            )

        except OSError as err:
            self._log.error(
                "load_failed",
                domain=result.domain,
                source=result.source,
                path=str(path),
                error=str(err),
            )
            return LoadResult(
                domain=result.domain,
                source=result.source,
                path=str(path),
                record_count=0,
                success=False,
                batch_id=batch_id,
                error=str(err),
            )
