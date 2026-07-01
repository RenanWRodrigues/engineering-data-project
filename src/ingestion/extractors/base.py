from abc import ABC, abstractmethod
import time
from typing import Any

import structlog

from ingestion.connectors.base import BaseConnector, ConnectorError
from ingestion.types import ExtractionResult

_PAGE_SIZE = 100  # default page size for paginated DummyJSON endpoints


class BaseExtractor(ABC):
    """Template for all domain extractors.

    Concrete classes implement ``_fetch_all()``; ``extract()`` handles timing,
    logging and error-to-result conversion so pipeline code stays clean.
    """

    def __init__(self, connector: BaseConnector) -> None:
        self._connector = connector
        self._log = structlog.get_logger().bind(
            extractor=self.__class__.__name__,
            domain=self.domain,
            source=self.source,
        )

    @property
    @abstractmethod
    def domain(self) -> str:
        """Domain name used as directory name in the raw layer (e.g. ``products``)."""

    @property
    @abstractmethod
    def source(self) -> str:
        """Source system name (e.g. ``fakestoreapi``)."""

    @abstractmethod
    def _fetch_all(self) -> list[dict[str, Any]]:
        """Fetch every record from the API. Must raise ConnectorError on failure."""

    def extract(self) -> ExtractionResult:
        """Run extraction with timing, logging and fallback on error."""
        self._log.info("extraction_started")
        started_at = time.monotonic()

        try:
            records = self._fetch_all()
            duration = round(time.monotonic() - started_at, 2)
            self._log.info(
                "extraction_completed",
                record_count=len(records),
                duration_seconds=duration,
            )
            return ExtractionResult(
                domain=self.domain,
                source=self.source,
                records=records,
                record_count=len(records),
                success=True,
            )

        except ConnectorError as err:
            duration = round(time.monotonic() - started_at, 2)
            self._log.error(
                "extraction_failed",
                error=str(err),
                duration_seconds=duration,
            )
            return ExtractionResult(
                domain=self.domain,
                source=self.source,
                records=[],
                record_count=0,
                success=False,
                error=str(err),
            )


class DummyJsonBaseExtractor(BaseExtractor, ABC):
    """Shared pagination logic for all dummyjson.com resources.

    DummyJSON wraps responses as ``{"<collection>": [...], "total": N, "skip": 0, "limit": 30}``.
    This class handles page iteration transparently.
    """

    @property
    @abstractmethod
    def _collection_key(self) -> str:
        """JSON key that holds the records list in each response page."""

    def _fetch_all(self) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        skip = 0

        while True:
            response = self._connector.get(
                f"/{self.domain}",
                params={"limit": _PAGE_SIZE, "skip": skip},
            )

            if not isinstance(response, dict):
                raise ConnectorError(
                    f"Unexpected response type for /{self.domain}: expected dict, got {type(response).__name__}"
                )

            batch: list[Any] = response.get(self._collection_key, [])
            total: int = response.get("total", 0)

            if not batch:
                break

            records.extend(batch)
            skip += len(batch)

            self._log.debug("page_fetched", fetched=len(records), total=total)

            if skip >= total:
                break

        return records
