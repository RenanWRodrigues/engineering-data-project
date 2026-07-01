from datetime import UTC, datetime
from types import TracebackType
import uuid

import structlog

from ingestion.connectors.base import BaseConnector
from ingestion.connectors.dummyjson import DummyJsonConnector
from ingestion.connectors.escuelajs import EscuelajsConnector
from ingestion.connectors.fakestore import FakeStoreConnector
from ingestion.extractors.base import BaseExtractor
from ingestion.extractors.carts import CartsExtractor
from ingestion.extractors.categories import CategoriesExtractor
from ingestion.extractors.comments import CommentsExtractor
from ingestion.extractors.products import ProductsExtractor
from ingestion.extractors.users import UsersExtractor
from ingestion.loaders.raw_loader import RawLoader
from ingestion.types import LoadResult, PipelineResult
from shared.config.settings import Settings
from shared.logging import configure_logging


class IngestionPipeline:
    """Orchestrates extraction from all sources and loading to the raw layer.

    Each extractor runs independently — one failure does not block the others.
    Summary metrics are logged after all domains complete.

    Use as a context manager to ensure HTTP connectors are closed after the run::

        with create_ingestion_pipeline() as pipeline:
            result = pipeline.run()
    """

    def __init__(
        self,
        extractors: list[BaseExtractor],
        loader: RawLoader,
        batch_id: str | None = None,
        connectors: list[BaseConnector] | None = None,
    ) -> None:
        self._extractors = extractors
        self._loader = loader
        self._batch_id = batch_id or str(uuid.uuid4())
        self._connectors = connectors or []
        self._log = structlog.get_logger().bind(
            pipeline="IngestionPipeline",
            batch_id=self._batch_id,
        )

    def close(self) -> None:
        """Release all HTTP connectors. Called automatically when used as context manager."""
        for connector in self._connectors:
            connector.close()

    def __enter__(self) -> "IngestionPipeline":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    @property
    def batch_id(self) -> str:
        return self._batch_id

    def run(self) -> PipelineResult:
        """Execute full ingestion run. Always returns — never raises."""
        started_at = datetime.now(tz=UTC)
        domains = [e.domain for e in self._extractors]
        self._log.info("pipeline_started", domains=domains)

        load_results: list[LoadResult] = []

        for extractor in self._extractors:
            extraction = extractor.extract()

            if extraction.records:
                load_result = self._loader.load(extraction, self._batch_id)
            else:
                # Extraction failed or returned no data — create a failure result without
                # attempting a write (nothing to write).
                load_result = LoadResult(
                    domain=extraction.domain,
                    source=extraction.source,
                    path="",
                    record_count=0,
                    success=extraction.success,
                    batch_id=self._batch_id,
                    error=extraction.error,
                )

            load_results.append(load_result)

        result = PipelineResult.from_load_results(
            batch_id=self._batch_id,
            results=load_results,
            started_at=started_at,
        )

        self._log.info(
            "pipeline_completed",
            total_domains=len(self._extractors),
            successful_domains=result.successful_domains,
            failed_domains=result.failed_domains,
            total_records=result.total_records,
        )

        return result


def create_ingestion_pipeline(settings: Settings | None = None) -> IngestionPipeline:
    """Factory: wires all connectors, extractors and loader into a ready pipeline.

    Use as a context manager to guarantee connector cleanup::

        with create_ingestion_pipeline() as pipeline:
            result = pipeline.run()
    """
    s = settings or Settings()

    configure_logging(log_level=s.log_level, log_format=s.log_format)

    fakestore = FakeStoreConnector(s)
    dummyjson = DummyJsonConnector(s)
    escuelajs = EscuelajsConnector(s)

    extractors: list[BaseExtractor] = [
        ProductsExtractor(fakestore),
        UsersExtractor(dummyjson),
        CartsExtractor(dummyjson),
        CommentsExtractor(dummyjson),
        CategoriesExtractor(escuelajs),
    ]

    loader = RawLoader(s.raw_layer_path)

    return IngestionPipeline(
        extractors=extractors,
        loader=loader,
        connectors=[fakestore, dummyjson, escuelajs],
    )
