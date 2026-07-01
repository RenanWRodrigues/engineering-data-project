from dataclasses import dataclass, field
from datetime import UTC, datetime


def _utcnow() -> datetime:
    return datetime.now(tz=UTC)


@dataclass(frozen=True)
class ExtractionResult:
    """Outcome of a single domain extraction."""

    domain: str
    source: str
    records: list[dict[str, object]]
    record_count: int
    success: bool
    error: str | None = None
    extracted_at: datetime = field(default_factory=_utcnow)


@dataclass(frozen=True)
class LoadResult:
    """Outcome of writing an ExtractionResult to the raw layer."""

    domain: str
    source: str
    path: str
    record_count: int
    success: bool
    batch_id: str
    error: str | None = None


@dataclass(frozen=True)
class PipelineResult:
    """Aggregated result of a full ingestion pipeline run."""

    batch_id: str
    results: list[LoadResult]
    total_records: int
    successful_domains: int
    failed_domains: int
    started_at: datetime = field(default_factory=_utcnow)

    @classmethod
    def from_load_results(
        cls,
        batch_id: str,
        results: list[LoadResult],
        started_at: datetime,
    ) -> "PipelineResult":
        return cls(
            batch_id=batch_id,
            results=results,
            total_records=sum(r.record_count for r in results),
            successful_domains=sum(1 for r in results if r.success),
            failed_domains=sum(1 for r in results if not r.success),
            started_at=started_at,
        )
