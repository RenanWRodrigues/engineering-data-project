import json
from pathlib import Path

import pytest

from ingestion.loaders.raw_loader import RawLoader
from ingestion.types import ExtractionResult

_BATCH_ID = "test-batch-001"


def _make_result(
    records: list[dict],
    domain: str = "products",
    source: str = "fakestoreapi",
    success: bool = True,
) -> ExtractionResult:
    return ExtractionResult(
        domain=domain,
        source=source,
        records=records,
        record_count=len(records),
        success=success,
    )


# ── Success path ──────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_raw_loader_when_records_provided_then_creates_ndjson_file(
    tmp_path: Path,
    raw_product: dict,
) -> None:
    loader = RawLoader(str(tmp_path))
    result = loader.load(_make_result([raw_product]), batch_id=_BATCH_ID)

    assert result.success is True
    assert result.record_count == 1
    assert result.batch_id == _BATCH_ID
    assert result.path.endswith(".ndjson")


@pytest.mark.unit
def test_raw_loader_when_records_provided_then_file_is_valid_ndjson(
    tmp_path: Path,
    raw_product: dict,
) -> None:
    loader = RawLoader(str(tmp_path))
    result = loader.load(_make_result([raw_product, raw_product]), batch_id=_BATCH_ID)

    lines = Path(result.path).read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2
    parsed = json.loads(lines[0])
    assert parsed["id"] == raw_product["id"]


@pytest.mark.unit
def test_raw_loader_when_records_provided_then_directory_structure_is_partitioned(
    tmp_path: Path,
    raw_product: dict,
) -> None:
    loader = RawLoader(str(tmp_path))
    result = loader.load(_make_result([raw_product], domain="products", source="fakestoreapi"), batch_id=_BATCH_ID)

    path = Path(result.path)
    parts = path.parts
    assert "fakestoreapi" in parts
    assert "products" in parts
    assert any(p.startswith("year=") for p in parts)
    assert any(p.startswith("month=") for p in parts)
    assert any(p.startswith("day=") for p in parts)


@pytest.mark.unit
def test_raw_loader_when_same_batch_id_reused_then_overwrites_file(
    tmp_path: Path,
    raw_product: dict,
) -> None:
    loader = RawLoader(str(tmp_path))
    loader.load(_make_result([raw_product, raw_product]), batch_id=_BATCH_ID)
    loader.load(_make_result([raw_product]), batch_id=_BATCH_ID)

    result = loader.load(_make_result([raw_product]), batch_id=_BATCH_ID)
    lines = Path(result.path).read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1, "File must be overwritten, not appended"


@pytest.mark.unit
def test_raw_loader_when_empty_records_then_creates_empty_file(
    tmp_path: Path,
) -> None:
    loader = RawLoader(str(tmp_path))
    result = loader.load(_make_result([]), batch_id=_BATCH_ID)

    assert result.success is True
    assert result.record_count == 0
    assert Path(result.path).read_text(encoding="utf-8") == ""


# ── Failure path ──────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_raw_loader_when_path_is_read_only_then_returns_failure_result(
    tmp_path: Path,
    raw_product: dict,
) -> None:
    # Point loader at a path that cannot be created (file where dir should be)
    blocker = tmp_path / "blocker"
    blocker.write_text("block")
    bad_path = str(blocker / "fakestoreapi")  # can't mkdir over a file

    loader = RawLoader(bad_path)
    result = loader.load(_make_result([raw_product]), batch_id=_BATCH_ID)

    assert result.success is False
    assert result.record_count == 0
    assert result.error is not None


# ── Domain isolation ──────────────────────────────────────────────────────────


@pytest.mark.unit
def test_raw_loader_when_different_domains_then_writes_separate_files(
    tmp_path: Path,
    raw_product: dict,
    raw_user: dict,
) -> None:
    loader = RawLoader(str(tmp_path))
    result_products = loader.load(
        _make_result([raw_product], domain="products", source="fakestoreapi"), batch_id=_BATCH_ID
    )
    result_users = loader.load(_make_result([raw_user], domain="users", source="dummyjson"), batch_id=_BATCH_ID)

    assert result_products.path != result_users.path
    assert Path(result_products.path).exists()
    assert Path(result_users.path).exists()
