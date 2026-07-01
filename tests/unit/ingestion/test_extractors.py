from typing import Any
from unittest.mock import MagicMock

import pytest

from ingestion.connectors.base import ConnectorError, RetryableError
from ingestion.extractors.carts import CartsExtractor
from ingestion.extractors.categories import CategoriesExtractor
from ingestion.extractors.comments import CommentsExtractor
from ingestion.extractors.products import ProductsExtractor
from ingestion.extractors.users import UsersExtractor


def _make_connector(return_value: Any = None, side_effect: Any = None) -> MagicMock:
    connector = MagicMock()
    if side_effect is not None:
        connector.get.side_effect = side_effect
    else:
        connector.get.return_value = return_value
    return connector


# ── ProductsExtractor ─────────────────────────────────────────────────────────


@pytest.mark.unit
def test_products_extractor_when_api_returns_list_then_success(
    raw_product: dict,
) -> None:
    connector = _make_connector(return_value=[raw_product, raw_product])
    result = ProductsExtractor(connector).extract()

    assert result.success is True
    assert result.record_count == 2
    assert result.domain == "products"
    assert result.source == "fakestoreapi"
    assert result.error is None


@pytest.mark.unit
def test_products_extractor_when_api_returns_non_list_then_failure() -> None:
    connector = _make_connector(return_value={"unexpected": "dict"})
    result = ProductsExtractor(connector).extract()

    assert result.success is False
    assert result.record_count == 0
    assert result.error is not None


@pytest.mark.unit
def test_products_extractor_when_connector_raises_then_empty_fallback() -> None:
    connector = _make_connector(side_effect=RetryableError("server down"))
    result = ProductsExtractor(connector).extract()

    assert result.success is False
    assert result.records == []
    assert "server down" in (result.error or "")


# ── UsersExtractor — pagination ───────────────────────────────────────────────


@pytest.mark.unit
def test_users_extractor_when_single_page_then_returns_all_records(
    raw_user: dict,
) -> None:
    connector = _make_connector(return_value={"users": [raw_user], "total": 1, "skip": 0, "limit": 100})
    result = UsersExtractor(connector).extract()

    assert result.success is True
    assert result.record_count == 1


@pytest.mark.unit
def test_users_extractor_when_multi_page_then_fetches_all_pages(
    raw_user: dict,
) -> None:
    page1 = {"users": [raw_user] * 100, "total": 150, "skip": 0, "limit": 100}
    page2 = {"users": [raw_user] * 50, "total": 150, "skip": 100, "limit": 100}
    connector = _make_connector(side_effect=[page1, page2])
    result = UsersExtractor(connector).extract()

    assert result.success is True
    assert result.record_count == 150
    assert connector.get.call_count == 2


@pytest.mark.unit
def test_users_extractor_when_empty_response_then_returns_zero_records() -> None:
    connector = _make_connector(return_value={"users": [], "total": 0, "skip": 0, "limit": 100})
    result = UsersExtractor(connector).extract()

    assert result.success is True
    assert result.record_count == 0


# ── CartsExtractor ────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_carts_extractor_when_api_responds_then_correct_domain_and_source(
    raw_cart: dict,
) -> None:
    connector = _make_connector(return_value={"carts": [raw_cart], "total": 1, "skip": 0, "limit": 100})
    result = CartsExtractor(connector).extract()

    assert result.domain == "carts"
    assert result.source == "dummyjson"
    assert result.success is True


# ── CommentsExtractor ─────────────────────────────────────────────────────────


@pytest.mark.unit
def test_comments_extractor_when_api_responds_then_correct_domain_and_source(
    raw_comment: dict,
) -> None:
    connector = _make_connector(return_value={"comments": [raw_comment], "total": 1, "skip": 0, "limit": 100})
    result = CommentsExtractor(connector).extract()

    assert result.domain == "comments"
    assert result.source == "dummyjson"
    assert result.success is True


# ── CategoriesExtractor ───────────────────────────────────────────────────────


@pytest.mark.unit
def test_categories_extractor_when_api_returns_list_then_success(
    raw_category: dict,
) -> None:
    connector = _make_connector(return_value=[raw_category])
    result = CategoriesExtractor(connector).extract()

    assert result.success is True
    assert result.record_count == 1
    assert result.domain == "categories"
    assert result.source == "escuelajs"


@pytest.mark.unit
def test_categories_extractor_when_connector_raises_then_failure() -> None:
    connector = _make_connector(side_effect=ConnectorError("timeout"))
    result = CategoriesExtractor(connector).extract()

    assert result.success is False
    assert result.records == []


# ── Extraction metadata ───────────────────────────────────────────────────────


@pytest.mark.unit
def test_extractor_result_contains_extracted_at_timestamp(
    raw_product: dict,
) -> None:
    connector = _make_connector(return_value=[raw_product])
    result = ProductsExtractor(connector).extract()

    assert result.extracted_at is not None
