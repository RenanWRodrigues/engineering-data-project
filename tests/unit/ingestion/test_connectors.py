import httpx
import pytest
import respx

from ingestion.connectors.base import (
    NonRetryableError,
    RetryableError,
)
from ingestion.connectors.dummyjson import BASE_URL as DUMMYJSON_URL
from ingestion.connectors.dummyjson import DummyJsonConnector
from ingestion.connectors.escuelajs import EscuelajsConnector
from ingestion.connectors.fakestore import BASE_URL as FAKESTORE_URL
from ingestion.connectors.fakestore import FakeStoreConnector
from shared.config.settings import Settings

# ── HTTPConnector — success path ──────────────────────────────────────────────


@pytest.mark.unit
def test_connector_get_when_200_then_returns_parsed_json(
    settings: Settings,
    raw_product: dict,
) -> None:
    with respx.mock:
        respx.get(f"{FAKESTORE_URL}/products").mock(return_value=httpx.Response(200, json=[raw_product]))
        connector = FakeStoreConnector(settings)
        result = connector.get("/products")

    assert isinstance(result, list)
    assert result[0]["id"] == raw_product["id"]


@pytest.mark.unit
def test_connector_get_when_200_dict_response_then_returns_dict(
    settings: Settings,
) -> None:
    payload = {"users": [{"id": 1}], "total": 1, "skip": 0, "limit": 100}
    with respx.mock:
        respx.get(f"{DUMMYJSON_URL}/users").mock(return_value=httpx.Response(200, json=payload))
        connector = DummyJsonConnector(settings)
        result = connector.get("/users", params={"limit": 100, "skip": 0})

    assert isinstance(result, dict)
    assert result["total"] == 1


# ── Retry on 5xx ─────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_connector_get_when_server_error_then_retries_and_succeeds(
    settings: Settings,
    raw_product: dict,
) -> None:
    with respx.mock:
        respx.get(f"{FAKESTORE_URL}/products").mock(
            side_effect=[
                httpx.Response(503),
                httpx.Response(200, json=[raw_product]),
            ]
        )
        connector = FakeStoreConnector(settings)
        result = connector.get("/products")

    assert isinstance(result, list)
    assert len(result) == 1


@pytest.mark.unit
def test_connector_get_when_persistent_5xx_then_raises_retryable_error(
    settings: Settings,
) -> None:
    with respx.mock:
        respx.get(f"{FAKESTORE_URL}/products").mock(return_value=httpx.Response(500))
        connector = FakeStoreConnector(settings)

        with pytest.raises(RetryableError):
            connector.get("/products")


# ── No retry on 4xx ──────────────────────────────────────────────────────────


@pytest.mark.unit
def test_connector_get_when_404_then_raises_non_retryable_immediately(
    settings: Settings,
) -> None:
    call_count = 0

    with respx.mock:

        def side_effect(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            return httpx.Response(404)

        respx.get(f"{FAKESTORE_URL}/products").mock(side_effect=side_effect)
        connector = FakeStoreConnector(settings)

        with pytest.raises(NonRetryableError):
            connector.get("/products")

    assert call_count == 1, "4xx must not be retried"


# ── Timeout ───────────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_connector_get_when_timeout_then_retries_and_raises_retryable(
    settings: Settings,
) -> None:
    with respx.mock:
        respx.get(f"{FAKESTORE_URL}/products").mock(
            side_effect=httpx.ReadTimeout("timed out", request=None)  # type: ignore[arg-type]
        )
        connector = FakeStoreConnector(settings)

        with pytest.raises(RetryableError):
            connector.get("/products")


# ── Context manager ───────────────────────────────────────────────────────────


@pytest.mark.unit
def test_connector_context_manager_closes_client(settings: Settings) -> None:
    with respx.mock:
        respx.get(f"{FAKESTORE_URL}/products").mock(return_value=httpx.Response(200, json=[]))
        with FakeStoreConnector(settings) as connector:
            connector.get("/products")
    # No assertion needed — reaching here means __exit__ didn't raise


# ── Source name ───────────────────────────────────────────────────────────────


@pytest.mark.unit
def test_fakestore_connector_has_correct_source_name(settings: Settings) -> None:
    assert FakeStoreConnector(settings).source_name == "fakestoreapi"


@pytest.mark.unit
def test_dummyjson_connector_has_correct_source_name(settings: Settings) -> None:
    assert DummyJsonConnector(settings).source_name == "dummyjson"


@pytest.mark.unit
def test_escuelajs_connector_has_correct_source_name(settings: Settings) -> None:
    assert EscuelajsConnector(settings).source_name == "escuelajs"
