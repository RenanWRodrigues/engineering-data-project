from abc import ABC, abstractmethod
from typing import Any

import httpx
import structlog
from tenacity import RetryCallState, Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential

from shared.config.settings import Settings

# ── Exceptions ────────────────────────────────────────────────────────────────


class IngestionError(Exception):
    """Base exception for all ingestion errors."""


class ConnectorError(IngestionError):
    """Raised when an HTTP request fails."""


class RetryableError(ConnectorError):
    """Transient failure — safe to retry (timeouts, 5xx, network errors)."""


class NonRetryableError(ConnectorError):
    """Permanent failure — retrying will not help (4xx client errors)."""


# ── Base connector ─────────────────────────────────────────────────────────────


class BaseConnector(ABC):
    """Contract for all data source connectors."""

    @abstractmethod
    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """Execute a GET request and return the parsed JSON response."""

    @abstractmethod
    def close(self) -> None:
        """Release underlying resources (HTTP client, sessions, etc.)."""

    def __enter__(self) -> "BaseConnector":
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        self.close()


# ── HTTP connector ────────────────────────────────────────────────────────────


class HTTPConnector(BaseConnector):
    """HTTP connector with automatic retry, configurable timeout and structured logging.

    Retries on transient errors (timeouts, connection failures, 5xx).
    Fails immediately on client errors (4xx) — retrying is pointless.
    Returns an empty fallback when all retries are exhausted, controlled by callers.
    """

    def __init__(self, base_url: str, source_name: str, settings: Settings) -> None:
        self._base_url = base_url
        self._source_name = source_name
        self._settings = settings
        self._client = httpx.Client(
            base_url=base_url,
            timeout=httpx.Timeout(settings.http_timeout),
            headers={"Accept": "application/json"},
            follow_redirects=True,
        )
        self._log = structlog.get_logger().bind(
            connector=self.__class__.__name__,
            source=source_name,
        )

    @property
    def source_name(self) -> str:
        return self._source_name

    def _on_before_sleep(self, retry_state: RetryCallState) -> None:
        self._log.warning(
            "connector_retry",
            attempt=retry_state.attempt_number,
            max_attempts=self._settings.http_max_retries,
            error=str(retry_state.outcome.exception()) if retry_state.outcome else None,
        )

    def _execute_request(
        self,
        path: str,
        params: dict[str, Any] | None = None,
    ) -> httpx.Response:
        """Make a single HTTP GET. Raises RetryableError or NonRetryableError — never raw httpx errors."""
        try:
            response = self._client.get(path, params=params)
        except httpx.TimeoutException as err:
            raise RetryableError(f"Timeout on {path}") from err
        except httpx.ConnectError as err:
            raise RetryableError(f"Connection failed on {path}") from err
        except httpx.TransportError as err:
            raise RetryableError(f"Transport error on {path}: {err}") from err

        if response.status_code >= 500:
            raise RetryableError(f"Server error {response.status_code} on {path}")
        if response.status_code >= 400:
            raise NonRetryableError(f"Client error {response.status_code} on {path}")

        return response

    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET with exponential-backoff retry. Returns parsed JSON or raises ConnectorError."""
        self._log.debug("request_start", path=path, params=params)

        response: httpx.Response | None = None

        try:
            for attempt in Retrying(
                stop=stop_after_attempt(self._settings.http_max_retries),
                wait=wait_exponential(
                    multiplier=1,
                    min=self._settings.http_retry_min_wait,
                    max=self._settings.http_retry_max_wait,
                ),
                retry=retry_if_exception_type(RetryableError),
                before_sleep=self._on_before_sleep,
                reraise=True,
            ):
                with attempt:
                    response = self._execute_request(path, params)

        except RetryableError as err:
            self._log.error(
                "request_exhausted_retries",
                path=path,
                max_retries=self._settings.http_max_retries,
                error=str(err),
            )
            raise
        except NonRetryableError as err:
            self._log.error("request_client_error", path=path, error=str(err))
            raise

        if response is None:
            raise ConnectorError(f"No response obtained for {path}")

        self._log.debug("request_ok", path=path, status_code=response.status_code)
        return response.json()  # type: ignore[no-any-return]

    def close(self) -> None:
        self._client.close()
