from typing import Any

from ingestion.connectors.base import BaseConnector, ConnectorError
from ingestion.extractors.base import BaseExtractor


class CategoriesExtractor(BaseExtractor):
    """Extracts all categories from api.escuelajs.co/api/v1/categories.

    The endpoint returns a flat JSON array — no pagination needed.
    Returns empty list with success=False if the API is unavailable.
    """

    def __init__(self, connector: BaseConnector) -> None:
        super().__init__(connector)

    @property
    def domain(self) -> str:
        return "categories"

    @property
    def source(self) -> str:
        return "escuelajs"

    def _fetch_all(self) -> list[dict[str, Any]]:
        response = self._connector.get("/api/v1/categories")

        if not isinstance(response, list):
            raise ConnectorError(f"Expected list from /api/v1/categories, got {type(response).__name__}")

        return list(response)
