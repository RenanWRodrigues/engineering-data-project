from typing import Any

from ingestion.connectors.base import BaseConnector, ConnectorError
from ingestion.extractors.base import BaseExtractor


class ProductsExtractor(BaseExtractor):
    """Extracts all products from fakestoreapi.com/products.

    The endpoint returns a flat JSON array — no pagination needed.
    Returns empty list with success=False if the API is unavailable.
    """

    def __init__(self, connector: BaseConnector) -> None:
        super().__init__(connector)

    @property
    def domain(self) -> str:
        return "products"

    @property
    def source(self) -> str:
        return "fakestoreapi"

    def _fetch_all(self) -> list[dict[str, Any]]:
        response = self._connector.get("/products")

        if not isinstance(response, list):
            raise ConnectorError(f"Expected list from /products, got {type(response).__name__}")

        return list(response)
