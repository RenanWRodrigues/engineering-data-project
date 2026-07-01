from ingestion.connectors.base import HTTPConnector
from shared.config.settings import Settings

BASE_URL = "https://api.escuelajs.co"
SOURCE_NAME = "escuelajs"


class EscuelajsConnector(HTTPConnector):
    """Connector for api.escuelajs.co — product categories.

    Returns JSON arrays directly (no pagination wrapper).
    """

    def __init__(self, settings: Settings) -> None:
        super().__init__(
            base_url=BASE_URL,
            source_name=SOURCE_NAME,
            settings=settings,
        )
