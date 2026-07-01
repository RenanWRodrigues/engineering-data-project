from ingestion.connectors.base import HTTPConnector
from shared.config.settings import Settings

BASE_URL = "https://fakestoreapi.com"
SOURCE_NAME = "fakestoreapi"


class FakeStoreConnector(HTTPConnector):
    """Connector for fakestoreapi.com — products catalogue.

    Returns JSON arrays directly (no pagination wrapper).
    """

    def __init__(self, settings: Settings) -> None:
        super().__init__(
            base_url=BASE_URL,
            source_name=SOURCE_NAME,
            settings=settings,
        )
