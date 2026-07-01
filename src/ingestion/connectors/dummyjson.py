from ingestion.connectors.base import HTTPConnector
from shared.config.settings import Settings

BASE_URL = "https://dummyjson.com"
SOURCE_NAME = "dummyjson"


class DummyJsonConnector(HTTPConnector):
    """Connector for dummyjson.com — users, carts and comments.

    All resources are paginated: responses include ``total``, ``skip`` and ``limit``.
    Pagination is handled by each domain extractor.
    """

    def __init__(self, settings: Settings) -> None:
        super().__init__(
            base_url=BASE_URL,
            source_name=SOURCE_NAME,
            settings=settings,
        )
