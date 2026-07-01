from ingestion.connectors.base import BaseConnector
from ingestion.extractors.base import DummyJsonBaseExtractor


class UsersExtractor(DummyJsonBaseExtractor):
    """Extracts all users from dummyjson.com/users with automatic pagination."""

    def __init__(self, connector: BaseConnector) -> None:
        super().__init__(connector)

    @property
    def domain(self) -> str:
        return "users"

    @property
    def source(self) -> str:
        return "dummyjson"

    @property
    def _collection_key(self) -> str:
        return "users"
