from pydantic import BaseModel, ConfigDict


class RawCategory(BaseModel):
    """Raw category record from api.escuelajs.co — schema preserved as-is from the API."""

    model_config = ConfigDict(extra="allow")

    id: int
    name: str | None = None
    image: str | None = None
    creationAt: str | None = None
    updatedAt: str | None = None
