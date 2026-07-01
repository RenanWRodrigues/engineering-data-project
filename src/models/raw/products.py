from pydantic import BaseModel, ConfigDict


class RawProductRating(BaseModel):
    model_config = ConfigDict(extra="allow")

    rate: float | None = None
    count: int | None = None


class RawProduct(BaseModel):
    """Raw product record from fakestoreapi.com — schema preserved as-is from the API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    title: str | None = None
    price: float | None = None
    description: str | None = None
    category: str | None = None
    image: str | None = None
    rating: RawProductRating | None = None
