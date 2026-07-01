from pydantic import BaseModel, ConfigDict, Field


class RawCartProduct(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int | None = None
    title: str | None = None
    price: float | None = None
    quantity: int | None = None
    total: float | None = None
    discountPercentage: float | None = None
    discountedTotal: float | None = None
    thumbnail: str | None = None


class RawCart(BaseModel):
    """Raw cart record from dummyjson.com — schema preserved as-is from the API."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: int
    userId: int | None = None
    products: list[RawCartProduct] = Field(default_factory=list)
    total: float | None = None
    discountedTotal: float | None = None
    totalProducts: int | None = None
    totalQuantity: int | None = None
