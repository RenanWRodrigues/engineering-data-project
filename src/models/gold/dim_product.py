from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class GoldDimProduct(BaseModel):
    """Gold dim_product record — SCD Type 2 product dimension."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    product_sk: int
    product_id: int
    title: str | None = None
    price: Decimal | None = None
    category: str | None = None
    category_sk: int = -1
    description: str | None = None
    image_url: str | None = None
    rating_rate: float | None = None
    rating_count: int | None = None
    _is_current: bool = True
    _valid_from: date | None = None
    _valid_to: date | None = None
    _gold_created_at: datetime | None = None
