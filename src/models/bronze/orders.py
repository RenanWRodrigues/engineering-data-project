from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class BronzeOrderItem(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int | None = None
    title: str | None = None
    price: float | None = None
    quantity: int | None = None
    total: float | None = None
    discountPercentage: float | None = None
    discountedTotal: float | None = None


class BronzeOrder(BaseModel):
    """Bronze order record — raw cart from DummyJSON with metadata columns added."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    order_id: int
    customer_id: int | None = None
    order_items: list[BronzeOrderItem] = []
    total: float | None = None
    discounted_total: float | None = None
    total_products: int | None = None
    total_quantity: int | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _ingestion_date: date | None = None
    _batch_id: str | None = None
    _source: str | None = None
