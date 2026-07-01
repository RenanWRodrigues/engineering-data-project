from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class GoldFactOrderItem(BaseModel):
    """Gold fact_order_items — one row per (order, product) line item."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    order_item_sk: int
    order_sk: int
    order_id: int
    product_id: int | None = None
    product_sk: int
    category_sk: int
    order_date_sk: int
    order_date: date
    quantity: int | None = None
    unit_price: Decimal | None = None
    line_subtotal: Decimal | None = None
    discount_percentage: float | None = None
    line_total: Decimal | None = None
    year: int
    month: int
    _batch_id: str | None = None
    _gold_created_at: datetime | None = None
