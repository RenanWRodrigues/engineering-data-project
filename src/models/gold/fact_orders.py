from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class GoldFactOrder(BaseModel):
    """Gold fact_orders record — order grain (one row per cart/order)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    order_sk: int
    order_id: int
    customer_sk: int
    order_date_sk: int
    order_date: date | None = None
    subtotal: Decimal | None = None
    discount_amount: Decimal | None = None
    total_amount: Decimal | None = None
    total_products: int | None = None
    total_quantity: int | None = None
    year: int | None = None
    month: int | None = None
    _batch_id: str | None = None
    _gold_created_at: datetime | None = None
