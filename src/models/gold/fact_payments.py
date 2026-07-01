from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class GoldFactPayment(BaseModel):
    """Gold fact_payments record — payment grain (one row per payment transaction)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    payment_sk: int
    order_sk: int
    customer_sk: int
    order_date_sk: int
    order_date: date | None = None
    amount_charged: Decimal | None = None
    original_amount: Decimal | None = None
    discount_amount: Decimal | None = None
    payment_status: str | None = None
    payment_method: str | None = None
    year: int | None = None
    month: int | None = None
    _batch_id: str | None = None
    _gold_created_at: datetime | None = None
