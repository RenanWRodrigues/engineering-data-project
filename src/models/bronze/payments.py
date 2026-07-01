from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class BronzePayment(BaseModel):
    """Bronze payment record — derived from DummyJSON cart (completed purchase)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    payment_id: int
    order_id: int
    customer_id: int | None = None
    amount_charged: Decimal | None = None
    original_amount: Decimal | None = None
    discount_amount: Decimal | None = None
    payment_status: str | None = None
    payment_method: str | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _ingestion_date: date | None = None
    _batch_id: str | None = None
    _source: str | None = None
