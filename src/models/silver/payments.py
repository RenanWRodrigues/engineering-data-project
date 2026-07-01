from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class SilverPayment(BaseModel):
    """Silver payment record — cleaned and validated, ready for Gold promotion."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    payment_id: int
    order_id: int
    customer_id: int | None = None
    amount_charged: Decimal
    original_amount: Decimal | None = None
    discount_amount: Decimal | None = None
    payment_status: str
    payment_method: str
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _batch_id: str | None = None
    _source: str | None = None
    _is_valid: bool = True
    _dq_flags: list[str] = []
    _silver_processed_at: datetime | None = None
    _silver_date: date | None = None
