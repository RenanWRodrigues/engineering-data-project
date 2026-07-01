from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class SilverOrder(BaseModel):
    """Silver order record — cleaned, deduplicated, DQ-validated."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    order_id: int
    customer_id: int | None = None
    subtotal: Decimal | None = None
    total_amount: Decimal | None = None
    discount_amount: Decimal | None = None
    total_products: int | None = None
    total_quantity: int | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _batch_id: str | None = None
    _source: str | None = None
    _is_valid: bool = True
    _dq_flags: list[str] = []
    _silver_processed_at: datetime | None = None
    _silver_date: date | None = None
