from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class SilverProduct(BaseModel):
    """Silver product record — cleaned, deduplicated, DQ-validated."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    product_id: int
    title: str | None = None
    price: Decimal | None = None
    description: str | None = None
    category: str | None = None
    image_url: str | None = None
    rating_rate: float | None = None
    rating_count: int | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _batch_id: str | None = None
    _source: str | None = None
    _is_valid: bool = True
    _dq_flags: list[str] = []
    _silver_processed_at: datetime | None = None
    _silver_date: date | None = None
