from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class BronzeProduct(BaseModel):
    """Bronze product record — FakeStore raw data with metadata columns added."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    product_id: int
    title: str | None = None
    price: float | None = None
    description: str | None = None
    category: str | None = None
    image_url: str | None = None
    rating_rate: float | None = None
    rating_count: int | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _ingestion_date: date | None = None
    _batch_id: str | None = None
    _source: str | None = None
