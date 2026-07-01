from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class BronzeCustomer(BaseModel):
    """Bronze customer record — DummyJSON user with address flattened and metadata added."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    customer_id: int
    first_name: str | None = None
    last_name: str | None = None
    email: str | None = None
    phone: str | None = None
    username: str | None = None
    birth_date_raw: str | None = None
    address_street: str | None = None
    address_city: str | None = None
    address_state: str | None = None
    address_country: str | None = None
    address_postal_code: str | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _ingestion_date: date | None = None
    _batch_id: str | None = None
    _source: str | None = None
