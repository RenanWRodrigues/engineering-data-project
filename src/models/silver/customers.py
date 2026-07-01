from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class SilverCustomer(BaseModel):
    """Silver customer record — normalized names, parsed dates, DQ-validated."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    customer_id: int
    first_name: str | None = None
    last_name: str | None = None
    full_name: str | None = None
    email: str | None = None
    phone: str | None = None
    username: str | None = None
    birth_date: date | None = None
    address_street: str | None = None
    address_city: str | None = None
    address_state: str | None = None
    address_country: str | None = None
    address_postal_code: str | None = None
    _row_hash: str | None = None
    _bronze_ingested_at: datetime | None = None
    _batch_id: str | None = None
    _source: str | None = None
    _is_valid: bool = True
    _dq_flags: list[str] = []
    _silver_processed_at: datetime | None = None
    _silver_date: date | None = None
