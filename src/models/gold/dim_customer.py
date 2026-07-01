from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class GoldDimCustomer(BaseModel):
    """Gold dim_customer record — SCD Type 2 customer dimension."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    customer_sk: int
    customer_id: int
    first_name: str | None = None
    last_name: str | None = None
    full_name: str | None = None
    email: str | None = None
    phone: str | None = None
    username: str | None = None
    birth_date: date | None = None
    city: str | None = None
    state: str | None = None
    country: str | None = None
    postal_code: str | None = None
    _is_current: bool = True
    _valid_from: date | None = None
    _valid_to: date | None = None
    _gold_created_at: datetime | None = None
