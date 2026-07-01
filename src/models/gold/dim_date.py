from datetime import date, datetime

from pydantic import BaseModel, ConfigDict


class GoldDimDate(BaseModel):
    """Gold dim_date — static date spine from 2020 to 2030."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date_sk: int
    date: date
    year: int
    quarter: int
    month: int
    month_name: str
    month_name_short: str
    week_of_year: int
    day_of_month: int
    day_of_week: int
    day_of_week_name: str
    is_weekend: bool
    is_leap_year: bool
    _gold_created_at: datetime | None = None
