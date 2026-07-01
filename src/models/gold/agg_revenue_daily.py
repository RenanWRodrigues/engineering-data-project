from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class GoldAggRevenueDaily(BaseModel):
    """Gold agg_revenue_daily — one row per calendar day, pre-aggregated from fact_orders."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    agg_date: date
    year: int
    total_revenue: Decimal
    gross_revenue: Decimal
    total_discount: Decimal
    total_orders: int
    total_items: int
    avg_order_value: Decimal
    _gold_created_at: datetime | None = None
