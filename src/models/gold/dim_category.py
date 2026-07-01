from datetime import datetime

from pydantic import BaseModel, ConfigDict


class GoldDimCategory(BaseModel):
    """Gold dim_category — SCD Type 1 (renames update retroactively)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    category_sk: int
    category_id: str
    category_name: str
    category_slug: str
    _gold_created_at: datetime | None = None
