"""
Schemas shared across the pipeline. Using pydantic for validation at the
ingestion/parsing boundary; Polars operates on plain dicts/DataFrames
downstream for speed.
"""
from datetime import datetime
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, HttpUrl


class Retailer(str, Enum):
    AMAZON = "amazon"
    WALMART = "walmart"
    TARGET = "target"
    OTHER = "other"


class StockStatus(str, Enum):
    IN_STOCK = "in_stock"
    OUT_OF_STOCK = "out_of_stock"
    LIMITED = "limited"
    PREORDER = "preorder"
    UNKNOWN = "unknown"


class SkuJob(BaseModel):
    """One unit of work handed to a fetch worker."""
    sku_id: str
    retailer: Retailer
    url: HttpUrl
    domain: str                      # derived from url, used for rate limiting
    priority: int = 0                # higher = fetched sooner within a cycle


class RawPage(BaseModel):
    """What the fetcher pushes into the Redis stream — unparsed payload
    plus enough metadata for the processor to know how to parse it."""
    sku_id: str
    retailer: Retailer
    url: str
    fetched_at: datetime
    status_code: int
    content_type: str
    body: str                        # HTML or JSON text
    proxy_used: Optional[str] = None


class NormalizedRecord(BaseModel):
    """Output of parsing + normalization — one row per SKU observation.
    This is the schema that flows into the Polars micro-batch buffer."""
    sku_id: str
    retailer: Retailer
    observed_at: datetime
    title: str
    price: float
    currency: str = "USD"
    list_price: Optional[float] = None      # pre-discount price, if shown
    discount_code: Optional[str] = None
    stock_status: StockStatus
    seller_name: Optional[str] = None
    seller_is_buybox: Optional[bool] = None  # e.g. Amazon Buy Box ownership
    variant_attributes: dict = Field(default_factory=dict)  # {"size": "M", "color": "blue"}
    raw_source_url: str


class PriceAlert(BaseModel):
    sku_id: str
    retailer: Retailer
    alert_type: str          # "price_drop" | "price_rise" | "stock_change" | "seller_change"
    previous_value: str
    new_value: str
    detected_at: datetime
