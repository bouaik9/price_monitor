"""
Postgres holds only *current state* (one row per SKU) plus the alert log —
it is the OLTP side, queried by dashboards/APIs for "what's the price right
now", not for historical trend analysis (that's what the Parquet lake is for).

Uses asyncpg directly with executemany-style batched upserts rather than an
ORM, since this runs in the hot micro-batch flush path and needs to stay fast.
"""
import asyncpg
import polars as pl

from config import POSTGRES_DSN
from models import PriceAlert

UPSERT_SQL = """
INSERT INTO current_prices (
    sku_id, retailer, title, price, currency, list_price,
    discount_code, stock_status, seller_name, seller_is_buybox,
    variant_attributes, observed_at, raw_source_url
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13)
ON CONFLICT (sku_id) DO UPDATE SET
    title = EXCLUDED.title,
    price = EXCLUDED.price,
    currency = EXCLUDED.currency,
    list_price = EXCLUDED.list_price,
    discount_code = EXCLUDED.discount_code,
    stock_status = EXCLUDED.stock_status,
    seller_name = EXCLUDED.seller_name,
    seller_is_buybox = EXCLUDED.seller_is_buybox,
    variant_attributes = EXCLUDED.variant_attributes,
    observed_at = EXCLUDED.observed_at,
    raw_source_url = EXCLUDED.raw_source_url
WHERE current_prices.observed_at < EXCLUDED.observed_at;  -- ignore out-of-order late arrivals
"""

INSERT_ALERT_SQL = """
INSERT INTO price_alerts (sku_id, retailer, alert_type, previous_value, new_value, detected_at)
VALUES ($1, $2, $3, $4, $5, $6);
"""

SELECT_CURRENT_SQL = """
SELECT sku_id, price, stock_status, seller_name
FROM current_prices
WHERE sku_id = ANY($1::text[]);
"""


class PostgresWriter:
    def __init__(self):
        self._pool: asyncpg.Pool | None = None

    async def connect(self):
        self._pool = await asyncpg.create_pool(dsn=POSTGRES_DSN, min_size=2, max_size=20)

    async def close(self):
        if self._pool:
            await self._pool.close()

    async def get_current_prices(self, sku_ids: list[str]) -> dict:
        if not sku_ids:
            return {}
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(SELECT_CURRENT_SQL, sku_ids)
        return {
            r["sku_id"]: {
                "price": float(r["price"]),
                "stock_status": r["stock_status"],
                "seller_name": r["seller_name"],
            }
            for r in rows
        }

    async def upsert_current_prices(self, df: pl.DataFrame) -> None:
        import json
        records = [
            (
                r["sku_id"], r["retailer"], r["title"], r["price"], r["currency"],
                r.get("list_price"), r.get("discount_code"), r["stock_status"],
                r.get("seller_name"), r.get("seller_is_buybox"),
                json.dumps(r.get("variant_attributes") or {}),
                r["observed_at"], r["raw_source_url"],
            )
            for r in df.iter_rows(named=True)
        ]
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(UPSERT_SQL, records)

    async def insert_alerts(self, alerts: list[PriceAlert]) -> None:
        records = [
            (a.sku_id, a.retailer.value, a.alert_type, a.previous_value,
             a.new_value, a.detected_at)
            for a in alerts
        ]
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await conn.executemany(INSERT_ALERT_SQL, records)
