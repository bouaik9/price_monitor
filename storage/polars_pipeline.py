"""
Buffers NormalizedRecords in memory and flushes on size OR time threshold
(whichever comes first) into a Polars DataFrame for vectorized processing:
  - dedupe (keep latest observation per SKU within the batch)
  - compute price delta vs. last-known price (held in Postgres)
  - flag price/stock/seller-change alerts
  - hand off the batch to both sinks: Parquet (raw history) and
    Postgres (current-state upsert + alerts)

Polars over pandas here because this runs continuously in a hot loop
(every few seconds, thousands of rows) and Polars' multithreaded Rust
engine keeps this cheap without fighting the GIL against the async I/O
happening elsewhere in the same process.
"""
import asyncio
import time
from datetime import datetime, timezone

import polars as pl

from config import MICRO_BATCH_MAX_ROWS, MICRO_BATCH_MAX_SECONDS, \
    PRICE_DROP_ALERT_PCT, PRICE_RISE_ALERT_PCT
from models import NormalizedRecord, PriceAlert
from storage.postgres_writer import PostgresWriter
from storage.parquet_writer import ParquetWriter


class MicroBatchAggregator:
    def __init__(self, postgres: PostgresWriter, parquet: ParquetWriter):
        self._buffer: list[dict] = []
        self._lock = asyncio.Lock()
        self._last_flush = time.monotonic()
        self._postgres = postgres
        self._parquet = parquet
        self._flush_task: asyncio.Task | None = None

    async def add(self, record: NormalizedRecord) -> None:
        async with self._lock:
            self._buffer.append(record.model_dump())
            should_flush = (
                len(self._buffer) >= MICRO_BATCH_MAX_ROWS
                or (time.monotonic() - self._last_flush) >= MICRO_BATCH_MAX_SECONDS
            )
        if should_flush:
            await self.flush()

    async def start_periodic_flush(self):
        """Ensures a flush happens even during low-traffic periods where the
        row-count threshold might never trip within MICRO_BATCH_MAX_SECONDS."""
        while True:
            await asyncio.sleep(MICRO_BATCH_MAX_SECONDS)
            if (time.monotonic() - self._last_flush) >= MICRO_BATCH_MAX_SECONDS:
                await self.flush()

    async def flush(self) -> None:
        async with self._lock:
            if not self._buffer:
                return
            rows, self._buffer = self._buffer, []
            self._last_flush = time.monotonic()

        df = pl.DataFrame(rows)

        # Dedupe: keep the most recent observation per SKU within this micro-batch
        # (a SKU can legitimately be fetched more than once if a retry landed
        # after the original request also eventually succeeded).
        df = (
            df.sort("observed_at")
              .group_by("sku_id", maintain_order=True)
              .last()
        )

        last_known = await self._postgres.get_current_prices(df["sku_id"].to_list())
        # last_known: dict[sku_id -> {"price": float, "stock_status": str, "seller_name": str}]

        alerts = self._compute_alerts(df, last_known)

        # Raw micro-batch goes to Parquet unmodified — this is the historical
        # record; current-state table only ever holds the latest row per SKU.
        await self._parquet.append(df)
        await self._postgres.upsert_current_prices(df)
        if alerts:
            await self._postgres.insert_alerts(alerts)

    def _compute_alerts(self, df: pl.DataFrame, last_known: dict) -> list[PriceAlert]:
        alerts: list[PriceAlert] = []
        for row in df.iter_rows(named=True):
            prev = last_known.get(row["sku_id"])
            if prev is None:
                continue  # first time seeing this SKU, nothing to compare against

            prev_price = prev.get("price")
            if prev_price and prev_price > 0:
                pct_change = (row["price"] - prev_price) / prev_price
                if pct_change <= -PRICE_DROP_ALERT_PCT:
                    alerts.append(PriceAlert(
                        sku_id=row["sku_id"], retailer=row["retailer"],
                        alert_type="price_drop",
                        previous_value=f"{prev_price:.2f}",
                        new_value=f"{row['price']:.2f}",
                        detected_at=datetime.now(timezone.utc),
                    ))
                elif pct_change >= PRICE_RISE_ALERT_PCT:
                    alerts.append(PriceAlert(
                        sku_id=row["sku_id"], retailer=row["retailer"],
                        alert_type="price_rise",
                        previous_value=f"{prev_price:.2f}",
                        new_value=f"{row['price']:.2f}",
                        detected_at=datetime.now(timezone.utc),
                    ))

            if prev.get("stock_status") and prev["stock_status"] != row["stock_status"]:
                alerts.append(PriceAlert(
                    sku_id=row["sku_id"], retailer=row["retailer"],
                    alert_type="stock_change",
                    previous_value=prev["stock_status"],
                    new_value=row["stock_status"],
                    detected_at=datetime.now(timezone.utc),
                ))

            if prev.get("seller_name") and row.get("seller_name") \
                    and prev["seller_name"] != row["seller_name"]:
                alerts.append(PriceAlert(
                    sku_id=row["sku_id"], retailer=row["retailer"],
                    alert_type="seller_change",
                    previous_value=prev["seller_name"],
                    new_value=row["seller_name"],
                    detected_at=datetime.now(timezone.utc),
                ))
        return alerts
