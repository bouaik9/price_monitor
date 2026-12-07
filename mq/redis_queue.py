"""
Redis Streams is used instead of a plain Redis list because it gives:
  - Consumer groups: N processing workers share the stream, each message
    delivered to exactly one worker in the group.
  - Durability + replay: XPENDING/XCLAIM let a crashed worker's unacked
    messages be picked up by another worker instead of being lost.
  - Approximate capping (MAXLEN ~): bounds memory without an extra reaper job.
"""
import json
from datetime import datetime
from typing import AsyncIterator

import redis.asyncio as redis

from config import REDIS_URL, RAW_STREAM_KEY, RAW_STREAM_CONSUMER_GROUP, RAW_STREAM_MAXLEN
from models import RawPage


def _serialize(raw: RawPage) -> dict:
    payload = raw.model_dump()
    payload["fetched_at"] = raw.fetched_at.isoformat()
    payload["retailer"] = raw.retailer.value
    # Redis Streams fields must be strings/bytes; JSON-encode the body separately
    # to avoid issues with embedded newlines/binary-ish HTML content.
    return {"payload": json.dumps(payload)}


def _deserialize(fields: dict) -> RawPage:
    data = json.loads(fields[b"payload"] if b"payload" in fields else fields["payload"])
    data["fetched_at"] = datetime.fromisoformat(data["fetched_at"])
    return RawPage(**data)


class RawPageProducer:
    """Used by fetch workers to push raw pages onto the stream."""

    def __init__(self, redis_url: str = REDIS_URL):
        self._redis = redis.from_url(redis_url)

    async def push(self, raw: RawPage) -> None:
        await self._redis.xadd(
            RAW_STREAM_KEY,
            _serialize(raw),
            maxlen=RAW_STREAM_MAXLEN,
            approximate=True,   # ~ trims lazily, much cheaper than exact trimming
        )

    async def close(self):
        await self._redis.aclose()


class RawPageConsumer:
    """Used by processing workers. Each worker instance should have a unique
    `consumer_name` (e.g. hostname + pid) within the shared consumer group."""

    def __init__(self, consumer_name: str, redis_url: str = REDIS_URL,
                 group: str = RAW_STREAM_CONSUMER_GROUP, batch_size: int = 100,
                 block_ms: int = 5000):
        self._redis = redis.from_url(redis_url)
        self.consumer_name = consumer_name
        self.group = group
        self.batch_size = batch_size
        self.block_ms = block_ms

    async def ensure_group(self):
        try:
            await self._redis.xgroup_create(
                RAW_STREAM_KEY, self.group, id="0", mkstream=True
            )
        except redis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise  # group already exists — fine

    async def read_batch(self) -> list[tuple[str, RawPage]]:
        """Returns list of (message_id, RawPage). Caller must ack() after processing."""
        resp = await self._redis.xreadgroup(
            groupname=self.group,
            consumername=self.consumer_name,
            streams={RAW_STREAM_KEY: ">"},
            count=self.batch_size,
            block=self.block_ms,
        )
        if not resp:
            return []
        _, messages = resp[0]
        out = []
        for msg_id, fields in messages:
            try:
                out.append((msg_id, _deserialize(fields)))
            except Exception:
                # Malformed message — ack it so it doesn't block the group forever,
                # but log it somewhere durable in production (dead-letter stream).
                await self.ack(msg_id)
        return out

    async def ack(self, msg_id: str) -> None:
        await self._redis.xack(RAW_STREAM_KEY, self.group, msg_id)

    async def reclaim_stale(self, min_idle_ms: int = 60_000) -> list[tuple[str, RawPage]]:
        """Recover messages that were delivered to a worker that crashed
        before acking. Call periodically from a maintenance task."""
        claimed = await self._redis.xautoclaim(
            RAW_STREAM_KEY, self.group, self.consumer_name,
            min_idle_time=min_idle_ms, start_id="0",
        )
        _, messages, _ = claimed
        return [(msg_id, _deserialize(fields)) for msg_id, fields in messages]

    async def close(self):
        await self._redis.aclose()
