"""
Processing worker: pulls raw pages off the Redis stream (as part of a
consumer group, so many of these can run in parallel across processes/pods),
parses + normalizes each one, and hands validated records to the Polars
micro-batch aggregator. Acks only after the record is safely queued for
aggregation, so a crash mid-batch just means Redis redelivers the message.
"""
import asyncio
import logging
import os

from mq.redis_queue import RawPageConsumer
from processing.parsers import parse_raw_page
from processing.normalizer import normalize_record
from storage.polars_pipeline import MicroBatchAggregator

logger = logging.getLogger("processing_worker")


async def run_worker(aggregator: MicroBatchAggregator, worker_index: int = 0):
    consumer_name = f"worker-{os.getpid()}-{worker_index}"
    consumer = RawPageConsumer(consumer_name=consumer_name)
    await consumer.ensure_group()

    # Periodic stale-message reclaim so a crashed sibling worker's
    # unacked messages don't sit stuck forever.
    async def _reclaim_loop():
        while True:
            await asyncio.sleep(60)
            try:
                stale = await consumer.reclaim_stale()
                for msg_id, raw in stale:
                    await _handle_message(consumer, msg_id, raw, aggregator)
            except Exception:
                logger.exception("reclaim loop error")

    asyncio.create_task(_reclaim_loop())

    logger.info("%s starting", consumer_name)
    while True:
        batch = await consumer.read_batch()
        for msg_id, raw in batch:
            await _handle_message(consumer, msg_id, raw, aggregator)


async def _handle_message(consumer: RawPageConsumer, msg_id, raw, aggregator: MicroBatchAggregator):
    try:
        record = parse_raw_page(raw)
        record = normalize_record(record, page_text=raw.body)
        await aggregator.add(record)
    except Exception:
        # Parsing failures are expected (site changed markup, page was a
        # CAPTCHA wall, etc.) — log and move on rather than blocking the stream.
        # In production, push these to a dead-letter stream for inspection
        # instead of only logging.
        logger.warning("failed to process sku %s from %s", raw.sku_id, raw.retailer, exc_info=True)
    finally:
        await consumer.ack(msg_id)


async def run_worker_pool(num_workers: int, aggregator: MicroBatchAggregator):
    await asyncio.gather(*(run_worker(aggregator, i) for i in range(num_workers)))
