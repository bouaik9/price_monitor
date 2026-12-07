"""
Process entrypoint. In production you'd typically run this split across
at least two deployable units (fetch service vs. processing service) so
each scales independently — a proxy-bound fetch fleet and a CPU-bound
processing fleet have very different scaling curves. This file wires both
together for local/dev use; see the --role flag to run them separately.
"""
import argparse
import asyncio
import logging

from config import GLOBAL_MAX_CONCURRENCY
from ingestion.fetcher import FetchWorkerPool
from ingestion.scheduler import run_forever
from mq.redis_queue import RawPageProducer
from processing.worker import run_worker_pool
from proxy_manager import ProxyManager
from rate_limiter import TokenBucketRateLimiter
from storage.parquet_writer import ParquetWriter
from storage.polars_pipeline import MicroBatchAggregator
from storage.postgres_writer import PostgresWriter

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

# Load from a proxy provider's API in production; placeholder list for local dev.
PROXY_LIST = [
    "http://user:pass@proxy1.provider.com:8000",
    "http://user:pass@proxy2.provider.com:8000",
]


async def run_ingestion(csv_path: str):
    rate_limiter = TokenBucketRateLimiter()
    proxy_manager = ProxyManager(PROXY_LIST)
    producer = RawPageProducer()

    def pool_factory(job_queue):
        return FetchWorkerPool(job_queue, rate_limiter, proxy_manager, producer)

    await run_forever(csv_path, pool_factory)


async def run_processing(num_workers: int = 8):
    postgres = PostgresWriter()
    await postgres.connect()
    parquet = ParquetWriter()
    aggregator = MicroBatchAggregator(postgres, parquet)

    asyncio.create_task(aggregator.start_periodic_flush())
    await run_worker_pool(num_workers, aggregator)


async def run_all(csv_path: str, num_processing_workers: int = 8):
    await asyncio.gather(
        run_ingestion(csv_path),
        run_processing(num_processing_workers),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--skus", default="skus.csv", help="CSV of sku_id,url,priority")
    parser.add_argument("--role", choices=["all", "ingest", "process"], default="all")
    parser.add_argument("--processing-workers", type=int, default=8)
    args = parser.parse_args()

    if args.role == "ingest":
        asyncio.run(run_ingestion(args.skus))
    elif args.role == "process":
        asyncio.run(run_processing(args.processing_workers))
    else:
        asyncio.run(run_all(args.skus, args.processing_workers))
