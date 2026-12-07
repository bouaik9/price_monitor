"""
Drives one crawl cycle: load the SKU catalog, turn each row into a SkuJob,
push all jobs into the shared asyncio.Queue that the fetch worker pool
drains, then sleep until the next 15-minute mark.

Loading 50k rows and enqueueing them is cheap (milliseconds); the actual
cycle time is bounded by the fetch pool's throughput, which is what
rate_limiter.py and fetcher.py's concurrency exist to maximize safely.
"""
import asyncio
import csv
import logging
import time
from urllib.parse import urlparse

from config import CYCLE_INTERVAL_SECONDS, GLOBAL_MAX_CONCURRENCY
from models import SkuJob, Retailer

logger = logging.getLogger("scheduler")

RETAILER_BY_DOMAIN = {
    "www.amazon.com": Retailer.AMAZON,
    "www.walmart.com": Retailer.WALMART,
    "www.target.com": Retailer.TARGET,
}


def load_sku_jobs(csv_path: str) -> list[SkuJob]:
    """CSV expected columns: sku_id,url[,priority]"""
    jobs = []
    with open(csv_path, newline="") as f:
        for row in csv.DictReader(f):
            domain = urlparse(row["url"]).netloc
            retailer = RETAILER_BY_DOMAIN.get(domain, Retailer.OTHER)
            jobs.append(SkuJob(
                sku_id=row["sku_id"],
                retailer=retailer,
                url=row["url"],
                domain=domain,
                priority=int(row.get("priority", 0)),
            ))
    return jobs


async def run_forever(csv_path: str, worker_pool_factory):
    """
    worker_pool_factory: callable() -> FetchWorkerPool, so a fresh queue/pool
    is built each cycle (avoids stale semaphore/state carrying over).
    """
    while True:
        cycle_start = time.monotonic()
        jobs = load_sku_jobs(csv_path)
        logger.info("cycle start: %d SKUs to crawl", len(jobs))

        # Higher-priority SKUs (e.g. competitor hero products) get fetched first
        jobs.sort(key=lambda j: -j.priority)

        job_queue: asyncio.Queue = asyncio.Queue()
        for job in jobs:
            job_queue.put_nowait(job)

        pool = worker_pool_factory(job_queue)
        await pool.run(num_workers=min(GLOBAL_MAX_CONCURRENCY, max(50, len(jobs) // 100)))

        elapsed = time.monotonic() - cycle_start
        logger.info("cycle complete in %.1fs", elapsed)

        sleep_for = max(0, CYCLE_INTERVAL_SECONDS - elapsed)
        if elapsed > CYCLE_INTERVAL_SECONDS:
            logger.warning(
                "cycle took %.1fs, longer than the %ds interval — "
                "increase concurrency or shard across more machines",
                elapsed, CYCLE_INTERVAL_SECONDS,
            )
        await asyncio.sleep(sleep_for)
