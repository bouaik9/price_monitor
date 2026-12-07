"""
Fetch layer: a pool of asyncio coroutines pulling SkuJobs off an in-memory
queue, respecting per-domain token buckets, rotating proxies, retrying
transiently-failed requests, and pushing successful results into Redis.

This is the piece that turns "50,000 sequential requests = hours" into
"50,000 requests across ~300 concurrent coroutines = minutes", while never
exceeding the polite-crawl rate any single domain allows.
"""
import asyncio
import logging
import random
from datetime import datetime, timezone

import httpx

from config import (
    GLOBAL_MAX_CONCURRENCY, MAX_RETRIES, BACKOFF_BASE_SECONDS,
)
from models import SkuJob, RawPage
from rate_limiter import TokenBucketRateLimiter, DomainCircuitOpen
from proxy_manager import ProxyManager
from mq.redis_queue import RawPageProducer

logger = logging.getLogger("fetcher")

# Realistic-looking headers reduce (but don't eliminate) fingerprint mismatches.
DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class FetchWorkerPool:
    def __init__(
        self,
        job_queue: asyncio.Queue,
        rate_limiter: TokenBucketRateLimiter,
        proxy_manager: ProxyManager,
        producer: RawPageProducer,
        pool_size: int = GLOBAL_MAX_CONCURRENCY,
    ):
        self.job_queue = job_queue
        self.rate_limiter = rate_limiter
        self.proxy_manager = proxy_manager
        self.producer = producer
        self.pool_size = pool_size
        self._global_sem = asyncio.Semaphore(pool_size)
        self._client: httpx.AsyncClient | None = None

    async def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            # One shared client: connection pooling/keep-alive across all workers.
            # http2=True helps blend in with real browser traffic on sites that support it.
            self._client = httpx.AsyncClient(
                http2=True,
                timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
                limits=httpx.Limits(max_connections=self.pool_size, max_keepalive_connections=100),
            )
        return self._client

    async def run(self, num_workers: int = GLOBAL_MAX_CONCURRENCY):
        """Spin up `num_workers` coroutines all pulling from the same job queue."""
        workers = [asyncio.create_task(self._worker_loop(i)) for i in range(num_workers)]
        await self.job_queue.join()          # wait until all jobs processed
        for w in workers:
            w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
        if self._client:
            await self._client.aclose()

    async def _worker_loop(self, worker_id: int):
        while True:
            job: SkuJob = await self.job_queue.get()
            try:
                await self._process_job(job)
            except Exception:
                logger.exception("worker %d failed on sku %s", worker_id, job.sku_id)
            finally:
                self.job_queue.task_done()

    async def _process_job(self, job: SkuJob):
        try:
            slot = await self.rate_limiter.acquire(job.domain)
        except DomainCircuitOpen:
            # Domain is cooling down after too many blocks — requeue for next cycle
            logger.warning("skipping %s, circuit open for %s", job.sku_id, job.domain)
            return

        async with self._global_sem, slot:
            await self._fetch_with_retries(job)

    async def _fetch_with_retries(self, job: SkuJob):
        client = await self._get_client()
        proxy_url = self.proxy_manager.get_proxy()

        for attempt in range(MAX_RETRIES + 1):
            try:
                response = await client.get(
                    str(job.url),
                    headers=DEFAULT_HEADERS,
                    proxy=proxy_url,
                    follow_redirects=True,
                )

                if response.status_code in RETRYABLE_STATUS_CODES:
                    raise httpx.HTTPStatusError(
                        f"retryable status {response.status_code}",
                        request=response.request, response=response,
                    )

                self.rate_limiter.record_result(job.domain, success=True)
                if proxy_url:
                    self.proxy_manager.report_success(proxy_url)

                raw = RawPage(
                    sku_id=job.sku_id,
                    retailer=job.retailer,
                    url=str(job.url),
                    fetched_at=datetime.now(timezone.utc),
                    status_code=response.status_code,
                    content_type=response.headers.get("content-type", ""),
                    body=response.text,
                    proxy_used=proxy_url,
                )
                await self.producer.push(raw)
                return

            except (httpx.HTTPStatusError, httpx.TransportError, httpx.TimeoutException) as e:
                self.rate_limiter.record_result(job.domain, success=False)
                blocked = isinstance(e, httpx.HTTPStatusError) and e.response.status_code in (403, 429)
                if proxy_url:
                    self.proxy_manager.report_failure(proxy_url, blocked=blocked)

                if attempt == MAX_RETRIES:
                    logger.error("giving up on %s after %d attempts: %s", job.sku_id, attempt + 1, e)
                    return

                backoff = BACKOFF_BASE_SECONDS * (2 ** attempt) + random.uniform(0, 1)
                await asyncio.sleep(backoff)
                proxy_url = self.proxy_manager.get_proxy()  # rotate proxy on retry
