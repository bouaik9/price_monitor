"""
Per-domain async token-bucket rate limiter with a circuit breaker.

Why token bucket over a plain semaphore: a semaphore only caps *concurrency*,
not *rate*. 40 concurrent requests that each take 50ms would still blast a
domain with 800 req/s. A token bucket caps sustained throughput while still
allowing short bursts (useful when a domain has been idle and its bucket is full).
"""
import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass, field

from config import DomainLimit, get_domain_limit, CIRCUIT_BREAKER_ERROR_RATE, \
    CIRCUIT_BREAKER_WINDOW, CIRCUIT_BREAKER_COOLDOWN_SECONDS


class DomainCircuitOpen(Exception):
    """Raised when a domain's circuit breaker is tripped — caller should skip."""


@dataclass
class _BucketState:
    tokens: float
    last_refill: float
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    concurrency_sem: asyncio.Semaphore = None
    recent_results: deque = field(default_factory=lambda: deque(maxlen=CIRCUIT_BREAKER_WINDOW))
    circuit_open_until: float = 0.0


class TokenBucketRateLimiter:
    """One instance shared process-wide; manages a bucket per domain."""

    def __init__(self):
        self._buckets: dict[str, _BucketState] = {}
        self._buckets_lock = asyncio.Lock()

    async def _get_bucket(self, domain: str) -> tuple[_BucketState, DomainLimit]:
        limit = get_domain_limit(domain)
        async with self._buckets_lock:
            bucket = self._buckets.get(domain)
            if bucket is None:
                bucket = _BucketState(
                    tokens=limit.burst,
                    last_refill=time.monotonic(),
                    concurrency_sem=asyncio.Semaphore(limit.max_concurrency),
                )
                self._buckets[domain] = bucket
            return bucket, limit

    def _refill(self, bucket: _BucketState, limit: DomainLimit) -> None:
        now = time.monotonic()
        elapsed = now - bucket.last_refill
        bucket.tokens = min(limit.burst, bucket.tokens + elapsed * limit.requests_per_second)
        bucket.last_refill = now

    async def acquire(self, domain: str):
        """
        Usage (acquire() is a coroutine that returns an async context manager):
            slot = await limiter.acquire("www.amazon.com")
            async with slot:
                await fetch(...)
        Blocks until a token is available AND a concurrency slot is free.
        Raises DomainCircuitOpen if the domain is in cooldown.
        """
        bucket, limit = await self._get_bucket(domain)

        if time.monotonic() < bucket.circuit_open_until:
            raise DomainCircuitOpen(f"{domain} circuit open, cooling down")

        # Wait for a concurrency slot first (bounded in-flight requests/domain)
        await bucket.concurrency_sem.acquire()
        try:
            async with bucket.lock:
                while True:
                    self._refill(bucket, limit)
                    if bucket.tokens >= 1:
                        bucket.tokens -= 1
                        break
                    # Not enough tokens yet — sleep until roughly one more is available
                    wait_s = (1 - bucket.tokens) / limit.requests_per_second
                    await asyncio.sleep(wait_s)

            # Jitter: never fire requests at perfectly uniform intervals
            jitter_ms = random.uniform(limit.min_jitter_ms, limit.max_jitter_ms)
            await asyncio.sleep(jitter_ms / 1000)
        except Exception:
            bucket.concurrency_sem.release()
            raise

        return _AcquiredSlot(self, domain, bucket)

    def record_result(self, domain: str, success: bool) -> None:
        """Call after each request completes to feed the circuit breaker."""
        bucket = self._buckets.get(domain)
        if bucket is None:
            return
        bucket.recent_results.append(success)
        if len(bucket.recent_results) >= CIRCUIT_BREAKER_WINDOW:
            error_rate = 1 - (sum(bucket.recent_results) / len(bucket.recent_results))
            if error_rate >= CIRCUIT_BREAKER_ERROR_RATE:
                bucket.circuit_open_until = time.monotonic() + CIRCUIT_BREAKER_COOLDOWN_SECONDS
                bucket.recent_results.clear()


class _AcquiredSlot:
    """Returned by acquire(); releases the concurrency semaphore on exit.
    Used as: `async with limiter.acquire(domain) as slot: ...`"""

    def __init__(self, limiter: TokenBucketRateLimiter, domain: str, bucket: _BucketState):
        self._limiter = limiter
        self._domain = domain
        self._bucket = bucket

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._bucket.concurrency_sem.release()
        return False
