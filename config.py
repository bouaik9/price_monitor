"""
Central configuration: rate limits, concurrency caps, retailer registry,
and connection settings. In production, load these from env vars / a
config service instead of hardcoding.
"""
import os
from dataclasses import dataclass, field
from typing import Dict


@dataclass(frozen=True)
class DomainLimit:
    """Token-bucket parameters for one retailer domain."""
    requests_per_second: float     # steady-state refill rate
    burst: int                     # max tokens (allows short bursts)
    max_concurrency: int           # hard cap on in-flight requests to this domain
    min_jitter_ms: int = 50        # randomized delay floor between requests
    max_jitter_ms: int = 400       # randomized delay ceiling


# Tune these against observed block/CAPTCHA rates per site. Start conservative,
# raise slowly while monitoring the error-rate circuit breaker in fetcher.py.
DOMAIN_LIMITS: Dict[str, DomainLimit] = {
    # ─────────────────────────────────────────────
    # US — major retailers / marketplaces
    # ─────────────────────────────────────────────
    "www.amazon.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.walmart.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.target.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.bestbuy.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.homedepot.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.costco.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),

    # ─────────────────────────────────────────────
    # Europe
    # ─────────────────────────────────────────────
    "www.alternate.de": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.mediamarkt.de": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.fnac.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.darty.com": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),
    "www.carrefour.fr": DomainLimit(
        requests_per_second=1.0,
        burst=2,
        max_concurrency=5,
    ),

    # ─────────────────────────────────────────────
    # Middle East / North Africa
    # ─────────────────────────────────────────────
    "www.jumia.ma": DomainLimit(
        requests_per_second=0.5,
        burst=2,
        max_concurrency=3,
    ),
    "www.jumia.eg": DomainLimit(
        requests_per_second=0.5,
        burst=2,
        max_concurrency=3,
    ),
    "www.noon.com": DomainLimit(
        requests_per_second=0.5,
        burst=2,
        max_concurrency=3,
    ),

    # ─────────────────────────────────────────────
    # DEFAULT
    # ─────────────────────────────────────────────
    "DEFAULT": DomainLimit(
        requests_per_second=0.5,
        burst=2,
        max_concurrency=3,
    ),
}

# Global cap across ALL domains combined, regardless of per-domain limits.
GLOBAL_MAX_CONCURRENCY = 300

# How often the scheduler kicks off a full crawl cycle.
CYCLE_INTERVAL_SECONDS = 15 * 60

# Retry/backoff policy for transient failures (timeouts, 429, 503).
MAX_RETRIES = 3
BACKOFF_BASE_SECONDS = 1.5   # exponential: base * 2**attempt, plus jitter

# Circuit breaker: if a domain's rolling error rate exceeds this within
# a sliding window, pause fetching that domain for COOLDOWN_SECONDS.
CIRCUIT_BREAKER_ERROR_RATE = 0.35
CIRCUIT_BREAKER_WINDOW = 50          # last N requests considered
CIRCUIT_BREAKER_COOLDOWN_SECONDS = 300

# Redis
REDIS_URL = os.getenv(
    "REDIS_URL",
    "redis://localhost:6379/0",
)
RAW_STREAM_KEY = "raw_pages"
RAW_STREAM_CONSUMER_GROUP = "parsers"
RAW_STREAM_MAXLEN = 200_000   # approximate cap, prevents unbounded growth

# Postgres
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "postgresql://postgres:postgres@localhost:5432/price_monitor",
)
import os

# S3 / MinIO
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000")
S3_BUCKET = "price-history"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"

# Polars micro-batch aggregation
MICRO_BATCH_MAX_ROWS = 2_000
MICRO_BATCH_MAX_SECONDS = 10   # flush whichever limit hits first

# Alert thresholds
PRICE_DROP_ALERT_PCT = 0.05    # alert if price drops >=5% vs last known
PRICE_RISE_ALERT_PCT = 0.10    # alert if price rises >=10% vs last known


def get_domain_limit(domain: str) -> DomainLimit:
    return DOMAIN_LIMITS.get(domain, DOMAIN_LIMITS["DEFAULT"])
