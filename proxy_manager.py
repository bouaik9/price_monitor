"""
Rotating proxy pool. Picks the least-recently-used healthy proxy per
request and quarantines proxies that get blocked/CAPTCHA'd until they cool down.

In production, back this with a real provider (Bright Data, Oxylabs, Smartproxy,
residential/ISP pools) rather than a hardcoded list — datacenter IPs get
fingerprinted and banned fast by Cloudflare/Akamai.
"""
import random
import time
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class ProxyHealth:
    address: str               # e.g. "http://user:pass@proxy1.provider.com:8000"
    fail_count: int = 0
    quarantined_until: float = 0.0
    last_used: float = 0.0


class ProxyManager:
    def __init__(self, proxies: list[str], quarantine_seconds: int = 600,
                 fail_threshold: int = 3):
        self._pool: dict[str, ProxyHealth] = {
            p: ProxyHealth(address=p) for p in proxies
        }
        self._quarantine_seconds = quarantine_seconds
        self._fail_threshold = fail_threshold

    def get_proxy(self) -> Optional[str]:
        """Return the least-recently-used healthy proxy, or None if pool is empty
        (caller should then fall back to direct/no proxy or fail the job)."""
        now = time.monotonic()
        healthy = [p for p in self._pool.values() if p.quarantined_until <= now]
        if not healthy:
            return None
        # Least-recently-used with a little randomness to avoid thundering herd
        healthy.sort(key=lambda p: p.last_used)
        candidate = random.choice(healthy[: max(1, len(healthy) // 4)])
        candidate.last_used = now
        return candidate.address

    def report_success(self, proxy: str) -> None:
        health = self._pool.get(proxy)
        if health:
            health.fail_count = 0

    def report_failure(self, proxy: str, blocked: bool = False) -> None:
        health = self._pool.get(proxy)
        if not health:
            return
        health.fail_count += 1
        if blocked or health.fail_count >= self._fail_threshold:
            health.quarantined_until = time.monotonic() + self._quarantine_seconds
            health.fail_count = 0

    def pool_size(self) -> int:
        return len(self._pool)

    def healthy_count(self) -> int:
        now = time.monotonic()
        return sum(1 for p in self._pool.values() if p.quarantined_until <= now)
