"""
Rate limiting: inbound (per-tenant) and outbound (per-node).

Uses token bucket for smooth rate limiting with burst support,
plus a semaphore for global concurrency control.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field

logger = logging.getLogger("rpc_pooler.rate_limit")


# ---------------------------------------------------------------------------
# Token Bucket
# ---------------------------------------------------------------------------


@dataclass
class TokenBucket:
    """
    Token bucket rate limiter. Allows smooth rate limiting with configurable
    burst capacity.
    """

    rate: float  # Tokens per second
    capacity: float  # Max tokens (burst size)
    tokens: float = field(init=False)
    last_refill: float = field(init=False)

    def __post_init__(self) -> None:
        self.tokens = self.capacity
        self.last_refill = time.monotonic()

    def _refill(self) -> None:
        """Add tokens based on elapsed time."""
        now = time.monotonic()
        elapsed = now - self.last_refill
        self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
        self.last_refill = now

    def try_acquire(self, tokens: float = 1.0) -> bool:
        """Try to consume tokens. Returns True if allowed."""
        self._refill()
        if self.tokens >= tokens:
            self.tokens -= tokens
            return True
        return False

    @property
    def wait_time(self) -> float:
        """Estimated seconds until a token is available."""
        self._refill()
        if self.tokens >= 1.0:
            return 0.0
        return (1.0 - self.tokens) / self.rate


# ---------------------------------------------------------------------------
# Outbound Rate Limiter (per-node)
# ---------------------------------------------------------------------------


class OutboundLimiter:
    """
    Rate limits outbound requests to individual RPC nodes to avoid
    getting banned or overwhelming them.
    """

    def __init__(
        self,
        max_rps: float = 10.0,
        max_concurrent: int = 5,
        burst_multiplier: float = 2.0,
    ) -> None:
        self.max_rps = max_rps
        self.max_concurrent = max_concurrent
        self.burst_multiplier = burst_multiplier

        self._buckets: dict[str, TokenBucket] = {}
        self._semaphores: dict[str, asyncio.Semaphore] = {}

    def _get_bucket(self, node_id: str) -> TokenBucket:
        if node_id not in self._buckets:
            self._buckets[node_id] = TokenBucket(
                rate=self.max_rps,
                capacity=self.max_rps * self.burst_multiplier,
            )
        return self._buckets[node_id]

    def _get_semaphore(self, node_id: str) -> asyncio.Semaphore:
        if node_id not in self._semaphores:
            self._semaphores[node_id] = asyncio.Semaphore(self.max_concurrent)
        return self._semaphores[node_id]

    def can_send(self, node_id: str) -> bool:
        """Check if we can send a request to this node (rate limit check)."""
        bucket = self._get_bucket(node_id)
        return bucket.try_acquire()

    async def acquire(self, node_id: str) -> bool:
        """
        Acquire both rate limit token and concurrency slot.
        Returns True if acquired, False if rate limited.
        """
        bucket = self._get_bucket(node_id)
        if not bucket.try_acquire():
            return False

        sem = self._get_semaphore(node_id)
        try:
            # Non-blocking semaphore check
            acquired = sem._value > 0  # noqa: SLF001
            if acquired:
                await sem.acquire()
            return acquired
        except Exception:
            return False

    def release(self, node_id: str) -> None:
        """Release the concurrency slot for a node."""
        if node_id in self._semaphores:
            self._semaphores[node_id].release()

    def cleanup_node(self, node_id: str) -> None:
        """Remove tracking for a node that's been pruned."""
        self._buckets.pop(node_id, None)
        self._semaphores.pop(node_id, None)


# ---------------------------------------------------------------------------
# Inbound Rate Limiter (per-tenant / per-IP)
# ---------------------------------------------------------------------------


@dataclass
class TenantLimits:
    """Rate limits for a single tenant/API key."""

    rps: float = 100.0
    daily_limit: int = 10_000
    max_concurrent: int = 50


class InboundLimiter:
    """
    Rate limits inbound requests from clients, keyed by API key or IP.
    """

    def __init__(self, default_limits: TenantLimits | None = None) -> None:
        self.default_limits = default_limits or TenantLimits()
        self._tenant_configs: dict[str, TenantLimits] = {}  # overrides per tenant

        self._buckets: dict[str, TokenBucket] = {}
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._daily_counts: dict[str, int] = {}
        self._daily_reset_time: float = time.monotonic()

    def set_tenant_limits(self, tenant_id: str, limits: TenantLimits) -> None:
        """Configure custom limits for a specific tenant."""
        self._tenant_configs[tenant_id] = limits

    def _get_limits(self, tenant_id: str) -> TenantLimits:
        return self._tenant_configs.get(tenant_id, self.default_limits)

    def _get_bucket(self, tenant_id: str) -> TokenBucket:
        if tenant_id not in self._buckets:
            limits = self._get_limits(tenant_id)
            self._buckets[tenant_id] = TokenBucket(
                rate=limits.rps,
                capacity=limits.rps * 2,  # Allow 2x burst
            )
        return self._buckets[tenant_id]

    def _get_semaphore(self, tenant_id: str) -> asyncio.Semaphore:
        if tenant_id not in self._semaphores:
            limits = self._get_limits(tenant_id)
            self._semaphores[tenant_id] = asyncio.Semaphore(limits.max_concurrent)
        return self._semaphores[tenant_id]

    def _check_daily(self, tenant_id: str) -> bool:
        """Check if tenant is within daily limit."""
        # Reset daily counters every 24h
        now = time.monotonic()
        if now - self._daily_reset_time > 86400:
            self._daily_counts.clear()
            self._daily_reset_time = now

        limits = self._get_limits(tenant_id)
        current = self._daily_counts.get(tenant_id, 0)
        return current < limits.daily_limit

    def check(self, tenant_id: str) -> tuple[bool, str]:
        """
        Check if a request from this tenant is allowed.
        Returns (allowed, reason) where reason explains denial.
        """
        # Daily limit
        if not self._check_daily(tenant_id):
            return False, "daily_limit_exceeded"

        # Rate limit (RPS)
        bucket = self._get_bucket(tenant_id)
        if not bucket.try_acquire():
            return False, "rate_limit_exceeded"

        # Increment daily counter
        self._daily_counts[tenant_id] = self._daily_counts.get(tenant_id, 0) + 1

        return True, ""

    async def acquire_concurrent(self, tenant_id: str) -> bool:
        """Acquire a concurrency slot. Returns True if acquired."""
        sem = self._get_semaphore(tenant_id)
        try:
            return sem._value > 0  # noqa: SLF001
        except Exception:
            return False

    def release_concurrent(self, tenant_id: str) -> None:
        """Release a concurrency slot."""
        if tenant_id in self._semaphores:
            try:
                self._semaphores[tenant_id].release()
            except ValueError:
                pass  # Already released

    def get_retry_after(self, tenant_id: str) -> float:
        """Get Retry-After value in seconds for a rate-limited tenant."""
        bucket = self._get_bucket(tenant_id)
        return max(bucket.wait_time, 1.0)


# ---------------------------------------------------------------------------
# Global Concurrency Limiter
# ---------------------------------------------------------------------------


class GlobalLimiter:
    """
    Global concurrency and request protection for the entire service.
    """

    def __init__(
        self,
        max_concurrent: int = 500,
        request_timeout_s: float = 30.0,
        max_response_bytes: int = 10 * 1024 * 1024,  # 10MB
    ) -> None:
        self.max_concurrent = max_concurrent
        self.request_timeout_s = request_timeout_s
        self.max_response_bytes = max_response_bytes
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._active_count = 0

    @property
    def active_requests(self) -> int:
        return self._active_count

    @property
    def available_slots(self) -> int:
        return self.max_concurrent - self._active_count

    async def acquire(self) -> bool:
        """Try to acquire a global slot. Returns False if at capacity."""
        if self._active_count >= self.max_concurrent:
            return False
        await self._semaphore.acquire()
        self._active_count += 1
        return True

    def release(self) -> None:
        """Release a global slot."""
        self._active_count = max(0, self._active_count - 1)
        self._semaphore.release()
