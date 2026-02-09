"""
Node health tracking, scoring, backoff, and circuit breaker logic.

This is the core intelligence of the RPC pooler — it tracks every node's
performance and reliability to make smart routing decisions.
"""

from __future__ import annotations

import enum
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone


class NodeType(str, enum.Enum):
    """Classification of how we discovered a node."""

    OFFICIAL = "official"  # Explicitly configured seed/official nodes
    REGISTRY = "registry"  # From chain-registry
    VALIDATOR = "validator"  # Discovered validator running RPC
    PARTICIPANT = "participant"  # From participant/worker lists
    PEER = "peer"  # Discovered via net_info crawl


class CircuitState(str, enum.Enum):
    """Circuit breaker states."""

    CLOSED = "closed"  # Normal operation — requests flow through
    OPEN = "open"  # Tripped — all requests rejected
    HALF_OPEN = "half_open"  # Testing — allow one probe request


# ---------------------------------------------------------------------------
# Circuit Breaker
# ---------------------------------------------------------------------------


@dataclass
class CircuitBreaker:
    """
    Per-node circuit breaker. Opens after consecutive failures, allows a
    single probe after a cooldown, and resets on success.
    """

    failure_threshold: int = 5
    recovery_timeout_s: float = 30.0
    half_open_max_calls: int = 1

    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    last_failure_time: float = 0.0
    half_open_calls: int = 0

    def allow_request(self) -> bool:
        """Return True if a request should be allowed through."""
        if self.state == CircuitState.CLOSED:
            return True

        if self.state == CircuitState.OPEN:
            # Check if cooldown elapsed → transition to half-open
            if time.monotonic() - self.last_failure_time >= self.recovery_timeout_s:
                self.state = CircuitState.HALF_OPEN
                self.half_open_calls = 0
                return True
            return False

        # HALF_OPEN: allow limited probe requests
        if self.half_open_calls < self.half_open_max_calls:
            self.half_open_calls += 1
            return True
        return False

    def record_success(self) -> None:
        """Record a successful request — reset to closed."""
        self.failure_count = 0
        self.state = CircuitState.CLOSED
        self.half_open_calls = 0

    def record_failure(self) -> None:
        """Record a failure — potentially trip the breaker."""
        self.failure_count += 1
        self.last_failure_time = time.monotonic()

        if self.state == CircuitState.HALF_OPEN:
            # Probe failed → back to open
            self.state = CircuitState.OPEN
            return

        if self.failure_count >= self.failure_threshold:
            self.state = CircuitState.OPEN

    def force_reset(self) -> None:
        """Emergency reset — used when all nodes are down."""
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.half_open_calls = 0


# ---------------------------------------------------------------------------
# Node Health
# ---------------------------------------------------------------------------


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class NodeHealth:
    """
    Complete health state for a single RPC node. Tracks performance metrics,
    sync status, backoff timers, and computes a composite score used for
    routing decisions.
    """

    url: str
    chain_id: str
    node_type: NodeType = NodeType.PEER

    # --- Performance tracking ---
    total_requests: int = 0
    success_count: int = 0
    failure_count: int = 0
    avg_response_time_ms: float = 0.0  # Exponential moving average
    last_response_time_ms: float = 0.0
    _ema_alpha: float = field(default=0.3, repr=False)  # EMA smoothing factor

    # --- Health state ---
    is_synced: bool = False
    latest_block_height: int = 0
    last_health_check: datetime | None = None
    last_success: datetime | None = None

    # --- Backoff ---
    consecutive_failures: int = 0
    backoff_until: datetime | None = None
    backoff_base_s: float = 5.0
    backoff_max_s: float = 60.0
    backoff_multiplier: float = 2.0

    # --- Circuit breaker ---
    circuit_breaker: CircuitBreaker = field(default_factory=CircuitBreaker)

    # --- Metadata ---
    moniker: str = ""
    network: str = ""  # Chain network name from config
    weight: int = 0  # Validator/participant weight
    discovered_at: datetime = field(default_factory=_now)
    last_seen_by_discovery: datetime = field(default_factory=_now)

    # --- Unique identity ---
    node_id: str = ""  # Set to normalized url if empty

    def __post_init__(self) -> None:
        if not self.node_id:
            self.node_id = self._normalize_url(self.url)

    @staticmethod
    def _normalize_url(url: str) -> str:
        """Normalize URL for deduplication: strip trailing slash, lowercase host."""
        url = url.rstrip("/")
        if "://" in url:
            scheme, rest = url.split("://", 1)
            if "/" in rest:
                host_port, path = rest.split("/", 1)
                return f"{scheme}://{host_port.lower()}/{path}"
            return f"{scheme}://{rest.lower()}"
        return url.lower()

    # ----- Scoring -----

    @property
    def success_rate(self) -> float:
        """Success rate as 0.0-1.0."""
        if self.total_requests == 0:
            return 0.5  # Neutral for untested nodes
        return self.success_count / self.total_requests

    def score(self, best_block_height: int = 0) -> float:
        """
        Compute a composite score for routing priority. Higher is better.

        Components:
        - Base: success_rate * 100 (0-100)
        - Response time bonus: up to +20 for fast nodes
        - Node type bonus: officials get preference
        - Backoff penalty: -50 if in backoff
        - Stale penalty: -30 if behind best height
        - Sync penalty: -100 if still catching up
        - Circuit breaker penalty: -80 if circuit open
        """
        # Base score from reliability
        s = self.success_rate * 100.0

        # Response time bonus
        if self.avg_response_time_ms > 0:
            if self.avg_response_time_ms < 500:
                s += 20.0
            elif self.avg_response_time_ms < 1000:
                s += 10.0
            elif self.avg_response_time_ms < 2000:
                s += 5.0
        else:
            s += 10.0  # Untested gets neutral bonus

        # Node type bonus — officials are most trusted
        type_bonuses = {
            NodeType.OFFICIAL: 10.0,
            NodeType.REGISTRY: 5.0,
            NodeType.VALIDATOR: 7.0,
            NodeType.PARTICIPANT: 3.0,
            NodeType.PEER: 0.0,
        }
        s += type_bonuses.get(self.node_type, 0.0)

        # Weight bonus for high-weight validators/participants
        if self.weight > 0:
            s += min(self.weight / 100.0, 5.0)  # Cap at +5

        # Backoff penalty
        if self.is_in_backoff():
            s -= 50.0

        # Stale node penalty
        if best_block_height > 0 and self.latest_block_height > 0:
            blocks_behind = best_block_height - self.latest_block_height
            if blocks_behind > 5:
                s -= 30.0
            elif blocks_behind > 2:
                s -= 10.0

        # Sync penalty — catching up nodes should not serve traffic
        if not self.is_synced and self.total_requests > 0:
            s -= 100.0

        # Circuit breaker penalty
        if self.circuit_breaker.state == CircuitState.OPEN:
            s -= 80.0
        elif self.circuit_breaker.state == CircuitState.HALF_OPEN:
            s -= 30.0

        return s

    # ----- Request tracking -----

    def record_success(self, response_time_ms: float) -> None:
        """Record a successful request."""
        self.total_requests += 1
        self.success_count += 1
        self.consecutive_failures = 0
        self.backoff_until = None
        self.last_success = _now()
        self.last_response_time_ms = response_time_ms

        # Update EMA
        if self.avg_response_time_ms == 0:
            self.avg_response_time_ms = response_time_ms
        else:
            self.avg_response_time_ms = (
                self._ema_alpha * response_time_ms + (1 - self._ema_alpha) * self.avg_response_time_ms
            )

        self.circuit_breaker.record_success()

    def record_failure(self) -> None:
        """Record a failed request and apply exponential backoff."""
        self.total_requests += 1
        self.failure_count += 1
        self.consecutive_failures += 1

        # Exponential backoff: base * multiplier^(failures-1), capped
        backoff_s = min(
            self.backoff_base_s * (self.backoff_multiplier ** (self.consecutive_failures - 1)),
            self.backoff_max_s,
        )
        self.backoff_until = datetime.fromtimestamp(
            datetime.now(timezone.utc).timestamp() + backoff_s,
            tz=timezone.utc,
        )

        self.circuit_breaker.record_failure()

    def is_in_backoff(self) -> bool:
        """Check if this node is currently in backoff."""
        if self.backoff_until is None:
            return False
        return _now() < self.backoff_until

    def is_available(self) -> bool:
        """Check if this node can serve requests right now."""
        if self.is_in_backoff():
            return False
        if not self.circuit_breaker.allow_request():
            return False
        return True

    # ----- Health check updates -----

    def update_health(
        self,
        *,
        is_synced: bool,
        latest_block_height: int,
        response_time_ms: float,
        chain_id: str = "",
        moniker: str = "",
    ) -> None:
        """Update node state from a health check result."""
        self.is_synced = is_synced
        self.latest_block_height = latest_block_height
        self.last_health_check = _now()

        if chain_id:
            self.chain_id = chain_id
        if moniker:
            self.moniker = moniker

        self.record_success(response_time_ms)

    def update_health_failure(self) -> None:
        """Record a failed health check."""
        self.last_health_check = _now()
        self.record_failure()

    # ----- Emergency -----

    def force_reset_backoff(self) -> None:
        """Emergency reset — clear backoff and circuit breaker."""
        self.consecutive_failures = 0
        self.backoff_until = None
        self.circuit_breaker.force_reset()

    # ----- Serialization -----

    def to_dict(self) -> dict:
        """Serialize to a dict for Redis/JSON storage."""
        return {
            "url": self.url,
            "node_id": self.node_id,
            "chain_id": self.chain_id,
            "node_type": self.node_type.value,
            "total_requests": self.total_requests,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "avg_response_time_ms": round(self.avg_response_time_ms, 2),
            "last_response_time_ms": round(self.last_response_time_ms, 2),
            "is_synced": self.is_synced,
            "latest_block_height": self.latest_block_height,
            "last_health_check": self.last_health_check.isoformat() if self.last_health_check else None,
            "last_success": self.last_success.isoformat() if self.last_success else None,
            "consecutive_failures": self.consecutive_failures,
            "backoff_until": self.backoff_until.isoformat() if self.backoff_until else None,
            "moniker": self.moniker,
            "network": self.network,
            "weight": self.weight,
            "discovered_at": self.discovered_at.isoformat(),
            "last_seen_by_discovery": self.last_seen_by_discovery.isoformat(),
            "circuit_state": self.circuit_breaker.state.value,
        }

    @classmethod
    def from_dict(cls, data: dict) -> NodeHealth:
        """Deserialize from a dict (loaded from Redis/JSON)."""

        def _parse_dt(val: str | None) -> datetime | None:
            if val is None:
                return None
            return datetime.fromisoformat(val)

        node = cls(
            url=data["url"],
            chain_id=data.get("chain_id", ""),
            node_type=NodeType(data.get("node_type", "peer")),
        )
        node.node_id = data.get("node_id", node.node_id)
        node.total_requests = data.get("total_requests", 0)
        node.success_count = data.get("success_count", 0)
        node.failure_count = data.get("failure_count", 0)
        node.avg_response_time_ms = data.get("avg_response_time_ms", 0.0)
        node.last_response_time_ms = data.get("last_response_time_ms", 0.0)
        node.is_synced = data.get("is_synced", False)
        node.latest_block_height = data.get("latest_block_height", 0)
        node.last_health_check = _parse_dt(data.get("last_health_check"))
        node.last_success = _parse_dt(data.get("last_success"))
        node.consecutive_failures = data.get("consecutive_failures", 0)
        node.backoff_until = _parse_dt(data.get("backoff_until"))
        node.moniker = data.get("moniker", "")
        node.network = data.get("network", "")
        node.weight = data.get("weight", 0)
        node.discovered_at = _parse_dt(data.get("discovered_at")) or _now()
        node.last_seen_by_discovery = _parse_dt(data.get("last_seen_by_discovery")) or _now()

        # Restore circuit breaker state
        cs = data.get("circuit_state", "closed")
        node.circuit_breaker.state = CircuitState(cs)

        return node

    def __repr__(self) -> str:
        return (
            f"NodeHealth(url={self.url!r}, type={self.node_type.value}, "
            f"score={self.score():.1f}, synced={self.is_synced}, "
            f"height={self.latest_block_height}, "
            f"success_rate={self.success_rate:.2%})"
        )
