"""
Prometheus metrics for the RPC pooler.

Exposes counters, histograms, and gauges for monitoring pool health,
request routing, and node performance.

Metrics work but not maintained, we do not use them often.
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, Info

# ---------------------------------------------------------------------------
# Service info
# ---------------------------------------------------------------------------

SERVICE_INFO = Info("rpc_pool", "RPC Pooler service information")

# ---------------------------------------------------------------------------
# Request metrics
# ---------------------------------------------------------------------------

REQUESTS_TOTAL = Counter(
    "rpc_pool_requests_total",
    "Total proxy requests",
    ["chain", "method", "strategy", "status"],
)

REQUEST_DURATION = Histogram(
    "rpc_pool_request_duration_seconds",
    "Request duration in seconds (upstream response time)",
    ["chain", "method", "node"],
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0),
)

# ---------------------------------------------------------------------------
# Node metrics
# ---------------------------------------------------------------------------

NODE_SCORE = Gauge(
    "rpc_pool_node_score",
    "Current composite score for a node",
    ["chain", "node", "type"],
)

NODES_TOTAL = Gauge(
    "rpc_pool_nodes_total",
    "Total nodes by status",
    ["chain", "type", "status"],  # status: healthy / unhealthy / backoff
)

NODE_BLOCK_HEIGHT = Gauge(
    "rpc_pool_node_block_height",
    "Latest block height reported by node",
    ["chain", "node"],
)

BEST_BLOCK_HEIGHT = Gauge(
    "rpc_pool_best_block_height",
    "Best block height across all nodes",
    ["chain"],
)

# ---------------------------------------------------------------------------
# Discovery metrics
# ---------------------------------------------------------------------------

DISCOVERY_NODES_FOUND = Gauge(
    "rpc_pool_discovery_nodes_found",
    "Number of nodes found by each discovery source",
    ["chain", "source"],
)

DISCOVERY_DURATION = Histogram(
    "rpc_pool_discovery_duration_seconds",
    "Time spent running discovery",
    ["chain", "source"],
    buckets=(0.5, 1.0, 5.0, 10.0, 30.0, 60.0),
)

# ---------------------------------------------------------------------------
# Failover metrics
# ---------------------------------------------------------------------------

FAILOVERS_TOTAL = Counter(
    "rpc_pool_failovers_total",
    "Total number of failover events (request retried on different node)",
    ["chain"],
)

# ---------------------------------------------------------------------------
# Circuit breaker metrics
# ---------------------------------------------------------------------------

CIRCUIT_BREAKER_STATE = Gauge(
    "rpc_pool_circuit_breaker_state",
    "Circuit breaker state: 0=closed, 1=half_open, 2=open",
    ["chain", "node"],
)

# ---------------------------------------------------------------------------
# Rate limiter metrics
# ---------------------------------------------------------------------------

RATE_LIMIT_REJECTED = Counter(
    "rpc_pool_rate_limit_rejected_total",
    "Requests rejected by rate limiter",
    ["chain", "reason"],  # reason: per_node / per_tenant / global
)

# ---------------------------------------------------------------------------
# Health check metrics
# ---------------------------------------------------------------------------

HEALTH_CHECK_DURATION = Histogram(
    "rpc_pool_health_check_duration_seconds",
    "Time spent running health checks",
    ["chain"],
    buckets=(1.0, 5.0, 10.0, 30.0, 60.0),
)

HEALTH_CHECK_TOTAL = Counter(
    "rpc_pool_health_check_total",
    "Total health checks performed",
    ["chain", "result"],  # result: success / failure / timeout
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def record_request(chain: str, method: str, strategy: str, status: str, duration_s: float, node: str) -> None:
    """Convenience to record all metrics for a single proxy request."""
    REQUESTS_TOTAL.labels(chain=chain, method=method, strategy=strategy, status=status).inc()
    REQUEST_DURATION.labels(chain=chain, method=method, node=node).observe(duration_s)


def update_node_metrics(chain: str, node: str, node_type: str, score: float, block_height: int) -> None:
    """Update gauge metrics for a node."""
    NODE_SCORE.labels(chain=chain, node=node, type=node_type).set(score)
    NODE_BLOCK_HEIGHT.labels(chain=chain, node=node).set(block_height)


def update_pool_counts(chain: str, counts: dict[str, dict[str, int]]) -> None:
    """
    Update node count gauges.
    counts: { node_type: { "healthy": N, "unhealthy": N, "backoff": N } }
    """
    for node_type, status_counts in counts.items():
        for status, count in status_counts.items():
            NODES_TOTAL.labels(chain=chain, type=node_type, status=status).set(count)
