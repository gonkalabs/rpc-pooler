"""
Request classification and node selection.

Classifies incoming RPC requests by type (light read, heavy read, write,
consensus) and selects the appropriate routing strategy and target nodes.
"""

from __future__ import annotations

import enum
import hashlib
import json
import logging
import random
from typing import Any

from src.config import ChainConfig, MethodRouting
from src.health import NodeHealth, NodeType

logger = logging.getLogger("rpc_pooler.router")


# ---------------------------------------------------------------------------
# Request classification
# ---------------------------------------------------------------------------


class RequestCategory(str, enum.Enum):
    """Classification of RPC request types."""

    LIGHT_READ = "light_read"  # /status, /health, /block, /net_info
    HEAVY_READ = "heavy_read"  # /tx_search, /block_results, /validators
    WRITE = "write"  # /broadcast_tx_*
    CONSENSUS = "consensus"  # /consensus_state, /dump_consensus_state
    UNKNOWN = "unknown"


class RoutingStrategy(str, enum.Enum):
    """How requests are routed to nodes."""

    FASTEST_FIRST = "fastest_first"  # Fire to N nodes in parallel, return first success
    SEQUENTIAL = "sequential"  # Try nodes one by one
    BROADCAST = "broadcast"  # Send to all healthy nodes


# Method → category mapping
METHOD_CATEGORIES: dict[str, RequestCategory] = {
    # Light reads
    "status": RequestCategory.LIGHT_READ,
    "health": RequestCategory.LIGHT_READ,
    "net_info": RequestCategory.LIGHT_READ,
    "block": RequestCategory.LIGHT_READ,
    "blockchain": RequestCategory.LIGHT_READ,
    "genesis": RequestCategory.LIGHT_READ,
    "header": RequestCategory.LIGHT_READ,
    "header_by_hash": RequestCategory.LIGHT_READ,
    "commit": RequestCategory.LIGHT_READ,
    "abci_info": RequestCategory.LIGHT_READ,
    "abci_query": RequestCategory.LIGHT_READ,
    "unconfirmed_txs": RequestCategory.LIGHT_READ,
    "num_unconfirmed_txs": RequestCategory.LIGHT_READ,
    # Heavy reads
    "tx": RequestCategory.HEAVY_READ,
    "tx_search": RequestCategory.HEAVY_READ,
    "block_search": RequestCategory.HEAVY_READ,
    "block_results": RequestCategory.HEAVY_READ,
    "validators": RequestCategory.HEAVY_READ,
    # Writes
    "broadcast_tx_sync": RequestCategory.WRITE,
    "broadcast_tx_async": RequestCategory.WRITE,
    "broadcast_tx_commit": RequestCategory.WRITE,
    # Consensus
    "consensus_state": RequestCategory.CONSENSUS,
    "dump_consensus_state": RequestCategory.CONSENSUS,
    "consensus_params": RequestCategory.CONSENSUS,
}

# Default strategy per category
CATEGORY_DEFAULTS: dict[RequestCategory, tuple[RoutingStrategy, int]] = {
    RequestCategory.LIGHT_READ: (RoutingStrategy.FASTEST_FIRST, 3),
    RequestCategory.HEAVY_READ: (RoutingStrategy.FASTEST_FIRST, 2),
    RequestCategory.WRITE: (RoutingStrategy.BROADCAST, 0),  # 0 = all healthy
    RequestCategory.CONSENSUS: (RoutingStrategy.SEQUENTIAL, 1),
    RequestCategory.UNKNOWN: (RoutingStrategy.FASTEST_FIRST, 3),
}


def classify_request(method: str) -> RequestCategory:
    """Classify an RPC method into a request category."""
    # Normalize: strip leading slash, lowercase
    method = method.strip("/").lower()
    return METHOD_CATEGORIES.get(method, RequestCategory.UNKNOWN)


def extract_method(request_body: bytes | None, path: str) -> str:
    """
    Extract the RPC method from the request.

    For JSON-RPC POST requests, parse the 'method' field from the body.
    For REST GET requests, use the URL path.
    """
    # Try JSON-RPC body first
    if request_body:
        try:
            body = json.loads(request_body)
            if isinstance(body, dict) and "method" in body:
                return body["method"]
        except (json.JSONDecodeError, TypeError):
            pass

    # Fall back to URL path
    # Strip chain_id prefix if present (e.g., /gonka-1/status → status)
    path = path.strip("/")
    if "/" in path:
        # Could be /{chain_id}/{method} or just /{method}
        parts = path.split("/")
        return parts[-1]

    return path or "unknown"


# ---------------------------------------------------------------------------
# Node selection
# ---------------------------------------------------------------------------


class NodeSelector:
    """
    Selects target nodes based on routing strategy, scores, and constraints.
    """

    def __init__(self, chain_config: ChainConfig) -> None:
        self.config = chain_config

    def get_routing(self, method: str) -> tuple[RoutingStrategy, int, int]:
        """
        Determine routing strategy, parallel count, and timeout for a method.

        Returns: (strategy, parallel_count, timeout_ms)
        """
        # Check for method-specific override in config
        method_key = method.strip("/").lower()
        if method_key in self.config.routing.methods:
            override: MethodRouting = self.config.routing.methods[method_key]
            strategy = RoutingStrategy(override.strategy)
            return strategy, override.parallel_count, override.timeout_ms

        # Use category defaults, modified by chain config
        category = classify_request(method)
        default_strategy, default_count = CATEGORY_DEFAULTS[category]

        # Use chain config defaults for timeout/count unless category overrides
        strategy_str = self.config.routing.default_strategy
        try:
            strategy = RoutingStrategy(strategy_str)
        except ValueError:
            strategy = default_strategy

        # For writes/consensus, always use the category default strategy
        if category in (RequestCategory.WRITE, RequestCategory.CONSENSUS):
            strategy = default_strategy

        parallel_count = default_count if default_count > 0 else self.config.routing.parallel_count
        timeout_ms = self.config.routing.timeout_ms

        return strategy, parallel_count, timeout_ms

    def select_nodes(
        self,
        nodes: list[NodeHealth],
        method: str,
        *,
        best_block_height: int = 0,
        sticky_key: str | None = None,
        strategy_override: str | None = None,
    ) -> RoutingPlan:
        """
        Select and order nodes for a request.

        Returns a RoutingPlan with the strategy, ordered target nodes,
        and timeout.
        """
        strategy, parallel_count, timeout_ms = self.get_routing(method)

        # Allow header-based strategy override
        if strategy_override:
            try:
                strategy = RoutingStrategy(strategy_override)
            except ValueError:
                pass

        # Filter to available nodes only
        available = [n for n in nodes if n.is_available()]
        if not available:
            logger.warning("No available nodes for chain %s — attempting emergency reset", self.config.chain_id)
            # Emergency: reset official/seed nodes
            for node in nodes:
                if node.node_type == NodeType.OFFICIAL:
                    node.force_reset_backoff()
            available = [n for n in nodes if n.is_available()]

        if not available:
            return RoutingPlan(
                strategy=strategy,
                targets=[],
                timeout_ms=timeout_ms,
                method=method,
            )

        # Get preferred types for this method
        method_key = method.strip("/").lower()
        prefer_types: list[str] = []
        if method_key in self.config.routing.methods:
            prefer_types = self.config.routing.methods[method_key].prefer_types

        # Handle sticky routing
        if sticky_key:
            sticky_node = self._get_sticky_node(available, sticky_key)
            if sticky_node:
                # Put sticky node first, then fill with others
                others = [n for n in available if n.node_id != sticky_node.node_id]
                scored = self._score_and_sort(others, best_block_height, prefer_types)
                targets = [sticky_node] + scored
                return RoutingPlan(
                    strategy=strategy,
                    targets=targets[:parallel_count] if strategy == RoutingStrategy.FASTEST_FIRST else targets,
                    timeout_ms=timeout_ms,
                    method=method,
                )

        # Score and sort
        scored = self._score_and_sort(available, best_block_height, prefer_types)

        # Apply strategy-specific selection
        if strategy == RoutingStrategy.FASTEST_FIRST:
            targets = scored[:parallel_count]
        elif strategy == RoutingStrategy.SEQUENTIAL:
            targets = scored[:max(parallel_count, 5)]  # Give sequential a decent fallback list
        elif strategy == RoutingStrategy.BROADCAST:
            targets = scored  # All of them
        else:
            targets = scored[:parallel_count]

        return RoutingPlan(
            strategy=strategy,
            targets=targets,
            timeout_ms=timeout_ms,
            method=method,
        )

    def _score_and_sort(
        self,
        nodes: list[NodeHealth],
        best_block_height: int,
        prefer_types: list[str],
    ) -> list[NodeHealth]:
        """
        Score nodes and return sorted by score (highest first) with
        randomization among top-tier nodes to spread load.
        """
        # Filter by preferred types if specified
        if prefer_types:
            preferred = [n for n in nodes if n.node_type.value in prefer_types]
            if preferred:
                nodes = preferred
            # If no preferred types available, fall through to all

        # Score all nodes
        scored: list[tuple[float, NodeHealth]] = [
            (node.score(best_block_height), node) for node in nodes
        ]
        scored.sort(key=lambda x: x[0], reverse=True)

        if not scored:
            return []

        # Shuffle among top-tier nodes (within 10% of the best score)
        # to distribute load instead of hammering the single best node
        best_score = scored[0][0]
        threshold = best_score * 0.9 if best_score > 0 else best_score - 10

        top_tier = [(s, n) for s, n in scored if s >= threshold]
        rest = [(s, n) for s, n in scored if s < threshold]

        random.shuffle(top_tier)

        return [n for _, n in top_tier] + [n for _, n in rest]

    @staticmethod
    def _get_sticky_node(nodes: list[NodeHealth], sticky_key: str) -> NodeHealth | None:
        """
        Consistent-hash a sticky key to a healthy node.
        Falls back to None if the mapped node is unavailable.
        """
        if not nodes:
            return None

        # Consistent hash: hash the sticky key, mod by node count
        h = int(hashlib.sha256(sticky_key.encode()).hexdigest(), 16)
        idx = h % len(nodes)
        return nodes[idx]


# ---------------------------------------------------------------------------
# Routing Plan (result of node selection)
# ---------------------------------------------------------------------------


class RoutingPlan:
    """
    The output of node selection: which strategy to use, which nodes to
    target, and the timeout.
    """

    def __init__(
        self,
        strategy: RoutingStrategy,
        targets: list[NodeHealth],
        timeout_ms: int,
        method: str,
    ) -> None:
        self.strategy = strategy
        self.targets = targets
        self.timeout_ms = timeout_ms
        self.method = method

    @property
    def has_targets(self) -> bool:
        return len(self.targets) > 0

    @property
    def timeout_s(self) -> float:
        return self.timeout_ms / 1000.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy.value,
            "target_count": len(self.targets),
            "targets": [t.url for t in self.targets],
            "timeout_ms": self.timeout_ms,
            "method": self.method,
        }

    def __repr__(self) -> str:
        return (
            f"RoutingPlan(strategy={self.strategy.value}, "
            f"targets={len(self.targets)}, "
            f"timeout_ms={self.timeout_ms}, "
            f"method={self.method!r})"
        )
