"""Tests for the router module: request classification and node selection."""

import json

import pytest

from src.config import ChainConfig, MethodRouting, RoutingConfig
from src.health import NodeHealth, NodeType
from src.router import (
    NodeSelector,
    RequestCategory,
    RoutingStrategy,
    classify_request,
    extract_method,
)


# ---------------------------------------------------------------------------
# Request classification
# ---------------------------------------------------------------------------


class TestClassifyRequest:
    def test_light_reads(self):
        assert classify_request("status") == RequestCategory.LIGHT_READ
        assert classify_request("/status") == RequestCategory.LIGHT_READ
        assert classify_request("block") == RequestCategory.LIGHT_READ
        assert classify_request("net_info") == RequestCategory.LIGHT_READ
        assert classify_request("health") == RequestCategory.LIGHT_READ

    def test_heavy_reads(self):
        assert classify_request("tx_search") == RequestCategory.HEAVY_READ
        assert classify_request("block_results") == RequestCategory.HEAVY_READ
        assert classify_request("validators") == RequestCategory.HEAVY_READ

    def test_writes(self):
        assert classify_request("broadcast_tx_sync") == RequestCategory.WRITE
        assert classify_request("broadcast_tx_async") == RequestCategory.WRITE
        assert classify_request("broadcast_tx_commit") == RequestCategory.WRITE

    def test_consensus(self):
        assert classify_request("consensus_state") == RequestCategory.CONSENSUS

    def test_unknown(self):
        assert classify_request("something_new") == RequestCategory.UNKNOWN
        assert classify_request("") == RequestCategory.UNKNOWN

    def test_case_insensitive(self):
        assert classify_request("STATUS") == RequestCategory.LIGHT_READ
        assert classify_request("Tx_Search") == RequestCategory.HEAVY_READ


class TestExtractMethod:
    def test_from_jsonrpc_body(self):
        body = json.dumps({"jsonrpc": "2.0", "method": "block", "id": 1}).encode()
        assert extract_method(body, "/") == "block"

    def test_from_path(self):
        assert extract_method(None, "/status") == "status"
        assert extract_method(b"", "/status") == "status"

    def test_from_path_with_chain_prefix(self):
        assert extract_method(None, "/gonka-1/status") == "status"

    def test_empty(self):
        assert extract_method(None, "/") == "unknown"

    def test_invalid_json_falls_back_to_path(self):
        assert extract_method(b"not json", "/block") == "block"


# ---------------------------------------------------------------------------
# Node selection
# ---------------------------------------------------------------------------


def _make_chain_config(**overrides) -> ChainConfig:
    """Helper to create a minimal chain config."""
    defaults = {
        "chain_id": "test-1",
        "routing": RoutingConfig(
            default_strategy="fastest_first",
            parallel_count=3,
            timeout_ms=6000,
        ),
    }
    defaults.update(overrides)
    return ChainConfig(**defaults)


def _make_node(
    url: str,
    node_type: NodeType = NodeType.PEER,
    synced: bool = True,
    height: int = 100,
    avg_ms: float = 200.0,
    successes: int = 10,
) -> NodeHealth:
    """Helper to create a node with preset state."""
    node = NodeHealth(url=url, chain_id="test-1", node_type=node_type)
    node.is_synced = synced
    node.latest_block_height = height
    node.avg_response_time_ms = avg_ms

    for _ in range(successes):
        node.total_requests += 1
        node.success_count += 1

    return node


class TestNodeSelector:
    def test_basic_selection(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [
            _make_node("http://a:1"),
            _make_node("http://b:1"),
            _make_node("http://c:1"),
        ]

        plan = selector.select_nodes(nodes, "status")
        assert plan.has_targets
        assert plan.strategy == RoutingStrategy.FASTEST_FIRST
        assert len(plan.targets) == 3  # parallel_count=3

    def test_skips_unavailable_nodes(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [
            _make_node("http://a:1"),
            _make_node("http://b:1"),
        ]
        # Put first node in backoff
        for _ in range(10):
            nodes[0].record_failure()

        plan = selector.select_nodes(nodes, "status")
        assert len(plan.targets) == 1
        assert plan.targets[0].url == "http://b:1"

    def test_write_uses_broadcast(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [_make_node("http://a:1"), _make_node("http://b:1")]
        plan = selector.select_nodes(nodes, "broadcast_tx_sync")
        assert plan.strategy == RoutingStrategy.BROADCAST
        assert len(plan.targets) == 2  # All nodes for broadcast

    def test_consensus_uses_sequential(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [_make_node("http://a:1"), _make_node("http://b:1")]
        plan = selector.select_nodes(nodes, "consensus_state")
        assert plan.strategy == RoutingStrategy.SEQUENTIAL

    def test_method_override(self):
        config = _make_chain_config(
            routing=RoutingConfig(
                default_strategy="fastest_first",
                parallel_count=3,
                timeout_ms=6000,
                methods={
                    "tx_search": MethodRouting(
                        strategy="fastest_first",
                        parallel_count=2,
                        timeout_ms=15000,
                        prefer_types=["official"],
                    )
                },
            )
        )
        selector = NodeSelector(config)

        nodes = [
            _make_node("http://a:1", node_type=NodeType.OFFICIAL),
            _make_node("http://b:1", node_type=NodeType.PEER),
            _make_node("http://c:1", node_type=NodeType.PEER),
        ]

        plan = selector.select_nodes(nodes, "tx_search")
        assert plan.timeout_ms == 15000
        # Should prefer official nodes
        assert len(plan.targets) <= 2

    def test_emergency_reset(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [
            _make_node("http://a:1", node_type=NodeType.OFFICIAL),
            _make_node("http://b:1"),
        ]
        # Put all nodes in backoff
        for node in nodes:
            for _ in range(10):
                node.record_failure()

        # Selection should emergency-reset officials
        plan = selector.select_nodes(nodes, "status")
        assert plan.has_targets

    def test_no_nodes_returns_empty_plan(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        plan = selector.select_nodes([], "status")
        assert not plan.has_targets
        assert len(plan.targets) == 0

    def test_prefers_higher_score_nodes(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        fast = _make_node("http://fast:1", avg_ms=100, successes=100)
        slow = _make_node("http://slow:1", avg_ms=5000, successes=100)

        # Run many times to account for randomization among top tier
        fast_first = 0
        for _ in range(100):
            plan = selector.select_nodes([fast, slow], "status", best_block_height=100)
            if plan.targets[0].url == "http://fast:1":
                fast_first += 1

        # Fast node should be first most of the time
        assert fast_first > 50

    def test_sticky_routing(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [
            _make_node("http://a:1"),
            _make_node("http://b:1"),
            _make_node("http://c:1"),
        ]

        # Same sticky key should consistently pick the same node
        plan1 = selector.select_nodes(nodes, "status", sticky_key="session-123")
        plan2 = selector.select_nodes(nodes, "status", sticky_key="session-123")
        assert plan1.targets[0].url == plan2.targets[0].url

    def test_strategy_override_header(self):
        config = _make_chain_config()
        selector = NodeSelector(config)

        nodes = [_make_node("http://a:1")]
        plan = selector.select_nodes(nodes, "status", strategy_override="sequential")
        assert plan.strategy == RoutingStrategy.SEQUENTIAL
