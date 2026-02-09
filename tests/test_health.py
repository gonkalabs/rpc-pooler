"""Tests for the health module: NodeHealth, scoring, backoff, circuit breaker."""

import time
from datetime import datetime, timedelta, timezone

import pytest

from src.health import CircuitBreaker, CircuitState, NodeHealth, NodeType


# ---------------------------------------------------------------------------
# Circuit Breaker
# ---------------------------------------------------------------------------


class TestCircuitBreaker:
    def test_starts_closed(self):
        cb = CircuitBreaker()
        assert cb.state == CircuitState.CLOSED
        assert cb.allow_request() is True

    def test_opens_after_threshold(self):
        cb = CircuitBreaker(failure_threshold=3)
        cb.record_failure()
        cb.record_failure()
        assert cb.state == CircuitState.CLOSED
        assert cb.allow_request() is True

        cb.record_failure()
        assert cb.state == CircuitState.OPEN
        assert cb.allow_request() is False

    def test_transitions_to_half_open_after_recovery(self):
        cb = CircuitBreaker(failure_threshold=2, recovery_timeout_s=0.1)
        cb.record_failure()
        cb.record_failure()
        assert cb.state == CircuitState.OPEN
        assert cb.allow_request() is False

        # Wait for recovery
        time.sleep(0.15)
        assert cb.allow_request() is True
        assert cb.state == CircuitState.HALF_OPEN

    def test_half_open_success_closes(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout_s=0.01)
        cb.record_failure()
        time.sleep(0.02)
        cb.allow_request()  # Transition to half-open

        cb.record_success()
        assert cb.state == CircuitState.CLOSED
        assert cb.failure_count == 0

    def test_half_open_failure_reopens(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout_s=0.01)
        cb.record_failure()
        time.sleep(0.02)
        cb.allow_request()  # Transition to half-open

        cb.record_failure()
        assert cb.state == CircuitState.OPEN

    def test_force_reset(self):
        cb = CircuitBreaker(failure_threshold=1)
        cb.record_failure()
        assert cb.state == CircuitState.OPEN

        cb.force_reset()
        assert cb.state == CircuitState.CLOSED
        assert cb.failure_count == 0
        assert cb.allow_request() is True


# ---------------------------------------------------------------------------
# NodeHealth
# ---------------------------------------------------------------------------


class TestNodeHealth:
    def test_creation(self):
        node = NodeHealth(url="http://example.com:26657", chain_id="test-1")
        assert node.url == "http://example.com:26657"
        assert node.chain_id == "test-1"
        assert node.node_type == NodeType.PEER
        assert node.total_requests == 0
        assert node.is_available() is True

    def test_normalize_url(self):
        node = NodeHealth(url="http://Example.COM:26657/", chain_id="test-1")
        assert node.node_id == "http://example.com:26657"

    def test_success_rate_untested(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        assert node.success_rate == 0.5  # Neutral

    def test_success_rate_after_requests(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        node.record_success(100)
        node.record_success(200)
        node.record_failure()
        assert node.success_rate == pytest.approx(2 / 3)

    def test_record_success_updates_ema(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        node.record_success(100)
        assert node.avg_response_time_ms == 100.0

        node.record_success(200)
        # EMA with alpha=0.3: 0.3*200 + 0.7*100 = 130
        assert node.avg_response_time_ms == pytest.approx(130.0)

    def test_record_failure_applies_backoff(self):
        node = NodeHealth(url="http://a:1", chain_id="t", backoff_base_s=1.0)
        node.record_failure()
        assert node.consecutive_failures == 1
        assert node.backoff_until is not None
        assert node.is_in_backoff() is True

    def test_success_clears_backoff(self):
        node = NodeHealth(url="http://a:1", chain_id="t", backoff_base_s=1.0)
        node.record_failure()
        assert node.is_in_backoff() is True

        node.record_success(100)
        assert node.consecutive_failures == 0
        assert node.backoff_until is None
        assert node.is_in_backoff() is False

    def test_exponential_backoff(self):
        node = NodeHealth(url="http://a:1", chain_id="t", backoff_base_s=5.0, backoff_multiplier=2.0)
        node.record_failure()  # 5s
        t1 = node.backoff_until

        node.record_failure()  # 10s
        t2 = node.backoff_until

        node.record_failure()  # 20s
        t3 = node.backoff_until

        # Each backoff should be further in the future
        assert t1 is not None and t2 is not None and t3 is not None
        assert t2 > t1
        assert t3 > t2

    def test_backoff_capped(self):
        node = NodeHealth(
            url="http://a:1", chain_id="t",
            backoff_base_s=5.0, backoff_max_s=60.0, backoff_multiplier=2.0,
        )
        for _ in range(20):
            node.record_failure()

        # Backoff should not exceed max
        now = datetime.now(timezone.utc)
        assert node.backoff_until is not None
        diff = (node.backoff_until - now).total_seconds()
        assert diff <= 61.0  # Allow 1s tolerance

    def test_score_basic(self):
        node = NodeHealth(url="http://a:1", chain_id="t", node_type=NodeType.OFFICIAL)
        node.record_success(400)  # Fast response
        score = node.score()
        # success_rate=100% → 100, response_time_bonus=+20 (<500ms), type_bonus=+10
        # But is_synced=False and total_requests>0 → -100 sync penalty
        # So: 100 + 20 + 10 - 100 = 30
        # With synced=True it should be >100
        node.is_synced = True
        score_synced = node.score()
        assert score_synced > 100
        assert score == 30.0  # Unsynced gets heavy penalty

    def test_score_penalizes_catching_up(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        node.record_success(100)
        node.is_synced = False
        score = node.score()
        assert score < 50  # Heavy penalty

    def test_score_penalizes_stale(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        node.record_success(100)
        node.is_synced = True
        node.latest_block_height = 100

        score_current = node.score(best_block_height=100)
        score_stale = node.score(best_block_height=110)  # 10 blocks behind
        assert score_stale < score_current

    def test_score_type_bonuses(self):
        official = NodeHealth(url="http://a:1", chain_id="t", node_type=NodeType.OFFICIAL)
        peer = NodeHealth(url="http://b:1", chain_id="t", node_type=NodeType.PEER)
        assert official.score() > peer.score()

    def test_serialization_roundtrip(self):
        node = NodeHealth(
            url="http://example.com:26657",
            chain_id="test-1",
            node_type=NodeType.VALIDATOR,
        )
        node.record_success(150)
        node.record_success(200)
        node.is_synced = True
        node.latest_block_height = 1234
        node.moniker = "TestNode"
        node.weight = 42

        data = node.to_dict()
        restored = NodeHealth.from_dict(data)

        assert restored.url == node.url
        assert restored.node_type == NodeType.VALIDATOR
        assert restored.total_requests == 2
        assert restored.success_count == 2
        assert restored.latest_block_height == 1234
        assert restored.moniker == "TestNode"
        assert restored.weight == 42

    def test_force_reset_backoff(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        for _ in range(10):
            node.record_failure()

        assert node.is_in_backoff()
        assert node.circuit_breaker.state == CircuitState.OPEN

        node.force_reset_backoff()
        assert not node.is_in_backoff()
        assert node.circuit_breaker.state == CircuitState.CLOSED
        assert node.is_available()

    def test_update_health(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        node.update_health(
            is_synced=True,
            latest_block_height=500,
            response_time_ms=120,
            moniker="MyNode",
        )
        assert node.is_synced is True
        assert node.latest_block_height == 500
        assert node.total_requests == 1
        assert node.success_count == 1
        assert node.moniker == "MyNode"

    def test_update_health_failure(self):
        node = NodeHealth(url="http://a:1", chain_id="t")
        node.update_health_failure()
        assert node.total_requests == 1
        assert node.failure_count == 1
        assert node.consecutive_failures == 1
