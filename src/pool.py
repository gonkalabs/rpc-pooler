"""
Node pool manager — the orchestrator.

Manages the lifecycle of all nodes for a chain: runs discovery to find
them, health checks to verify them, and provides node selection for the
proxy layer.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone

import httpx

from src import metrics
from src.config import ChainConfig
from src.discovery import (
    ChainRegistryDiscovery,
    DNSDiscovery,
    DiscoveryPlugin,
    NodeEndpoint,
    PeerCrawlDiscovery,
    ParticipantDiscovery,
    StaticDiscovery,
)
from src.health import NodeHealth, NodeType
from src.redis_store import RedisStore
from src.router import NodeSelector, RoutingPlan

logger = logging.getLogger("rpc_pooler.pool")


class NodePool:
    """
    Manages the node pool for a single chain.

    Responsibilities:
    - Node lifecycle (add, remove, prune)
    - Discovery orchestration
    - Health check orchestration
    - Node selection for routing
    - State persistence to Redis
    """

    def __init__(
        self,
        chain_config: ChainConfig,
        redis_store: RedisStore | None = None,
    ) -> None:
        self.config = chain_config
        self.chain_id = chain_config.chain_id
        self.redis = redis_store

        # Node storage: node_id → NodeHealth
        self._nodes: dict[str, NodeHealth] = {}
        self._lock = asyncio.Lock()

        # Node selector for routing
        self.selector = NodeSelector(chain_config)

        # Best block height across all nodes
        self.best_block_height: int = 0

        # Discovery plugins
        self._discovery_plugins: list[DiscoveryPlugin] = []
        self._init_discovery_plugins()

        # Health check state
        self._health_check_concurrency = 20
        self._health_check_timeout = chain_config.health.timeout_seconds

    def _init_discovery_plugins(self) -> None:
        """Initialize all configured discovery plugins."""
        # Static seeds — always enabled
        self._discovery_plugins.append(StaticDiscovery(self.config))

        # Chain registry
        if self.config.discovery.chain_registry.enabled:
            self._discovery_plugins.append(
                ChainRegistryDiscovery(
                    self.config.discovery.chain_registry,
                    self.chain_id,
                )
            )

        # Peer crawl
        if self.config.discovery.peer_crawl.enabled:
            self._discovery_plugins.append(
                PeerCrawlDiscovery(
                    self.config.discovery.peer_crawl,
                    self.chain_id,
                )
            )

        # Participant extraction
        if self.config.discovery.participant_extraction.enabled:
            self._discovery_plugins.append(
                ParticipantDiscovery(
                    self.config.discovery.participant_extraction,
                    self.chain_id,
                )
            )

        # DNS
        if self.config.discovery.dns.enabled:
            self._discovery_plugins.append(
                DNSDiscovery(
                    self.config.discovery.dns,
                    self.chain_id,
                )
            )

    # ----- Node access -----

    @property
    def nodes(self) -> list[NodeHealth]:
        """All nodes in the pool."""
        return list(self._nodes.values())

    @property
    def healthy_nodes(self) -> list[NodeHealth]:
        """Nodes that are synced and available."""
        return [n for n in self._nodes.values() if n.is_synced and n.is_available()]

    @property
    def available_nodes(self) -> list[NodeHealth]:
        """Nodes that can serve requests (not in backoff/circuit-open)."""
        return [n for n in self._nodes.values() if n.is_available()]

    def get_node(self, node_id: str) -> NodeHealth | None:
        return self._nodes.get(node_id)

    @property
    def node_count(self) -> int:
        return len(self._nodes)

    # ----- Node selection for routing -----

    def select_nodes(
        self,
        method: str,
        *,
        sticky_key: str | None = None,
        strategy_override: str | None = None,
    ) -> RoutingPlan:
        """Select nodes for a request. Delegates to NodeSelector."""
        return self.selector.select_nodes(
            nodes=self.nodes,
            method=method,
            best_block_height=self.best_block_height,
            sticky_key=sticky_key,
            strategy_override=strategy_override,
        )

    # ----- Node management -----

    async def add_node(self, endpoint: NodeEndpoint) -> NodeHealth:
        """Add or update a node in the pool."""
        async with self._lock:
            existing = self._nodes.get(endpoint.node_id)
            if existing:
                # Update metadata but keep performance data
                existing.last_seen_by_discovery = datetime.now(timezone.utc)
                if endpoint.moniker:
                    existing.moniker = endpoint.moniker
                if endpoint.weight:
                    existing.weight = endpoint.weight
                return existing

            # Create new node
            node = NodeHealth(
                url=endpoint.url,
                chain_id=endpoint.chain_id or self.chain_id,
                node_type=endpoint.node_type,
                moniker=endpoint.moniker,
                network=self.config.display_name or self.chain_id,
                weight=endpoint.weight,
                backoff_base_s=self.config.backoff.base_seconds,
                backoff_max_s=self.config.backoff.max_seconds,
                backoff_multiplier=self.config.backoff.multiplier,
            )
            self._nodes[node.node_id] = node
            return node

    async def remove_node(self, node_id: str) -> bool:
        """Remove a node from the pool."""
        async with self._lock:
            if node_id in self._nodes:
                del self._nodes[node_id]
                return True
            return False

    async def add_node_manual(self, url: str, node_type: str = "peer") -> NodeHealth:
        """Manually add a node (from admin API)."""
        endpoint = NodeEndpoint(
            url=url,
            node_type=NodeType(node_type),
            chain_id=self.chain_id,
            source="manual",
        )
        return await self.add_node(endpoint)

    # ----- Discovery -----

    async def run_discovery(self) -> dict[str, int]:
        """
        Run all enabled discovery plugins and merge results into the pool.
        Returns counts: {source: nodes_found}.
        """
        start = time.monotonic()
        results: dict[str, int] = {}
        all_endpoints: list[NodeEndpoint] = []

        # Update plugins that need current node list
        healthy = self.healthy_nodes
        for plugin in self._discovery_plugins:
            if isinstance(plugin, PeerCrawlDiscovery):
                plugin.set_seed_nodes(healthy)
            elif isinstance(plugin, ParticipantDiscovery):
                plugin.set_base_nodes(healthy)

        # Run all plugins concurrently
        tasks = []
        for plugin in self._discovery_plugins:
            if plugin.enabled:
                tasks.append(self._run_plugin(plugin))

        plugin_results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in plugin_results:
            if isinstance(result, Exception):
                logger.error("Discovery plugin failed: %s", result)
                continue
            if isinstance(result, tuple):
                name, endpoints = result
                results[name] = len(endpoints)
                all_endpoints.extend(endpoints)

                # Record metrics
                metrics.DISCOVERY_NODES_FOUND.labels(
                    chain=self.chain_id, source=name
                ).set(len(endpoints))

        # Deduplicate and merge into pool
        seen: set[str] = set()
        new_count = 0
        for endpoint in all_endpoints:
            if endpoint.node_id in seen:
                continue
            seen.add(endpoint.node_id)

            node = await self.add_node(endpoint)
            if node.total_requests == 0:  # Truly new
                new_count += 1

        elapsed = time.monotonic() - start
        metrics.DISCOVERY_DURATION.labels(
            chain=self.chain_id, source="all"
        ).observe(elapsed)

        logger.info(
            "Discovery complete for %s: %d new, %d total, sources=%s (%.1fs)",
            self.chain_id,
            new_count,
            len(self._nodes),
            results,
            elapsed,
        )

        return results

    async def _run_plugin(self, plugin: DiscoveryPlugin) -> tuple[str, list[NodeEndpoint]]:
        """Run a single discovery plugin with timing."""
        start = time.monotonic()
        try:
            endpoints = await plugin.discover()
            elapsed = time.monotonic() - start
            metrics.DISCOVERY_DURATION.labels(
                chain=self.chain_id, source=plugin.name
            ).observe(elapsed)
            return plugin.name, endpoints
        except Exception as e:
            logger.error("Discovery plugin %s failed: %s", plugin.name, e)
            return plugin.name, []

    # ----- Health checks -----

    async def run_health_checks(self, sample_size: int = 50) -> dict[str, int]:
        """
        Run health checks on a sample of nodes.

        Prioritizes:
        - Nodes not checked recently
        - Nodes with degraded scores
        - Always includes all official/seed nodes

        Returns: {"checked": N, "healthy": N, "unhealthy": N}
        """
        start = time.monotonic()
        nodes_to_check = self._select_health_check_sample(sample_size)

        if not nodes_to_check:
            return {"checked": 0, "healthy": 0, "unhealthy": 0}

        # Run checks with concurrency limit
        sem = asyncio.Semaphore(self._health_check_concurrency)
        results = {"checked": 0, "healthy": 0, "unhealthy": 0}

        async def check_with_sem(node: NodeHealth) -> bool:
            async with sem:
                return await self._health_check_single(node)

        tasks = [check_with_sem(node) for node in nodes_to_check]
        check_results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in check_results:
            results["checked"] += 1
            if isinstance(result, Exception):
                results["unhealthy"] += 1
                metrics.HEALTH_CHECK_TOTAL.labels(chain=self.chain_id, result="failure").inc()
            elif result:
                results["healthy"] += 1
                metrics.HEALTH_CHECK_TOTAL.labels(chain=self.chain_id, result="success").inc()
            else:
                results["unhealthy"] += 1
                metrics.HEALTH_CHECK_TOTAL.labels(chain=self.chain_id, result="failure").inc()

        # Update best block height
        if self._nodes:
            heights = [n.latest_block_height for n in self._nodes.values() if n.latest_block_height > 0]
            if heights:
                self.best_block_height = max(heights)
                metrics.BEST_BLOCK_HEIGHT.labels(chain=self.chain_id).set(self.best_block_height)

        # Update node metrics
        self._update_node_metrics()

        # Check for emergency state
        self._check_emergency_state()

        elapsed = time.monotonic() - start
        metrics.HEALTH_CHECK_DURATION.labels(chain=self.chain_id).observe(elapsed)

        logger.info(
            "Health checks for %s: %d/%d healthy (%.1fs)",
            self.chain_id,
            results["healthy"],
            results["checked"],
            elapsed,
        )

        return results

    def _select_health_check_sample(self, sample_size: int) -> list[NodeHealth]:
        """Select which nodes to health check this round."""
        all_nodes = list(self._nodes.values())
        if not all_nodes:
            return []

        # Always include official/seed nodes
        officials = [n for n in all_nodes if n.node_type == NodeType.OFFICIAL]
        others = [n for n in all_nodes if n.node_type != NodeType.OFFICIAL]

        # Sort others by priority: unchecked first, then by score (worst first)
        others.sort(key=lambda n: (
            n.last_health_check is not None,  # Unchecked first
            n.score(self.best_block_height),  # Then worst score first
        ))

        remaining = max(0, sample_size - len(officials))
        return officials + others[:remaining]

    async def _health_check_single(self, node: NodeHealth) -> bool:
        """
        Health check a single node by hitting its status endpoint.
        Returns True if healthy.
        """
        endpoint = f"{node.url.rstrip('/')}{self.config.health.endpoint}"
        start = time.monotonic()

        try:
            async with httpx.AsyncClient(timeout=float(self._health_check_timeout)) as client:
                resp = await client.get(endpoint)
                resp.raise_for_status()
                data = resp.json()

            elapsed_ms = (time.monotonic() - start) * 1000

            # Extract sync status and block height using configured field paths
            catching_up = self._extract_field(data, self.config.health.sync_check_field)
            block_height = self._extract_field(data, self.config.health.block_height_field)

            is_synced = not bool(catching_up) if catching_up is not None else True
            height = int(block_height) if block_height else 0

            # Extract optional metadata
            node_info = data.get("result", data).get("node_info", {})
            moniker = node_info.get("moniker", "")
            chain_id_from_node = node_info.get("network", "")

            node.update_health(
                is_synced=is_synced,
                latest_block_height=height,
                response_time_ms=elapsed_ms,
                moniker=moniker,
                chain_id=chain_id_from_node or node.chain_id,
            )

            return is_synced

        except Exception as e:
            logger.debug("Health check failed for %s: %s", node.url, e)
            node.update_health_failure()
            return False

    @staticmethod
    def _extract_field(data: dict, field_path: str) -> object:
        """Extract a value from nested dict using dot notation."""
        parts = field_path.split(".")
        current = data
        for part in parts:
            if isinstance(current, dict):
                current = current.get(part)
            else:
                return None
        return current

    def _check_emergency_state(self) -> None:
        """
        If ALL nodes are in backoff or circuit-open, emergency reset
        official/seed nodes so we don't go completely dark.
        """
        available = [n for n in self._nodes.values() if n.is_available()]
        if available:
            return

        # Emergency! Reset official nodes
        officials = [n for n in self._nodes.values() if n.node_type == NodeType.OFFICIAL]
        if not officials:
            # No officials — reset best-scoring nodes
            all_sorted = sorted(self._nodes.values(), key=lambda n: n.success_rate, reverse=True)
            officials = all_sorted[:3]

        for node in officials:
            node.force_reset_backoff()
            logger.warning("Emergency reset: cleared backoff for %s", node.url)

    def _update_node_metrics(self) -> None:
        """Push current node metrics to Prometheus."""
        counts: dict[str, dict[str, int]] = {}

        for node in self._nodes.values():
            t = node.node_type.value
            if t not in counts:
                counts[t] = {"healthy": 0, "unhealthy": 0, "backoff": 0}

            if node.is_in_backoff():
                counts[t]["backoff"] += 1
            elif node.is_synced and node.is_available():
                counts[t]["healthy"] += 1
            else:
                counts[t]["unhealthy"] += 1

            # Per-node metrics
            metrics.update_node_metrics(
                chain=self.chain_id,
                node=node.node_id,
                node_type=t,
                score=node.score(self.best_block_height),
                block_height=node.latest_block_height,
            )

            # Circuit breaker state
            cb_state = {"closed": 0, "half_open": 1, "open": 2}
            metrics.CIRCUIT_BREAKER_STATE.labels(
                chain=self.chain_id, node=node.node_id
            ).set(cb_state.get(node.circuit_breaker.state.value, 0))

        metrics.update_pool_counts(self.chain_id, counts)

    # ----- Pruning -----

    async def prune_stale_nodes(
        self,
        max_age_hours: float = 24.0,
        min_score: float = 10.0,
    ) -> int:
        """
        Remove nodes that haven't been seen by any discovery source
        recently AND have a low score. Never prune official/seed nodes.
        """
        now = datetime.now(timezone.utc)
        to_prune: list[str] = []

        async with self._lock:
            for node_id, node in self._nodes.items():
                # Never prune officials
                if node.node_type == NodeType.OFFICIAL:
                    continue

                age_hours = (now - node.last_seen_by_discovery).total_seconds() / 3600
                score = node.score(self.best_block_height)

                if age_hours > max_age_hours and score < min_score:
                    to_prune.append(node_id)

            for node_id in to_prune:
                del self._nodes[node_id]

        if to_prune:
            logger.info("Pruned %d stale nodes from %s", len(to_prune), self.chain_id)

        return len(to_prune)

    # ----- Persistence -----

    async def save_to_redis(self) -> None:
        """Persist current pool state to Redis."""
        if not self.redis:
            return

        nodes = list(self._nodes.values())
        await self.redis.save_nodes(self.chain_id, nodes)
        await self.redis.set_best_height(self.chain_id, self.best_block_height)

    async def load_from_redis(self) -> int:
        """Load pool state from Redis (warm start)."""
        if not self.redis:
            return 0

        node_dicts = await self.redis.load_nodes(self.chain_id)
        loaded = 0

        async with self._lock:
            for data in node_dicts:
                try:
                    node = NodeHealth.from_dict(data)
                    self._nodes[node.node_id] = node
                    loaded += 1
                except Exception as e:
                    logger.warning("Failed to load node from Redis: %s", e)

        self.best_block_height = await self.redis.get_best_height(self.chain_id)
        logger.info("Loaded %d nodes from Redis for %s", loaded, self.chain_id)
        return loaded

    # ----- Status -----

    def get_status(self) -> dict:
        """Get pool status summary."""
        total = len(self._nodes)
        healthy = len(self.healthy_nodes)
        available = len(self.available_nodes)
        in_backoff = sum(1 for n in self._nodes.values() if n.is_in_backoff())

        by_type: dict[str, int] = {}
        for node in self._nodes.values():
            t = node.node_type.value
            by_type[t] = by_type.get(t, 0) + 1

        return {
            "chain_id": self.chain_id,
            "display_name": self.config.display_name or self.chain_id,
            "total_nodes": total,
            "healthy_nodes": healthy,
            "available_nodes": available,
            "in_backoff": in_backoff,
            "best_block_height": self.best_block_height,
            "nodes_by_type": by_type,
        }


# ===========================================================================
# LCD Pool — Cosmos REST/LCD API nodes (port 1317)
# ===========================================================================


class LcdPool:
    """
    Manages a pool of Cosmos LCD/REST API nodes for a chain.

    LCD nodes are derived from the same hosts discovered by the RPC pool,
    but on a different port (typically 1317). They serve Cosmos SDK REST
    endpoints like /cosmos/..., /productscience/..., etc.
    """

    def __init__(
        self,
        chain_config: ChainConfig,
        rpc_pool: NodePool,
        redis_store: RedisStore | None = None,
    ) -> None:
        self.config = chain_config
        self.lcd_config = chain_config.lcd
        self.chain_id = chain_config.chain_id
        self.rpc_pool = rpc_pool
        self.redis = redis_store

        # LCD node storage: node_id → NodeHealth
        self._nodes: dict[str, NodeHealth] = {}
        self._lock = asyncio.Lock()

        self._health_check_concurrency = 20

    @property
    def nodes(self) -> list[NodeHealth]:
        return list(self._nodes.values())

    @property
    def healthy_nodes(self) -> list[NodeHealth]:
        return [n for n in self._nodes.values() if n.is_synced and n.is_available()]

    @property
    def available_nodes(self) -> list[NodeHealth]:
        return [n for n in self._nodes.values() if n.is_available()]

    def get_node(self, node_id: str) -> NodeHealth | None:
        return self._nodes.get(node_id)

    def select_nodes_for_lcd(self) -> list[NodeHealth]:
        """Select best LCD nodes for routing (score-sorted)."""
        available = [n for n in self._nodes.values() if n.is_available()]
        if not available:
            # Emergency: reset best nodes
            all_sorted = sorted(self._nodes.values(), key=lambda n: n.success_rate, reverse=True)
            for node in all_sorted[:3]:
                node.force_reset_backoff()
            available = [n for n in self._nodes.values() if n.is_available()]

        available.sort(key=lambda n: n.score(), reverse=True)
        return available

    async def sync_from_rpc_pool(self) -> int:
        """
        Derive LCD nodes from the RPC pool's discovered hosts.
        For each RPC node, create a corresponding LCD node on the LCD port.
        """
        lcd_port = self.lcd_config.port
        new_count = 0

        async with self._lock:
            for rpc_node in self.rpc_pool.nodes:
                # Extract host from RPC URL and build LCD URL
                lcd_url = self._rpc_to_lcd_url(rpc_node.url, lcd_port)
                if not lcd_url:
                    continue

                node_id = NodeHealth._normalize_url(lcd_url)
                if node_id not in self._nodes:
                    node = NodeHealth(
                        url=lcd_url,
                        chain_id=self.chain_id,
                        node_type=rpc_node.node_type,
                        moniker=rpc_node.moniker,
                        network=rpc_node.network,
                        weight=rpc_node.weight,
                        backoff_base_s=self.config.backoff.base_seconds,
                        backoff_max_s=self.config.backoff.max_seconds,
                        backoff_multiplier=self.config.backoff.multiplier,
                    )
                    self._nodes[node.node_id] = node
                    new_count += 1

        if new_count:
            logger.info("LCD pool: synced %d new nodes from RPC pool for %s (total: %d)",
                        new_count, self.chain_id, len(self._nodes))
        return new_count

    async def run_health_checks(self, sample_size: int = 50) -> dict[str, int]:
        """Health check LCD nodes via a lightweight LCD endpoint."""
        all_nodes = list(self._nodes.values())
        if not all_nodes:
            return {"checked": 0, "healthy": 0, "unhealthy": 0}

        # Prioritize unchecked, then lowest score
        all_nodes.sort(key=lambda n: (
            n.last_health_check is not None,
            n.score(),
        ))
        to_check = all_nodes[:sample_size]

        sem = asyncio.Semaphore(self._health_check_concurrency)
        results = {"checked": 0, "healthy": 0, "unhealthy": 0}

        async def check(node: NodeHealth) -> bool:
            async with sem:
                return await self._health_check_single(node)

        tasks = [check(node) for node in to_check]
        check_results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in check_results:
            results["checked"] += 1
            if isinstance(result, Exception) or not result:
                results["unhealthy"] += 1
            else:
                results["healthy"] += 1

        logger.info("LCD health checks for %s: %d/%d healthy",
                     self.chain_id, results["healthy"], results["checked"])
        return results

    async def _health_check_single(self, node: NodeHealth) -> bool:
        """Health check a single LCD node."""
        endpoint = f"{node.url.rstrip('/')}{self.lcd_config.health_endpoint}"
        start = time.monotonic()

        try:
            async with httpx.AsyncClient(timeout=float(self.lcd_config.health_timeout_seconds)) as client:
                resp = await client.get(endpoint)
                resp.raise_for_status()
                data = resp.json()

            elapsed_ms = (time.monotonic() - start) * 1000

            # The syncing endpoint returns {"syncing": false} when healthy
            syncing = data.get("syncing", True)
            is_synced = not syncing

            node.update_health(
                is_synced=is_synced,
                latest_block_height=0,  # LCD doesn't report height easily
                response_time_ms=elapsed_ms,
            )
            return is_synced

        except Exception as e:
            logger.debug("LCD health check failed for %s: %s", node.url, e)
            node.update_health_failure()
            return False

    async def save_to_redis(self) -> None:
        if not self.redis:
            return
        key = f"{self.chain_id}:lcd"
        nodes = list(self._nodes.values())
        await self.redis.save_nodes(key, nodes)

    async def load_from_redis(self) -> int:
        if not self.redis:
            return 0
        key = f"{self.chain_id}:lcd"
        node_dicts = await self.redis.load_nodes(key)
        loaded = 0
        async with self._lock:
            for data in node_dicts:
                try:
                    node = NodeHealth.from_dict(data)
                    self._nodes[node.node_id] = node
                    loaded += 1
                except Exception:
                    continue
        if loaded:
            logger.info("LCD pool: loaded %d nodes from Redis for %s", loaded, self.chain_id)
        return loaded

    def get_status(self) -> dict:
        total = len(self._nodes)
        healthy = len(self.healthy_nodes)
        return {
            "total_nodes": total,
            "healthy_nodes": healthy,
            "available_nodes": len(self.available_nodes),
        }

    @staticmethod
    def _rpc_to_lcd_url(rpc_url: str, lcd_port: int) -> str | None:
        """Convert an RPC URL to an LCD URL by swapping the port."""
        try:
            from urllib.parse import urlparse
            parsed = urlparse(rpc_url)
            host = parsed.hostname
            if not host:
                return None
            return f"http://{host}:{lcd_port}"
        except Exception:
            return None
