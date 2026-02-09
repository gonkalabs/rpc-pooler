"""
Redis-backed state persistence for the node pool.

Handles saving/loading node health data, worker coordination locks,
and shared metrics counters across multiple workers.
"""

from __future__ import annotations

import json
import logging
import time
from typing import TYPE_CHECKING

import redis.asyncio as aioredis

if TYPE_CHECKING:
    from src.health import NodeHealth

logger = logging.getLogger("rpc_pooler.redis_store")


class RedisStore:
    """
    Async Redis store for persisting pool state across workers.

    Key layout:
        {prefix}:nodes:{chain_id}              → HASH of node_id → JSON(NodeHealth)
        {prefix}:best_height:{chain_id}         → STRING of best block height
        {prefix}:lock:primary                   → STRING with TTL (primary worker lock)
        {prefix}:metrics:{chain_id}:{node_id}   → HASH of metric counters
    """

    def __init__(self, redis_url: str = "redis://localhost:6379/0", key_prefix: str = "rpc_pool") -> None:
        self.redis_url = redis_url
        self.prefix = key_prefix
        self._redis: aioredis.Redis | None = None

    async def connect(self) -> None:
        """Establish Redis connection."""
        self._redis = aioredis.from_url(
            self.redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            retry_on_timeout=True,
        )
        # Verify connection
        await self._redis.ping()
        logger.info("Connected to Redis at %s", self.redis_url)

    async def disconnect(self) -> None:
        """Close Redis connection."""
        if self._redis:
            await self._redis.aclose()
            self._redis = None

    @property
    def redis(self) -> aioredis.Redis:
        if self._redis is None:
            raise RuntimeError("RedisStore not connected. Call connect() first.")
        return self._redis

    def _key(self, *parts: str) -> str:
        return ":".join([self.prefix, *parts])

    # ----- Node persistence -----

    async def save_nodes(self, chain_id: str, nodes: list[NodeHealth]) -> int:
        """
        Save all nodes for a chain to Redis. Returns count saved.
        Uses a pipeline for efficiency.
        """
        key = self._key("nodes", chain_id)
        pipe = self.redis.pipeline()

        # Clear existing and write fresh — avoids stale entries
        pipe.delete(key)
        for node in nodes:
            pipe.hset(key, node.node_id, json.dumps(node.to_dict()))

        await pipe.execute()
        logger.debug("Saved %d nodes for chain %s", len(nodes), chain_id)
        return len(nodes)

    async def load_nodes(self, chain_id: str) -> list[dict]:
        """
        Load all nodes for a chain from Redis.
        Returns list of dicts (caller converts to NodeHealth).
        """
        key = self._key("nodes", chain_id)
        raw = await self.redis.hgetall(key)

        nodes = []
        for node_data in raw.values():
            try:
                nodes.append(json.loads(node_data))
            except (json.JSONDecodeError, TypeError):
                logger.warning("Skipping corrupt node data in Redis")
                continue

        logger.debug("Loaded %d nodes for chain %s", len(nodes), chain_id)
        return nodes

    async def save_node(self, chain_id: str, node: NodeHealth) -> None:
        """Save/update a single node."""
        key = self._key("nodes", chain_id)
        await self.redis.hset(key, node.node_id, json.dumps(node.to_dict()))

    async def remove_node(self, chain_id: str, node_id: str) -> None:
        """Remove a single node."""
        key = self._key("nodes", chain_id)
        await self.redis.hdel(key, node_id)

    async def get_node_count(self, chain_id: str) -> int:
        """Get the number of nodes stored for a chain."""
        key = self._key("nodes", chain_id)
        return await self.redis.hlen(key)

    # ----- Best block height -----

    async def set_best_height(self, chain_id: str, height: int) -> None:
        key = self._key("best_height", chain_id)
        await self.redis.set(key, str(height))

    async def get_best_height(self, chain_id: str) -> int:
        key = self._key("best_height", chain_id)
        val = await self.redis.get(key)
        return int(val) if val else 0

    # ----- Primary worker lock -----

    async def try_acquire_primary_lock(self, worker_id: str, ttl_seconds: int = 300) -> bool:
        """
        Try to become the primary worker. Uses SET NX EX for atomic
        acquire with TTL. Returns True if this worker is now primary.
        """
        key = self._key("lock", "primary")
        acquired = await self.redis.set(key, worker_id, nx=True, ex=ttl_seconds)
        if acquired:
            logger.info("Worker %s acquired primary lock (TTL=%ds)", worker_id, ttl_seconds)
        return bool(acquired)

    async def renew_primary_lock(self, worker_id: str, ttl_seconds: int = 300) -> bool:
        """
        Renew the primary lock if we still hold it.
        Returns False if someone else took over.
        """
        key = self._key("lock", "primary")
        current = await self.redis.get(key)
        if current == worker_id:
            await self.redis.expire(key, ttl_seconds)
            return True
        return False

    async def release_primary_lock(self, worker_id: str) -> None:
        """Release the primary lock if we hold it."""
        key = self._key("lock", "primary")
        current = await self.redis.get(key)
        if current == worker_id:
            await self.redis.delete(key)
            logger.info("Worker %s released primary lock", worker_id)

    async def is_primary(self, worker_id: str) -> bool:
        """Check if this worker currently holds the primary lock."""
        key = self._key("lock", "primary")
        current = await self.redis.get(key)
        return current == worker_id

    # ----- Shared metrics / counters -----

    async def increment_node_requests(self, chain_id: str, node_id: str, success: bool) -> None:
        """
        Increment shared request counters for a node.
        Secondary workers call this to report metrics back to the primary.
        """
        key = self._key("metrics", chain_id, node_id)
        pipe = self.redis.pipeline()
        pipe.hincrby(key, "total_requests", 1)
        if success:
            pipe.hincrby(key, "success_count", 1)
        else:
            pipe.hincrby(key, "failure_count", 1)
        pipe.hset(key, "last_update", str(time.time()))
        await pipe.execute()

    async def get_node_metrics(self, chain_id: str, node_id: str) -> dict[str, int]:
        """Get shared metric counters for a node."""
        key = self._key("metrics", chain_id, node_id)
        raw = await self.redis.hgetall(key)
        return {
            "total_requests": int(raw.get("total_requests", 0)),
            "success_count": int(raw.get("success_count", 0)),
            "failure_count": int(raw.get("failure_count", 0)),
        }

    async def flush_node_metrics(self, chain_id: str, node_id: str) -> dict[str, int]:
        """
        Get and reset shared metric counters (for primary to consume).
        Uses GETDEL pattern via pipeline.
        """
        key = self._key("metrics", chain_id, node_id)
        pipe = self.redis.pipeline()
        pipe.hgetall(key)
        pipe.delete(key)
        results = await pipe.execute()

        raw = results[0] if results[0] else {}
        return {
            "total_requests": int(raw.get("total_requests", 0)),
            "success_count": int(raw.get("success_count", 0)),
            "failure_count": int(raw.get("failure_count", 0)),
        }

    # ----- Health check -----

    async def ping(self) -> bool:
        """Check Redis connectivity."""
        try:
            await self.redis.ping()
            return True
        except Exception:
            return False
