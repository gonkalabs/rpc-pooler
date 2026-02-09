"""
RPC Pooler — main entrypoint.

Sets up the FastAPI application, initializes pools for each configured
chain, starts background tasks (health checks, discovery), and handles
worker coordination via Redis.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncGenerator

import uvicorn
from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from src.admin import configure_admin, router as admin_router
from src.config import AppConfig
from src.metrics import SERVICE_INFO
from src.pool import LcdPool, NodePool
from src.proxy import RpcProxy
from src.rate_limit import GlobalLimiter, InboundLimiter, OutboundLimiter, TenantLimits
from src.redis_store import RedisStore

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

LOG_FORMAT_TEXT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
LOG_FORMAT_JSON = '{"time":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","message":"%(message)s"}'


def setup_logging(level: str = "info", fmt: str = "text") -> None:
    log_level = getattr(logging, level.upper(), logging.INFO)
    log_format = LOG_FORMAT_JSON if fmt == "json" else LOG_FORMAT_TEXT
    logging.basicConfig(level=log_level, format=log_format, force=True)
    # Quiet down noisy loggers
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)


logger = logging.getLogger("rpc_pooler")

# ---------------------------------------------------------------------------
# Global state
# ---------------------------------------------------------------------------

_config: AppConfig | None = None
_redis: RedisStore | None = None
_pools: dict[str, NodePool] = {}
_lcd_pools: dict[str, LcdPool] = {}
_proxy: RpcProxy | None = None
_worker_id: str = str(uuid.uuid4())[:8]
_background_tasks: list[asyncio.Task] = []


# ---------------------------------------------------------------------------
# Background tasks
# ---------------------------------------------------------------------------


async def _health_check_loop(pool: NodePool, interval_s: int) -> None:
    """Periodically run health checks for a chain."""
    await asyncio.sleep(5)  # Initial delay to let discovery run first
    while True:
        try:
            await pool.run_health_checks()
            await pool.save_to_redis()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Health check loop error for %s: %s", pool.chain_id, e)
        await asyncio.sleep(interval_s)


async def _discovery_loop(pool: NodePool, interval_s: int = 600) -> None:
    """Periodically run discovery for a chain."""
    while True:
        try:
            await pool.run_discovery()
            await pool.run_health_checks()  # Check new nodes immediately
            await pool.save_to_redis()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Discovery loop error for %s: %s", pool.chain_id, e)
        await asyncio.sleep(interval_s)


async def _prune_loop(pool: NodePool, interval_s: int = 3600) -> None:
    """Periodically prune stale nodes."""
    await asyncio.sleep(60)
    while True:
        try:
            await pool.prune_stale_nodes()
            await pool.save_to_redis()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Prune loop error for %s: %s", pool.chain_id, e)
        await asyncio.sleep(interval_s)


async def _lcd_sync_and_health_loop(lcd_pool: LcdPool, interval_s: int = 120) -> None:
    """Periodically sync LCD nodes from RPC pool and health check them."""
    await asyncio.sleep(15)  # Let RPC discovery + health run first
    while True:
        try:
            await lcd_pool.sync_from_rpc_pool()
            await lcd_pool.run_health_checks()
            await lcd_pool.save_to_redis()
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("LCD sync/health loop error for %s: %s", lcd_pool.chain_id, e)
        await asyncio.sleep(interval_s)


async def _primary_lock_loop(redis: RedisStore) -> None:
    """Maintain primary worker lock."""
    while True:
        try:
            is_primary = await redis.is_primary(_worker_id)
            if not is_primary:
                acquired = await redis.try_acquire_primary_lock(_worker_id)
                if acquired:
                    logger.info("Worker %s became primary", _worker_id)
            else:
                await redis.renew_primary_lock(_worker_id)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("Primary lock error: %s", e)
        await asyncio.sleep(60)


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Application startup/shutdown lifecycle."""
    global _config, _redis, _pools, _lcd_pools, _proxy

    logger.info("Starting RPC Pooler (worker=%s)", _worker_id)

    # Load config
    config_path = os.environ.get("RPC_POOLER_CONFIG", "config/config.yaml")
    chains_dir = os.environ.get("RPC_POOLER_CHAINS_DIR", "config/chains")
    _config = AppConfig(config_path, chains_dir)

    setup_logging(_config.service.logging.level, _config.service.logging.format)

    # Set service info metric
    SERVICE_INFO.info({
        "version": "0.1.0",
        "worker_id": _worker_id,
        "chains": ",".join(_config.chain_ids),
    })

    # Connect to Redis
    _redis = RedisStore(
        redis_url=os.environ.get("REDIS_URL", _config.service.redis.url),
        key_prefix=_config.service.redis.key_prefix,
    )

    redis_connected = False
    try:
        await _redis.connect()
        redis_connected = True
        logger.info("Redis connected")
    except Exception as e:
        logger.warning("Redis connection failed: %s — running without persistence", e)
        _redis = None

    # Initialize pools for each chain
    for chain_id, chain_config in _config.chains.items():
        pool = NodePool(chain_config, _redis)

        # Try warm start from Redis
        if _redis:
            loaded = await pool.load_from_redis()
            if loaded:
                logger.info("Warm start: loaded %d nodes for %s", loaded, chain_id)

        _pools[chain_id] = pool

    if not _pools:
        logger.warning("No chains configured! Add chain configs to %s", chains_dir)

    # Initialize LCD pools for chains that have LCD enabled
    for chain_id, chain_config in _config.chains.items():
        if chain_config.lcd.enabled and chain_id in _pools:
            lcd_pool = LcdPool(chain_config, _pools[chain_id], _redis)

            # Try warm start from Redis
            if _redis:
                loaded = await lcd_pool.load_from_redis()
                if loaded:
                    logger.info("LCD warm start: loaded %d nodes for %s", loaded, chain_id)

            _lcd_pools[chain_id] = lcd_pool
            logger.info("LCD pool enabled for %s (port %d, prefixes=%s)",
                        chain_id, chain_config.lcd.port,
                        chain_config.lcd.path_prefixes)

    # Initialize rate limiters
    outbound = OutboundLimiter(max_rps=10.0, max_concurrent=5)
    inbound = InboundLimiter(TenantLimits(
        rps=float(_config.service.rate_limit.default_rps),
        daily_limit=_config.service.rate_limit.default_daily,
    ))
    global_limiter = GlobalLimiter(
        max_concurrent=_config.service.rate_limit.max_concurrent_global,
    )

    # Initialize proxy
    default_chain = list(_pools.keys())[0] if len(_pools) == 1 else None
    _proxy = RpcProxy(
        pools=_pools,
        lcd_pools=_lcd_pools,
        outbound_limiter=outbound,
        inbound_limiter=inbound,
        global_limiter=global_limiter,
        default_chain_id=default_chain,
    )
    await _proxy.startup()

    # Configure admin API
    admin_key = os.environ.get("ADMIN_API_KEY", _config.service.admin.api_key)
    configure_admin(_pools, admin_key, lcd_pools=_lcd_pools)

    # Start background tasks
    # Primary lock (if Redis available)
    if _redis:
        await _redis.try_acquire_primary_lock(_worker_id)
        _background_tasks.append(asyncio.create_task(_primary_lock_loop(_redis)))

    # Per-chain background tasks
    for chain_id, pool in _pools.items():
        chain_cfg = _config.chains[chain_id]

        # Discovery (run immediately on first start)
        _background_tasks.append(asyncio.create_task(_discovery_loop(pool)))

        # Health checks
        _background_tasks.append(asyncio.create_task(
            _health_check_loop(pool, chain_cfg.health.interval_seconds)
        ))

        # Pruning
        _background_tasks.append(asyncio.create_task(_prune_loop(pool)))

    # LCD pool background tasks
    for chain_id, lcd_pool in _lcd_pools.items():
        _background_tasks.append(asyncio.create_task(
            _lcd_sync_and_health_loop(lcd_pool)
        ))

    logger.info(
        "RPC Pooler ready — serving %d chain(s): %s",
        len(_pools),
        ", ".join(_pools.keys()),
    )

    yield

    # Shutdown
    logger.info("Shutting down RPC Pooler...")

    # Cancel background tasks
    for task in _background_tasks:
        task.cancel()
    await asyncio.gather(*_background_tasks, return_exceptions=True)

    # Save state
    for pool in _pools.values():
        await pool.save_to_redis()
    for lcd_pool in _lcd_pools.values():
        await lcd_pool.save_to_redis()

    # Cleanup
    if _proxy:
        await _proxy.shutdown()
    if _redis:
        await _redis.release_primary_lock(_worker_id)
        await _redis.disconnect()

    logger.info("RPC Pooler stopped")


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(
    title="RPC Pooler",
    description="Chain-agnostic RPC node pool with automatic discovery and smart routing",
    version="0.1.0",
    lifespan=lifespan,
    docs_url="/admin/docs",
    redoc_url="/admin/redoc",
)

# Admin routes
app.include_router(admin_router)


# Prometheus metrics endpoint
@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics() -> Response:
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST,
    )


# ---------------------------------------------------------------------------
# Proxy routes — catch-all
# ---------------------------------------------------------------------------


@app.api_route(
    "/{chain_id}/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
    include_in_schema=False,
)
async def proxy_with_chain(chain_id: str, path: str, request: Request) -> Response:
    """Proxy request for a specific chain."""
    if not _proxy:
        return Response(content='{"error":"Service not ready"}', status_code=503)

    # If chain_id isn't a known chain, treat the whole path as single-chain mode
    if chain_id not in _pools:
        return await proxy_default(request)

    return await _proxy.handle_request(request, chain_id=chain_id)


@app.api_route(
    "/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
    include_in_schema=False,
)
async def proxy_default(request: Request) -> Response:
    """Proxy request using default chain (single-chain mode)."""
    if not _proxy:
        return Response(content='{"error":"Service not ready"}', status_code=503)

    return await _proxy.handle_request(request)


@app.post("/", include_in_schema=False)
async def proxy_root_post(request: Request) -> Response:
    """Proxy JSON-RPC POST to root."""
    if not _proxy:
        return Response(content='{"error":"Service not ready"}', status_code=503)

    return await _proxy.handle_request(request)


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------


def main() -> None:
    """CLI entrypoint for the rpc-pooler command."""
    import argparse

    parser = argparse.ArgumentParser(description="RPC Pooler — Smart RPC node pool")
    parser.add_argument("--config", default="config/config.yaml", help="Path to service config")
    parser.add_argument("--chains-dir", default="config/chains", help="Path to chain configs directory")
    parser.add_argument("--host", default=None, help="Override listen host")
    parser.add_argument("--port", type=int, default=None, help="Override listen port")
    parser.add_argument("--chain", default=None, help="Run with a single chain only")
    parser.add_argument("--log-level", default=None, help="Override log level")
    args = parser.parse_args()

    # Set env vars for the lifespan to pick up
    os.environ["RPC_POOLER_CONFIG"] = args.config
    os.environ["RPC_POOLER_CHAINS_DIR"] = args.chains_dir

    # Load config for host/port defaults
    config = AppConfig(args.config, args.chains_dir)

    host = args.host or config.service.server.host
    port = args.port or config.service.server.port
    log_level = args.log_level or config.service.logging.level

    setup_logging(log_level)

    logger.info("Starting RPC Pooler on %s:%d", host, port)

    uvicorn.run(
        "src.main:app",
        host=host,
        port=port,
        log_level=log_level.lower(),
        access_log=False,
    )


if __name__ == "__main__":
    main()
