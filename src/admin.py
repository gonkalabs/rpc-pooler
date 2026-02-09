"""
Admin REST API for monitoring and managing the RPC pooler.

Provides endpoints for pool status, node management, health checks,
and discovery triggers. Protected by API key authentication.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel

if TYPE_CHECKING:
    from src.pool import LcdPool, NodePool

logger = logging.getLogger("rpc_pooler.admin")

router = APIRouter(prefix="/admin", tags=["admin"])

# Will be set during app startup
_pools: dict[str, "NodePool"] = {}
_lcd_pools: dict[str, "LcdPool"] = {}
_admin_api_key: str = ""


def configure_admin(
    pools: dict[str, "NodePool"],
    api_key: str,
    lcd_pools: dict[str, "LcdPool"] | None = None,
) -> None:
    """Configure the admin router with pool references and API key."""
    global _pools, _lcd_pools, _admin_api_key
    _pools = pools
    _lcd_pools = lcd_pools or {}
    _admin_api_key = api_key


def _check_api_key(request: Request) -> None:
    """Verify admin API key if configured."""
    if not _admin_api_key:
        return  # No auth required

    key = request.headers.get("x-api-key") or request.query_params.get("api_key")
    if key != _admin_api_key:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


def _get_pool(chain_id: str) -> "NodePool":
    """Get a pool by chain_id or raise 404."""
    pool = _pools.get(chain_id)
    if not pool:
        raise HTTPException(status_code=404, detail=f"Chain '{chain_id}' not found")
    return pool


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------


class AddNodeRequest(BaseModel):
    url: str
    node_type: str = "peer"


class NodeResponse(BaseModel):
    node_id: str
    url: str
    chain_id: str
    node_type: str
    score: float
    is_synced: bool
    is_available: bool
    latest_block_height: int
    avg_response_time_ms: float
    success_rate: float
    total_requests: int
    consecutive_failures: int
    moniker: str
    weight: int


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.get("/health")
async def service_health(request: Request) -> dict:
    """Service health check."""
    _check_api_key(request)
    return {
        "status": "ok",
        "chains": list(_pools.keys()),
        "total_pools": len(_pools),
    }


@router.get("/pool-status")
async def pool_status_all(request: Request) -> dict:
    """Overview of all chain pools."""
    _check_api_key(request)
    result: dict[str, dict] = {}
    for chain_id, pool in _pools.items():
        status = pool.get_status()
        lcd_pool = _lcd_pools.get(chain_id)
        if lcd_pool:
            status["lcd"] = lcd_pool.get_status()
        result[chain_id] = status
    return {"pools": result}


@router.get("/pool-status/{chain_id}")
async def pool_status(chain_id: str, request: Request) -> dict:
    """Detailed status for a specific chain pool."""
    _check_api_key(request)
    pool = _get_pool(chain_id)
    status = pool.get_status()

    # Add top nodes
    nodes = sorted(
        pool.nodes,
        key=lambda n: n.score(pool.best_block_height),
        reverse=True,
    )[:20]

    status["top_nodes"] = [
        {
            "url": n.url,
            "node_type": n.node_type.value,
            "score": round(n.score(pool.best_block_height), 1),
            "is_synced": n.is_synced,
            "block_height": n.latest_block_height,
            "avg_ms": round(n.avg_response_time_ms, 1),
            "success_rate": round(n.success_rate * 100, 1),
        }
        for n in nodes
    ]

    return status


@router.get("/nodes")
async def list_nodes(
    request: Request,
    chain_id: str | None = Query(None),
    sort_by: str = Query("score"),
    limit: int = Query(100),
) -> dict:
    """List all nodes, optionally filtered by chain."""
    _check_api_key(request)

    all_nodes: list[dict] = []

    chains = [chain_id] if chain_id else list(_pools.keys())
    for cid in chains:
        pool = _pools.get(cid)
        if not pool:
            continue

        for node in pool.nodes:
            all_nodes.append({
                "node_id": node.node_id,
                "url": node.url,
                "chain_id": node.chain_id,
                "node_type": node.node_type.value,
                "score": round(node.score(pool.best_block_height), 1),
                "is_synced": node.is_synced,
                "is_available": node.is_available(),
                "latest_block_height": node.latest_block_height,
                "avg_response_time_ms": round(node.avg_response_time_ms, 1),
                "success_rate": round(node.success_rate * 100, 1),
                "total_requests": node.total_requests,
                "consecutive_failures": node.consecutive_failures,
                "moniker": node.moniker,
                "weight": node.weight,
                "circuit_state": node.circuit_breaker.state.value,
            })

    # Sort
    if sort_by == "score":
        all_nodes.sort(key=lambda n: n["score"], reverse=True)
    elif sort_by == "response_time":
        all_nodes.sort(key=lambda n: n["avg_response_time_ms"])
    elif sort_by == "success_rate":
        all_nodes.sort(key=lambda n: n["success_rate"], reverse=True)
    elif sort_by == "height":
        all_nodes.sort(key=lambda n: n["latest_block_height"], reverse=True)

    return {
        "total": len(all_nodes),
        "nodes": all_nodes[:limit],
    }


@router.get("/nodes/{node_id:path}")
async def get_node(node_id: str, request: Request) -> dict:
    """Get detailed info for a single node."""
    _check_api_key(request)

    for pool in _pools.values():
        node = pool.get_node(node_id)
        if node:
            return node.to_dict()

    raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found")


@router.post("/nodes")
async def add_node(body: AddNodeRequest, request: Request) -> dict:
    """Manually add a node to a chain pool."""
    _check_api_key(request)

    # Try to find which chain this node belongs to by health checking it
    # For now, require chain_id as a query param
    chain_id = request.query_params.get("chain_id")
    if not chain_id:
        raise HTTPException(status_code=400, detail="chain_id query parameter required")

    pool = _get_pool(chain_id)
    node = await pool.add_node_manual(body.url, body.node_type)

    return {
        "status": "added",
        "node_id": node.node_id,
        "url": node.url,
        "chain_id": chain_id,
    }


@router.delete("/nodes/{node_id:path}")
async def remove_node(node_id: str, request: Request) -> dict:
    """Remove a node from all pools."""
    _check_api_key(request)

    removed = False
    for chain_id, pool in _pools.items():
        if await pool.remove_node(node_id):
            removed = True

    if not removed:
        raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found")

    return {"status": "removed", "node_id": node_id}


@router.post("/health-check")
async def trigger_health_check(
    request: Request,
    chain_id: str | None = Query(None),
) -> dict:
    """Trigger an immediate health check."""
    _check_api_key(request)

    results: dict[str, dict] = {}
    chains = [chain_id] if chain_id else list(_pools.keys())

    for cid in chains:
        pool = _pools.get(cid)
        if pool:
            result = await pool.run_health_checks()
            results[cid] = result

    return {"results": results}


@router.post("/discover")
async def trigger_discovery(
    request: Request,
    chain_id: str | None = Query(None),
) -> dict:
    """Trigger an immediate discovery run."""
    _check_api_key(request)

    results: dict[str, dict] = {}
    chains = [chain_id] if chain_id else list(_pools.keys())

    for cid in chains:
        pool = _pools.get(cid)
        if pool:
            result = await pool.run_discovery()
            results[cid] = result

    return {"results": results}
