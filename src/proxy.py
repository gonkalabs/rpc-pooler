"""
Reverse proxy layer — the core product.

Accepts any RPC request and forwards it to the best available node(s)
using the routing plan from the pool manager. Fully transparent to
the caller.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

import httpx
from fastapi import Request, Response
from starlette.responses import JSONResponse

from src import metrics
from src.pool import LcdPool, NodePool
from src.rate_limit import GlobalLimiter, InboundLimiter, OutboundLimiter
from src.router import RoutingStrategy, extract_method

logger = logging.getLogger("rpc_pooler.proxy")


class RpcProxy:
    """
    Transparent reverse proxy for RPC requests.

    Implements three routing strategies:
    - FASTEST_FIRST: Fire to N nodes in parallel, return first success
    - SEQUENTIAL: Try nodes one by one with failover
    - BROADCAST: Send to all healthy nodes (for tx broadcasts)
    """

    def __init__(
        self,
        pools: dict[str, NodePool],
        *,
        lcd_pools: dict[str, LcdPool] | None = None,
        outbound_limiter: OutboundLimiter | None = None,
        inbound_limiter: InboundLimiter | None = None,
        global_limiter: GlobalLimiter | None = None,
        default_chain_id: str | None = None,
    ) -> None:
        self.pools = pools
        self.lcd_pools = lcd_pools or {}
        self.outbound = outbound_limiter or OutboundLimiter()
        self.inbound = inbound_limiter or InboundLimiter()
        self.global_limiter = global_limiter or GlobalLimiter()
        self.default_chain_id = default_chain_id

        # Shared HTTP client for proxying
        self._client: httpx.AsyncClient | None = None

    async def startup(self) -> None:
        """Initialize the shared HTTP client."""
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(30.0, connect=5.0),
            follow_redirects=True,
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        )

    async def shutdown(self) -> None:
        """Close the shared HTTP client."""
        if self._client:
            await self._client.aclose()
            self._client = None

    @property
    def client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("Proxy not started. Call startup() first.")
        return self._client

    # ----- Main proxy handler -----

    def _detect_lcd_request(self, request: Request, chain_id: str) -> str | None:
        """
        Check if this request should be routed to LCD nodes.
        Returns the stripped path if it's an LCD request, None otherwise.

        Detects path prefixes like /chain-api/... or /{chain_id}/chain-api/...
        """
        path = request.url.path.strip("/")

        # Strip chain_id prefix if present
        if path.startswith(f"{chain_id}/"):
            path = path[len(chain_id) + 1:]

        # Check against configured LCD path prefixes
        lcd_pool = self.lcd_pools.get(chain_id)
        if not lcd_pool or not lcd_pool.lcd_config.enabled:
            return None

        for prefix in lcd_pool.lcd_config.path_prefixes:
            if path.startswith(prefix + "/") or path == prefix:
                # Strip the prefix and return the REST path
                rest_path = path[len(prefix):]
                if not rest_path.startswith("/"):
                    rest_path = "/" + rest_path
                return rest_path

        return None

    async def handle_request(
        self,
        request: Request,
        chain_id: str | None = None,
    ) -> Response:
        """
        Main entry point: proxy an incoming request to the best node(s).
        Detects LCD requests (chain-api/) and routes them to LCD nodes.
        """
        # Resolve chain
        chain_id = chain_id or self.default_chain_id
        if not chain_id or chain_id not in self.pools:
            return JSONResponse(
                {"error": "Unknown chain", "chain_id": chain_id},
                status_code=404,
            )

        # Check if this is an LCD/REST API request
        lcd_path = self._detect_lcd_request(request, chain_id)
        if lcd_path is not None:
            return await self._handle_lcd_request(request, chain_id, lcd_path)

        pool = self.pools[chain_id]

        # Rate limit check (inbound)
        tenant_id = self._get_tenant_id(request)
        allowed, reason = self.inbound.check(tenant_id)
        if not allowed:
            metrics.RATE_LIMIT_REJECTED.labels(chain=chain_id, reason="per_tenant").inc()
            retry_after = self.inbound.get_retry_after(tenant_id)
            return JSONResponse(
                {"error": "Rate limited", "reason": reason, "retry_after": retry_after},
                status_code=429,
                headers={"Retry-After": str(int(retry_after))},
            )

        # Global concurrency check
        if not await self.global_limiter.acquire():
            metrics.RATE_LIMIT_REJECTED.labels(chain=chain_id, reason="global").inc()
            return JSONResponse(
                {"error": "Service overloaded", "retry_after": 5},
                status_code=503,
            )

        try:
            # Read request body
            body = await request.body()

            # Extract method for routing decisions
            method = extract_method(body, request.url.path)

            # Get routing plan
            sticky_key = request.headers.get("x-rpc-pool-sticky")
            strategy_override = request.headers.get("x-rpc-pool-strategy")

            plan = pool.select_nodes(
                method,
                sticky_key=sticky_key,
                strategy_override=strategy_override,
            )

            if not plan.has_targets:
                metrics.REQUESTS_TOTAL.labels(
                    chain=chain_id, method=method, strategy=plan.strategy.value, status="no_targets"
                ).inc()
                return JSONResponse(
                    {"error": "No healthy nodes available", "chain_id": chain_id},
                    status_code=503,
                )

            # Execute strategy
            if plan.strategy == RoutingStrategy.FASTEST_FIRST:
                response = await self._execute_fastest_first(request, body, plan, chain_id)
            elif plan.strategy == RoutingStrategy.SEQUENTIAL:
                response = await self._execute_sequential(request, body, plan, chain_id)
            elif plan.strategy == RoutingStrategy.BROADCAST:
                response = await self._execute_broadcast(request, body, plan, chain_id)
            else:
                response = await self._execute_sequential(request, body, plan, chain_id)

            return response

        finally:
            self.global_limiter.release()

    # ----- LCD/REST API handler -----

    async def _handle_lcd_request(
        self,
        request: Request,
        chain_id: str,
        lcd_path: str,
    ) -> Response:
        """
        Route a Cosmos LCD/REST API request to healthy LCD nodes.
        Uses sequential failover strategy for reliability.
        """
        lcd_pool = self.lcd_pools.get(chain_id)
        if not lcd_pool:
            return JSONResponse(
                {"error": "LCD pool not configured", "chain_id": chain_id},
                status_code=404,
            )

        # Rate limit check
        tenant_id = self._get_tenant_id(request)
        allowed, reason = self.inbound.check(tenant_id)
        if not allowed:
            retry_after = self.inbound.get_retry_after(tenant_id)
            return JSONResponse(
                {"error": "Rate limited", "reason": reason},
                status_code=429,
                headers={"Retry-After": str(int(retry_after))},
            )

        if not await self.global_limiter.acquire():
            return JSONResponse({"error": "Service overloaded"}, status_code=503)

        try:
            body = await request.body()
            targets = lcd_pool.select_nodes_for_lcd()

            if not targets:
                return JSONResponse(
                    {"error": "No healthy LCD nodes available", "chain_id": chain_id},
                    status_code=503,
                )

            # Build query string
            query = str(request.url.query)

            # Try top 3 nodes in parallel (fastest_first for LCD reads)
            parallel_targets = targets[:3]
            last_error = "No targets"

            async def try_lcd_node(node: any) -> tuple[any, httpx.Response | None]:
                url = f"{node.url.rstrip('/')}{lcd_path}"
                if query:
                    url = f"{url}?{query}"

                start = time.monotonic()
                try:
                    resp = await self.client.request(
                        method=request.method,
                        url=url,
                        content=body if body else None,
                        headers=self._proxy_headers(request),
                        timeout=15.0,
                    )
                    elapsed_ms = (time.monotonic() - start) * 1000

                    if resp.status_code == 200:
                        node.record_success(elapsed_ms)
                        return node, resp
                    else:
                        node.record_failure()
                        return node, None
                except Exception as e:
                    logger.debug("LCD request to %s failed: %s", node.url, e)
                    node.record_failure()
                    return node, None

            tasks = [asyncio.create_task(try_lcd_node(node)) for node in parallel_targets]

            try:
                for completed in asyncio.as_completed(tasks, timeout=15.0):
                    try:
                        node, resp = await completed
                        if resp is not None:
                            for task in tasks:
                                task.cancel()
                            return self._build_response(resp)
                    except Exception:
                        continue
            except asyncio.TimeoutError:
                for task in tasks:
                    task.cancel()

            # Parallel failed — try remaining sequentially
            for node in targets[3:10]:
                url = f"{node.url.rstrip('/')}{lcd_path}"
                if query:
                    url = f"{url}?{query}"

                start = time.monotonic()
                try:
                    resp = await self.client.get(
                        url,
                        headers=self._proxy_headers(request),
                        timeout=15.0,
                    )
                    elapsed_ms = (time.monotonic() - start) * 1000

                    if resp.status_code == 200:
                        node.record_success(elapsed_ms)
                        return self._build_response(resp)
                    node.record_failure()
                    last_error = f"HTTP {resp.status_code}"
                except Exception as e:
                    node.record_failure()
                    last_error = str(e)

            return JSONResponse(
                {"error": "All LCD nodes failed", "last_error": last_error, "chain_id": chain_id},
                status_code=503,
            )
        finally:
            self.global_limiter.release()

    # ----- Strategy implementations -----

    async def _execute_fastest_first(
        self,
        request: Request,
        body: bytes,
        plan: Any,
        chain_id: str,
    ) -> Response:
        """
        Fire request to top N nodes in parallel, return first successful response.
        Cancel the rest.
        """
        method = plan.method

        async def try_node(node: Any) -> tuple[Any, httpx.Response | None]:
            """Send request to a single node."""
            if not self.outbound.can_send(node.node_id):
                metrics.RATE_LIMIT_REJECTED.labels(chain=chain_id, reason="per_node").inc()
                return node, None

            start = time.monotonic()
            try:
                upstream_url = self._build_upstream_url(node.url, request)
                resp = await self.client.request(
                    method=request.method,
                    url=upstream_url,
                    content=body if body else None,
                    headers=self._proxy_headers(request),
                    timeout=plan.timeout_s,
                )

                elapsed_ms = (time.monotonic() - start) * 1000

                if resp.status_code == 200:
                    node.record_success(elapsed_ms)
                    metrics.record_request(
                        chain=chain_id, method=method, strategy="fastest_first",
                        status="success", duration_s=elapsed_ms / 1000, node=node.node_id,
                    )
                    return node, resp
                else:
                    node.record_failure()
                    return node, None

            except Exception as e:
                elapsed_ms = (time.monotonic() - start) * 1000
                logger.debug("Fastest-first: node %s failed: %s", node.url, e)
                node.record_failure()
                return node, None

        # Create tasks for all target nodes
        tasks = [asyncio.create_task(try_node(node)) for node in plan.targets]

        try:
            # Return first successful result
            for completed in asyncio.as_completed(tasks, timeout=plan.timeout_s):
                try:
                    node, resp = await completed
                    if resp is not None:
                        # Cancel remaining tasks
                        for task in tasks:
                            task.cancel()
                        return self._build_response(resp)
                except Exception:
                    continue

        except asyncio.TimeoutError:
            for task in tasks:
                task.cancel()

        # All failed
        metrics.REQUESTS_TOTAL.labels(
            chain=chain_id, method=method, strategy="fastest_first", status="all_failed"
        ).inc()
        metrics.FAILOVERS_TOTAL.labels(chain=chain_id).inc()

        return JSONResponse(
            {"error": "All nodes failed", "chain_id": chain_id, "method": method},
            status_code=503,
        )

    async def _execute_sequential(
        self,
        request: Request,
        body: bytes,
        plan: Any,
        chain_id: str,
    ) -> Response:
        """
        Try nodes one by one until one succeeds.
        """
        method = plan.method
        last_error = "No targets"

        for i, node in enumerate(plan.targets):
            if not self.outbound.can_send(node.node_id):
                continue

            start = time.monotonic()
            try:
                upstream_url = self._build_upstream_url(node.url, request)
                resp = await self.client.request(
                    method=request.method,
                    url=upstream_url,
                    content=body if body else None,
                    headers=self._proxy_headers(request),
                    timeout=plan.timeout_s,
                )

                elapsed_ms = (time.monotonic() - start) * 1000

                if resp.status_code == 200:
                    node.record_success(elapsed_ms)
                    metrics.record_request(
                        chain=chain_id, method=method, strategy="sequential",
                        status="success", duration_s=elapsed_ms / 1000, node=node.node_id,
                    )
                    if i > 0:
                        metrics.FAILOVERS_TOTAL.labels(chain=chain_id).inc()
                    return self._build_response(resp)

                node.record_failure()
                last_error = f"HTTP {resp.status_code}"

            except Exception as e:
                logger.debug("Sequential: node %s failed: %s", node.url, e)
                node.record_failure()
                last_error = str(e)

        metrics.REQUESTS_TOTAL.labels(
            chain=chain_id, method=method, strategy="sequential", status="all_failed"
        ).inc()

        return JSONResponse(
            {"error": "All nodes failed", "last_error": last_error, "chain_id": chain_id},
            status_code=503,
        )

    async def _execute_broadcast(
        self,
        request: Request,
        body: bytes,
        plan: Any,
        chain_id: str,
    ) -> Response:
        """
        Send request to ALL healthy nodes. Return first success.
        Used for tx broadcasts to maximize mempool propagation.
        """
        method = plan.method

        async def send_to_node(node: Any) -> tuple[Any, httpx.Response | None]:
            if not self.outbound.can_send(node.node_id):
                return node, None

            start = time.monotonic()
            try:
                upstream_url = self._build_upstream_url(node.url, request)
                resp = await self.client.request(
                    method=request.method,
                    url=upstream_url,
                    content=body if body else None,
                    headers=self._proxy_headers(request),
                    timeout=plan.timeout_s,
                )

                elapsed_ms = (time.monotonic() - start) * 1000

                if resp.status_code == 200:
                    node.record_success(elapsed_ms)
                    return node, resp
                else:
                    node.record_failure()
                    return node, None
            except Exception as e:
                logger.debug("Broadcast: node %s failed: %s", node.url, e)
                node.record_failure()
                return node, None

        tasks = [asyncio.create_task(send_to_node(node)) for node in plan.targets]

        first_success = None
        success_count = 0
        total = len(tasks)

        # Wait for all to complete (broadcast should propagate to all)
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in results:
            if isinstance(result, Exception):
                continue
            node, resp = result
            if resp is not None:
                success_count += 1
                if first_success is None:
                    first_success = resp

        metrics.REQUESTS_TOTAL.labels(
            chain=chain_id, method=method, strategy="broadcast",
            status="success" if first_success else "all_failed",
        ).inc()

        if first_success:
            logger.debug("Broadcast: %d/%d nodes accepted for %s", success_count, total, method)
            return self._build_response(first_success)

        return JSONResponse(
            {"error": "Broadcast failed — no nodes accepted", "chain_id": chain_id},
            status_code=503,
        )

    # ----- Helpers -----

    @staticmethod
    def _build_upstream_url(node_url: str, request: Request) -> str:
        """
        Build the upstream URL: node base + request path (minus chain prefix).
        """
        # Get the path from the request, strip the chain_id prefix
        path = request.url.path
        # Remove /{chain_id}/ prefix if present
        parts = path.strip("/").split("/", 1)
        if len(parts) > 1:
            # Path has chain prefix — use the remainder
            upstream_path = "/" + parts[1]
        else:
            # Single segment — could be the method itself
            upstream_path = path

        # Add query params
        query = str(request.url.query)
        base = node_url.rstrip("/")

        if query:
            return f"{base}{upstream_path}?{query}"
        return f"{base}{upstream_path}"

    @staticmethod
    def _proxy_headers(request: Request) -> dict[str, str]:
        """
        Build headers for the upstream request.
        Strip hop-by-hop headers and pool-specific headers.
        """
        skip_headers = {
            "host", "connection", "transfer-encoding",
            "x-rpc-pool-sticky", "x-rpc-pool-strategy", "x-api-key",
        }
        headers = {}
        for key, value in request.headers.items():
            if key.lower() not in skip_headers:
                headers[key] = value
        return headers

    @staticmethod
    def _build_response(upstream_resp: httpx.Response) -> Response:
        """Convert an httpx response to a Starlette response."""
        # Strip hop-by-hop headers from upstream response
        skip_headers = {"transfer-encoding", "connection", "content-encoding"}
        headers = {
            k: v for k, v in upstream_resp.headers.items()
            if k.lower() not in skip_headers
        }

        return Response(
            content=upstream_resp.content,
            status_code=upstream_resp.status_code,
            headers=headers,
            media_type=upstream_resp.headers.get("content-type", "application/json"),
        )

    @staticmethod
    def _get_tenant_id(request: Request) -> str:
        """Extract tenant identifier from request (API key or IP)."""
        api_key = request.headers.get("x-api-key")
        if api_key:
            return f"key:{api_key}"

        # Fall back to IP
        forwarded = request.headers.get("x-forwarded-for")
        if forwarded:
            return f"ip:{forwarded.split(',')[0].strip()}"

        client = request.client
        if client:
            return f"ip:{client.host}"

        return "ip:unknown"
