"""
DNS-based discovery: look up SRV records for RPC nodes.

Some chains publish SRV records for their RPC endpoints.
Low priority but free and useful as an additional source.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from typing import TYPE_CHECKING

from src.discovery.base import DiscoveryPlugin, NodeEndpoint
from src.health import NodeType

if TYPE_CHECKING:
    from src.config import DNSConfig

logger = logging.getLogger("rpc_pooler.discovery.dns")


class DNSDiscovery(DiscoveryPlugin):
    """
    Discover RPC nodes via DNS SRV records.

    Queries _rpc._tcp.{domain} for SRV records pointing to RPC endpoints.
    """

    def __init__(self, config: DNSConfig, chain_id: str) -> None:
        self.config = config
        self.chain_id = chain_id

    @property
    def name(self) -> str:
        return "dns"

    @property
    def enabled(self) -> bool:
        return self.config.enabled and bool(self.config.domain)

    async def discover(self) -> list[NodeEndpoint]:
        if not self.enabled:
            return []

        endpoints: list[NodeEndpoint] = []

        try:
            # Run DNS resolution in a thread pool (socket ops are blocking)
            records = await asyncio.get_event_loop().run_in_executor(
                None, self._resolve_srv, self.config.domain
            )

            for host, port in records:
                url = f"http://{host}:{port}"
                endpoints.append(
                    NodeEndpoint(
                        url=url,
                        node_type=NodeType.PEER,
                        chain_id=self.chain_id,
                        source="dns",
                    )
                )

            if endpoints:
                logger.info(
                    "DNS discovery: found %d endpoints for %s",
                    len(endpoints),
                    self.chain_id,
                )

        except Exception as e:
            logger.debug("DNS discovery failed for %s: %s", self.chain_id, e)

        return endpoints

    @staticmethod
    def _resolve_srv(domain: str) -> list[tuple[str, int]]:
        """
        Resolve DNS SRV records.

        Uses socket.getaddrinfo as a fallback since the standard library
        doesn't have native SRV support. For production, consider using
        dnspython (aiodns) for proper SRV resolution.
        """
        results: list[tuple[str, int]] = []

        try:
            # Try standard A/AAAA resolution as fallback
            # (SRV records need dnspython for proper support)
            infos = socket.getaddrinfo(domain, None, socket.AF_INET, socket.SOCK_STREAM)
            seen: set[str] = set()
            for info in infos:
                ip = info[4][0]
                if ip not in seen:
                    seen.add(ip)
                    results.append((ip, 26657))  # Default RPC port
        except socket.gaierror:
            pass

        return results
