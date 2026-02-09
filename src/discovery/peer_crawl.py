"""
Peer crawling discovery: call /net_info on known nodes to discover
their peers, then recursively crawl (depth-limited).

This discovers nodes not listed in any public registry.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import httpx

from src.discovery.base import DiscoveryPlugin, NodeEndpoint
from src.health import NodeHealth, NodeType

if TYPE_CHECKING:
    from src.config import PeerCrawlConfig

logger = logging.getLogger("rpc_pooler.discovery.peer_crawl")


class PeerCrawlDiscovery(DiscoveryPlugin):
    """
    Discover RPC nodes by crawling /net_info on known healthy nodes.

    For each node, fetches its connected peers, extracts their IP/port,
    and recursively discovers their peers up to max_depth hops.
    """

    def __init__(
        self,
        config: PeerCrawlConfig,
        chain_id: str,
        seed_nodes: list[NodeHealth] | None = None,
    ) -> None:
        self.config = config
        self.chain_id = chain_id
        self._seed_nodes = seed_nodes or []

    @property
    def name(self) -> str:
        return "peer_crawl"

    @property
    def enabled(self) -> bool:
        return self.config.enabled

    def set_seed_nodes(self, nodes: list[NodeHealth]) -> None:
        """Update the set of known healthy nodes to crawl from."""
        self._seed_nodes = nodes

    async def discover(self) -> list[NodeEndpoint]:
        if not self.enabled or not self._seed_nodes:
            return []

        discovered: dict[str, NodeEndpoint] = {}
        visited: set[str] = set()

        # Start crawling from healthy known nodes
        seeds_to_crawl = [
            n.url for n in self._seed_nodes
            if n.is_synced and n.is_available()
        ][:10]  # Limit starting points

        await self._crawl_recursive(
            urls=seeds_to_crawl,
            discovered=discovered,
            visited=visited,
            depth=0,
        )

        endpoints = list(discovered.values())
        logger.info(
            "Peer crawl discovery: found %d nodes for %s (crawled %d nodes)",
            len(endpoints),
            self.chain_id,
            len(visited),
        )
        return endpoints

    async def _crawl_recursive(
        self,
        urls: list[str],
        discovered: dict[str, NodeEndpoint],
        visited: set[str],
        depth: int,
    ) -> None:
        """Recursively crawl peers up to max_depth."""
        if depth > self.config.max_depth:
            return

        next_urls: list[str] = []

        for url in urls:
            normalized = url.rstrip("/").lower()
            if normalized in visited:
                continue
            visited.add(normalized)

            peers = await self._fetch_peers(url)
            for peer in peers:
                if peer.node_id not in discovered:
                    discovered[peer.node_id] = peer
                    next_urls.append(peer.url)

        # Recurse into newly discovered nodes
        if next_urls and depth < self.config.max_depth:
            await self._crawl_recursive(
                urls=next_urls[:self.config.max_peers_per_node],
                discovered=discovered,
                visited=visited,
                depth=depth + 1,
            )

    async def _fetch_peers(self, base_url: str) -> list[NodeEndpoint]:
        """Fetch /net_info from a node and extract peer endpoints."""
        endpoint = f"{base_url.rstrip('/')}{self.config.net_info_endpoint}"
        peers: list[NodeEndpoint] = []

        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(endpoint)
                resp.raise_for_status()
                data = resp.json()

            peers_data = data.get("result", data).get("peers", [])

            for peer_info in peers_data[:self.config.max_peers_per_node]:
                ep = self._extract_peer_endpoint(peer_info)
                if ep:
                    peers.append(ep)

        except httpx.HTTPError as e:
            logger.debug("Peer crawl: failed to fetch %s: %s", endpoint, e)
        except Exception as e:
            logger.debug("Peer crawl: error parsing %s: %s", endpoint, e)

        return peers

    def _extract_peer_endpoint(self, peer_info: dict[str, Any]) -> NodeEndpoint | None:
        """
        Extract an RPC endpoint from a net_info peer entry.

        Structure:
        {
            "node_info": {
                "listen_addr": "tcp://0.0.0.0:26656",
                "moniker": "...",
                "other": {
                    "rpc_address": "tcp://0.0.0.0:26657"
                }
            },
            "remote_ip": "1.2.3.4",
            "is_outbound": true
        }
        """
        try:
            node_info = peer_info.get("node_info", {})
            remote_ip = peer_info.get("remote_ip", "")
            moniker = node_info.get("moniker", "")

            if not remote_ip:
                return None

            # Skip private IPs
            if self._is_private_ip(remote_ip):
                return None

            # Best source: rpc_address from node_info.other
            other = node_info.get("other", {})
            rpc_address = other.get("rpc_address", "")
            listen_addr = node_info.get("listen_addr", "")

            rpc_port = self._extract_rpc_port(rpc_address, listen_addr)

            url = f"http://{remote_ip}:{rpc_port}"

            return NodeEndpoint(
                url=url,
                node_type=NodeType.PEER,
                chain_id=self.chain_id,
                moniker=moniker,
                source="peer_crawl",
            )

        except Exception as e:
            logger.debug("Failed to parse peer info: %s", e)
            return None

    @staticmethod
    def _extract_rpc_port(rpc_address: str, listen_addr: str) -> int:
        """
        Extract the RPC port, preferring the explicit rpc_address field.

        Priority:
        1. rpc_address from node_info.other (e.g. "tcp://0.0.0.0:26657")
        2. p2p listen_addr + 1 if it's the standard 26656
        3. Default 26657
        """
        # Try rpc_address first (most reliable)
        if rpc_address:
            try:
                port_str = rpc_address.rsplit(":", 1)[1]
                port = int(port_str)
                if 1 <= port <= 65535:
                    return port
            except (ValueError, IndexError):
                pass

        # Fallback: guess from p2p listen_addr
        if listen_addr:
            try:
                port_str = listen_addr.rsplit(":", 1)[1]
                p2p_port = int(port_str)
                if p2p_port == 26656:
                    return 26657
            except (ValueError, IndexError):
                pass

        return 26657  # Default RPC port

    @staticmethod
    def _is_private_ip(ip: str) -> bool:
        """Check if an IP address is private/reserved."""
        parts = ip.split(".")
        if len(parts) != 4:
            return True  # Not a valid IPv4, skip

        try:
            first = int(parts[0])
            second = int(parts[1])
        except ValueError:
            return True

        # Private ranges
        if first == 10:
            return True
        if first == 172 and 16 <= second <= 31:
            return True
        if first == 192 and second == 168:
            return True
        if first == 127:
            return True
        if first == 0:
            return True

        return False
