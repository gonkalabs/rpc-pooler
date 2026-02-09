"""
Chain Registry discovery: fetch RPC endpoints from the cosmos/chain-registry
GitHub repository (or compatible registries).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import httpx

from src.discovery.base import DiscoveryPlugin, NodeEndpoint
from src.health import NodeType

if TYPE_CHECKING:
    from src.config import ChainRegistryConfig

logger = logging.getLogger("rpc_pooler.discovery.chain_registry")

# GitHub raw content URL for cosmos/chain-registry
GITHUB_RAW_BASE = "https://raw.githubusercontent.com"


class ChainRegistryDiscovery(DiscoveryPlugin):
    """
    Discover RPC nodes from the cosmos/chain-registry repository.

    Parses chain.json to extract:
    - apis.rpc endpoints
    - peers.seeds
    - peers.persistent_peers
    """

    def __init__(self, config: ChainRegistryConfig, chain_id: str) -> None:
        self.config = config
        self.chain_id = chain_id

    @property
    def name(self) -> str:
        return "chain_registry"

    @property
    def enabled(self) -> bool:
        return self.config.enabled and bool(self.config.path)

    async def discover(self) -> list[NodeEndpoint]:
        if not self.enabled:
            return []

        endpoints: list[NodeEndpoint] = []

        try:
            url = f"{GITHUB_RAW_BASE}/{self.config.repo}/master/{self.config.path}"
            async with httpx.AsyncClient(timeout=30.0) as client:
                resp = await client.get(url)
                resp.raise_for_status()
                data = resp.json()

            # Extract RPC API endpoints
            endpoints.extend(self._extract_rpc_apis(data))

            # Extract seed peers
            endpoints.extend(self._extract_seeds(data))

            # Extract persistent peers
            endpoints.extend(self._extract_persistent_peers(data))

            logger.info(
                "Chain registry discovery: found %d endpoints for %s",
                len(endpoints),
                self.chain_id,
            )
        except httpx.HTTPError as e:
            logger.warning("Chain registry fetch failed for %s: %s", self.chain_id, e)
        except Exception as e:
            logger.warning("Chain registry parse error for %s: %s", self.chain_id, e)

        return endpoints

    def _extract_rpc_apis(self, data: dict[str, Any]) -> list[NodeEndpoint]:
        """Extract from apis.rpc section."""
        endpoints: list[NodeEndpoint] = []
        apis = data.get("apis", {})
        rpc_list = apis.get("rpc", [])

        for entry in rpc_list:
            address = entry.get("address", "").strip().rstrip("/")
            if not address:
                continue
            if not address.startswith(("http://", "https://")):
                continue

            endpoints.append(
                NodeEndpoint(
                    url=address,
                    node_type=NodeType.REGISTRY,
                    chain_id=self.chain_id,
                    moniker=entry.get("provider", ""),
                    source="chain_registry",
                )
            )

        return endpoints

    def _extract_seeds(self, data: dict[str, Any]) -> list[NodeEndpoint]:
        """Extract from peers.seeds section."""
        endpoints: list[NodeEndpoint] = []
        peers = data.get("peers", {})
        seeds = peers.get("seeds", [])

        for seed in seeds:
            endpoint = self._peer_to_endpoint(seed)
            if endpoint:
                endpoints.append(endpoint)

        return endpoints

    def _extract_persistent_peers(self, data: dict[str, Any]) -> list[NodeEndpoint]:
        """Extract from peers.persistent_peers section."""
        endpoints: list[NodeEndpoint] = []
        peers = data.get("peers", {})
        persistent = peers.get("persistent_peers", [])

        for peer in persistent:
            endpoint = self._peer_to_endpoint(peer)
            if endpoint:
                endpoints.append(endpoint)

        return endpoints

    def _peer_to_endpoint(self, peer: dict[str, Any]) -> NodeEndpoint | None:
        """
        Convert a peer entry to a NodeEndpoint.

        Peer format: {"id": "...", "address": "host:port", "provider": "..."}
        The address is a p2p address — we need to guess the RPC port.
        Typically p2p is :26656 and RPC is :26657.
        """
        address = peer.get("address", "")
        if not address:
            return None

        # Parse host:port
        if "@" in address:
            # Format: node_id@host:port
            address = address.split("@", 1)[1]

        if ":" not in address:
            return None

        host, port_str = address.rsplit(":", 1)
        try:
            p2p_port = int(port_str)
        except ValueError:
            return None

        # Guess RPC port: if p2p is 26656, RPC is likely 26657
        # This is a heuristic — health check will validate
        rpc_port = p2p_port + 1 if p2p_port == 26656 else 26657

        url = f"http://{host}:{rpc_port}"

        return NodeEndpoint(
            url=url,
            node_type=NodeType.PEER,
            chain_id=self.chain_id,
            moniker=peer.get("provider", ""),
            source="chain_registry",
        )
