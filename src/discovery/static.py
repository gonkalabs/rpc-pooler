"""
Static discovery: seed/official nodes from configuration.

These are always in the pool and never pruned. Their backoff resets
in emergencies.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from src.discovery.base import DiscoveryPlugin, NodeEndpoint
from src.health import NodeType

if TYPE_CHECKING:
    from src.config import ChainConfig

logger = logging.getLogger("rpc_pooler.discovery.static")


class StaticDiscovery(DiscoveryPlugin):
    """Load seed nodes from chain configuration."""

    def __init__(self, chain_config: ChainConfig) -> None:
        self.chain_config = chain_config

    @property
    def name(self) -> str:
        return "static"

    async def discover(self) -> list[NodeEndpoint]:
        endpoints: list[NodeEndpoint] = []

        for seed in self.chain_config.seed_nodes:
            node_type = NodeType.OFFICIAL if seed.type == "official" else NodeType(seed.type)
            endpoints.append(
                NodeEndpoint(
                    url=seed.url,
                    node_type=node_type,
                    chain_id=self.chain_config.chain_id,
                    source="static",
                )
            )

        logger.info(
            "Static discovery: %d seed nodes for chain %s",
            len(endpoints),
            self.chain_config.chain_id,
        )
        return endpoints
