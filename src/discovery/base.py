"""
Discovery plugin base class and shared types.

Every discovery source implements the DiscoveryPlugin interface,
returning a list of NodeEndpoint objects.
"""

from __future__ import annotations

import abc
from dataclasses import dataclass, field

from src.health import NodeType


@dataclass
class NodeEndpoint:
    """
    A discovered node endpoint — the output of any discovery plugin.
    Gets merged into the pool as a NodeHealth object.
    """

    url: str
    node_type: NodeType = NodeType.PEER
    chain_id: str = ""
    moniker: str = ""
    weight: int = 0
    source: str = ""  # Which discovery plugin found this
    metadata: dict = field(default_factory=dict)

    @property
    def node_id(self) -> str:
        """Normalized URL for deduplication."""
        url = self.url.rstrip("/")
        if "://" in url:
            scheme, rest = url.split("://", 1)
            return f"{scheme}://{rest.lower()}"
        return url.lower()

    def __hash__(self) -> int:
        return hash(self.node_id)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, NodeEndpoint):
            return NotImplemented
        return self.node_id == other.node_id


class DiscoveryPlugin(abc.ABC):
    """
    Abstract base for discovery plugins.

    Each plugin discovers RPC endpoints from a different source.
    Plugins must be safe to run concurrently and handle their own errors.
    """

    @property
    @abc.abstractmethod
    def name(self) -> str:
        """Human-readable name of this discovery source."""
        ...

    @abc.abstractmethod
    async def discover(self) -> list[NodeEndpoint]:
        """
        Discover RPC endpoints.

        Returns a list of NodeEndpoint objects. Must not raise — return
        empty list on error and log warnings internally.
        """
        ...

    @property
    def enabled(self) -> bool:
        """Override to conditionally disable a plugin."""
        return True
