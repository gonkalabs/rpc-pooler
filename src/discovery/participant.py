"""
Participant/Validator extraction discovery.

This is the key differentiator: calls chain-specific endpoints that list
active participants or validators, extracts their advertised RPC URLs.
These nodes are almost always running full RPC (validators need it).

Extracted from DynamicRPCPool.discover_participant_nodes() in gonka-explorer.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

import httpx

from src.discovery.base import DiscoveryPlugin, NodeEndpoint
from src.health import NodeHealth, NodeType

if TYPE_CHECKING:
    from src.config import ParticipantConfig

logger = logging.getLogger("rpc_pooler.discovery.participant")


class ParticipantDiscovery(DiscoveryPlugin):
    """
    Discover RPC nodes from participant/validator endpoint lists.

    Supports two modes:
    - Fixed base_url: always fetch from a known API (e.g. explorer)
    - Dynamic: fetch from any healthy node in the pool

    The response can be nested — use list_path to navigate to the
    actual participant array (e.g. "active_participants.participants").
    """

    def __init__(
        self,
        config: ParticipantConfig,
        chain_id: str,
        base_nodes: list[NodeHealth] | None = None,
    ) -> None:
        self.config = config
        self.chain_id = chain_id
        self._base_nodes = base_nodes or []

    @property
    def name(self) -> str:
        return "participant"

    @property
    def enabled(self) -> bool:
        return self.config.enabled and bool(self.config.endpoint)

    def set_base_nodes(self, nodes: list[NodeHealth]) -> None:
        """Update known healthy nodes to query the participant list from."""
        self._base_nodes = nodes

    async def discover(self) -> list[NodeEndpoint]:
        if not self.enabled:
            return []

        # Mode 1: Fixed base_url — always use this URL
        if self.config.base_url:
            endpoints = await self._fetch_participants(self.config.base_url)
            if endpoints:
                logger.info(
                    "Participant discovery: found %d participants for %s (via %s)",
                    len(endpoints),
                    self.chain_id,
                    self.config.base_url,
                )
            else:
                logger.warning(
                    "Participant discovery: no participants found from %s for %s",
                    self.config.base_url,
                    self.chain_id,
                )
            return endpoints

        # Mode 2: Dynamic — try fetching from healthy pool nodes
        healthy_nodes = [
            n for n in self._base_nodes
            if n.is_synced and n.is_available()
        ]

        if not healthy_nodes:
            logger.warning("Participant discovery: no healthy nodes to query for %s", self.chain_id)
            return []

        for node in healthy_nodes[:5]:
            endpoints = await self._fetch_participants(node.url)
            if endpoints:
                logger.info(
                    "Participant discovery: found %d participants for %s (via %s)",
                    len(endpoints),
                    self.chain_id,
                    node.url,
                )
                return endpoints

        logger.warning("Participant discovery: failed to fetch from all nodes for %s", self.chain_id)
        return []

    async def _fetch_participants(self, base_url: str) -> list[NodeEndpoint]:
        """Fetch the participant list and extract RPC URLs."""
        url = f"{base_url.rstrip('/')}{self.config.endpoint}"
        endpoints: list[NodeEndpoint] = []

        try:
            async with httpx.AsyncClient(timeout=60.0) as client:
                resp = await client.get(url)
                resp.raise_for_status()
                data = resp.json()

            # Navigate to the participant list using list_path or auto-detect
            if self.config.list_path:
                participants = self._get_nested_value(data, self.config.list_path)
                if not isinstance(participants, list):
                    logger.warning(
                        "Participant discovery: list_path '%s' did not resolve to a list",
                        self.config.list_path,
                    )
                    participants = self._extract_list_auto(data)
            else:
                participants = self._extract_list_auto(data)

            if not participants:
                logger.debug("Participant discovery: empty participant list from %s", url)
                return []

            for participant in participants:
                if not isinstance(participant, dict):
                    continue
                ep = self._parse_participant(participant)
                if ep:
                    endpoints.append(ep)

        except httpx.HTTPError as e:
            logger.warning("Participant discovery: fetch failed %s: %s", url, e)
        except Exception as e:
            logger.warning("Participant discovery: parse error %s: %s", url, e)

        return endpoints

    def _extract_list_auto(self, data: Any) -> list[dict]:
        """Auto-detect the participant list from the response data."""
        if isinstance(data, list):
            return data

        if isinstance(data, dict):
            for key in ("participants", "active_participants", "validators", "workers", "result", "data", "items"):
                if key in data:
                    val = data[key]
                    if isinstance(val, list):
                        return val
                    if isinstance(val, dict):
                        return self._extract_list_auto(val)

        return []

    def _parse_participant(self, participant: dict[str, Any]) -> NodeEndpoint | None:
        """Parse a single participant entry and extract their RPC URL."""
        try:
            # Get the URL field
            raw_url = self._get_nested_value(participant, self.config.url_field)
            if not raw_url or not isinstance(raw_url, str):
                return None

            # Parse and normalize the URL
            rpc_url = self._normalize_participant_url(raw_url)
            if not rpc_url:
                return None

            # Get optional weight
            weight = 0
            if self.config.weight_field:
                w = self._get_nested_value(participant, self.config.weight_field)
                if w is not None:
                    try:
                        weight = int(float(str(w)))
                    except (ValueError, TypeError):
                        pass

            # Get moniker — use configured field first, then fall back to common keys
            moniker = ""
            if self.config.moniker_field:
                val = self._get_nested_value(participant, self.config.moniker_field)
                if val and isinstance(val, str):
                    moniker = val
            if not moniker:
                for key in ("moniker", "name", "description", "address", "index"):
                    if key in participant:
                        val = participant[key]
                        if isinstance(val, str):
                            moniker = val
                            break

            return NodeEndpoint(
                url=rpc_url,
                node_type=NodeType.PARTICIPANT,
                chain_id=self.chain_id,
                moniker=moniker,
                weight=weight,
                source="participant",
            )

        except Exception as e:
            logger.debug("Failed to parse participant: %s", e)
            return None

    def _normalize_participant_url(self, raw_url: str) -> str | None:
        """
        Normalize a participant URL to a Tendermint RPC endpoint.

        Participants typically advertise their inference/API URL (e.g.
        http://1.2.3.4:8000) but their Tendermint RPC is on the standard
        port 26657. We extract the host and use port 26657 since the
        inference port is NOT the RPC port.
        """
        raw_url = raw_url.strip()

        if not raw_url:
            return None

        # Add scheme if missing
        if not raw_url.startswith(("http://", "https://")):
            raw_url = f"http://{raw_url}"

        try:
            parsed = urlparse(raw_url)
        except Exception:
            return None

        host = parsed.hostname
        if not host:
            return None

        # Skip localhost and private IPs
        if host in ("localhost", "127.0.0.1", "0.0.0.0"):
            return None

        # Always use port 26657 (standard Tendermint RPC) regardless of
        # what port the participant advertises — inference URLs are not RPC
        return f"http://{host}:26657"

    @staticmethod
    def _get_nested_value(data: Any, field_path: str) -> Any:
        """Get a value from a nested dict/list using dot notation."""
        parts = field_path.split(".")
        current: Any = data
        for part in parts:
            if isinstance(current, dict):
                current = current.get(part)
            elif isinstance(current, list) and part.isdigit():
                idx = int(part)
                current = current[idx] if idx < len(current) else None
            else:
                return None
        return current
