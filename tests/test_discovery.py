"""Tests for discovery plugins."""

import pytest

from src.config import ChainConfig, ParticipantConfig, PeerCrawlConfig, SeedNode
from src.discovery.base import NodeEndpoint
from src.discovery.static import StaticDiscovery
from src.health import NodeType


class TestNodeEndpoint:
    def test_node_id_normalization(self):
        ep = NodeEndpoint(url="http://Example.COM:26657/")
        assert ep.node_id == "http://example.com:26657"

    def test_deduplication(self):
        ep1 = NodeEndpoint(url="http://example.com:26657")
        ep2 = NodeEndpoint(url="http://Example.COM:26657/")
        assert ep1 == ep2
        assert hash(ep1) == hash(ep2)

    def test_set_dedup(self):
        endpoints = {
            NodeEndpoint(url="http://a.com:26657"),
            NodeEndpoint(url="http://A.COM:26657/"),
            NodeEndpoint(url="http://b.com:26657"),
        }
        assert len(endpoints) == 2


class TestStaticDiscovery:
    @pytest.mark.asyncio
    async def test_returns_seed_nodes(self):
        config = ChainConfig(
            chain_id="test-1",
            seed_nodes=[
                SeedNode(url="http://node1:26657", type="official"),
                SeedNode(url="http://node2:26657", type="official"),
            ],
        )
        plugin = StaticDiscovery(config)

        endpoints = await plugin.discover()
        assert len(endpoints) == 2
        assert endpoints[0].url == "http://node1:26657"
        assert endpoints[0].node_type == NodeType.OFFICIAL
        assert endpoints[0].source == "static"

    @pytest.mark.asyncio
    async def test_empty_seeds(self):
        config = ChainConfig(chain_id="test-1")
        plugin = StaticDiscovery(config)

        endpoints = await plugin.discover()
        assert len(endpoints) == 0

    def test_name(self):
        config = ChainConfig(chain_id="test-1")
        plugin = StaticDiscovery(config)
        assert plugin.name == "static"
        assert plugin.enabled is True
