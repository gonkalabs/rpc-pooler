"""Tests for the proxy layer."""

import pytest

from src.proxy import RpcProxy


class TestBuildUpstreamUrl:
    """Test URL construction for upstream requests."""

    def test_simple_path(self):
        from unittest.mock import MagicMock
        from starlette.datastructures import URL

        request = MagicMock()
        request.url = URL("http://localhost:8080/status")

        result = RpcProxy._build_upstream_url("http://node:26657", request)
        assert result == "http://node:26657/status"

    def test_with_chain_prefix(self):
        from unittest.mock import MagicMock
        from starlette.datastructures import URL

        request = MagicMock()
        request.url = URL("http://localhost:8080/gonka-1/status")

        result = RpcProxy._build_upstream_url("http://node:26657", request)
        assert result == "http://node:26657/status"

    def test_with_query_params(self):
        from unittest.mock import MagicMock
        from starlette.datastructures import URL

        request = MagicMock()
        request.url = URL("http://localhost:8080/block?height=123")

        result = RpcProxy._build_upstream_url("http://node:26657", request)
        assert result == "http://node:26657/block?height=123"

    def test_trailing_slash_on_node(self):
        from unittest.mock import MagicMock
        from starlette.datastructures import URL

        request = MagicMock()
        request.url = URL("http://localhost:8080/status")

        result = RpcProxy._build_upstream_url("http://node:26657/", request)
        assert result == "http://node:26657/status"


class TestGetTenantId:
    def test_from_api_key(self):
        from unittest.mock import MagicMock

        request = MagicMock()
        request.headers = {"x-api-key": "my-key"}
        request.client = MagicMock()
        request.client.host = "1.2.3.4"

        assert RpcProxy._get_tenant_id(request) == "key:my-key"

    def test_from_forwarded_ip(self):
        from unittest.mock import MagicMock

        request = MagicMock()
        request.headers = {"x-forwarded-for": "5.6.7.8, 9.10.11.12"}
        request.client = MagicMock()
        request.client.host = "1.2.3.4"

        assert RpcProxy._get_tenant_id(request) == "ip:5.6.7.8"

    def test_from_client_ip(self):
        from unittest.mock import MagicMock

        request = MagicMock()
        request.headers = {}
        request.client = MagicMock()
        request.client.host = "1.2.3.4"

        assert RpcProxy._get_tenant_id(request) == "ip:1.2.3.4"


class TestProxyHeaders:
    def test_strips_hop_by_hop(self):
        from unittest.mock import MagicMock

        request = MagicMock()
        request.headers = {
            "content-type": "application/json",
            "host": "localhost",
            "connection": "keep-alive",
            "x-rpc-pool-sticky": "session-1",
            "x-api-key": "secret",
            "x-custom": "keep-this",
        }

        headers = RpcProxy._proxy_headers(request)
        assert "content-type" in headers
        assert "x-custom" in headers
        assert "host" not in headers
        assert "connection" not in headers
        assert "x-rpc-pool-sticky" not in headers
        assert "x-api-key" not in headers
