"""
Configuration loading and validation.

Loads service config from YAML + environment variables, and per-chain
config from the chains/ directory.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# Chain-level config models
# ---------------------------------------------------------------------------


class SeedNode(BaseModel):
    url: str
    type: str = "official"


class HealthCheckConfig(BaseModel):
    endpoint: str = "/status"
    interval_seconds: int = 60
    timeout_seconds: int = 5
    sync_check_field: str = "result.sync_info.catching_up"
    block_height_field: str = "result.sync_info.latest_block_height"
    stale_threshold_blocks: int = 5


class ChainRegistryConfig(BaseModel):
    enabled: bool = True
    repo: str = "cosmos/chain-registry"
    path: str = ""  # e.g. "gonka/chain.json"


class PeerCrawlConfig(BaseModel):
    enabled: bool = True
    max_depth: int = 2
    net_info_endpoint: str = "/net_info"
    max_peers_per_node: int = 50


class ParticipantConfig(BaseModel):
    enabled: bool = False
    base_url: str = ""  # Fixed URL for the API (if empty, queries healthy pool nodes)
    endpoint: str = ""  # e.g. "/v1/epochs/current/participants"
    list_path: str = ""  # Dot-notation path to participant list in response (e.g. "active_participants.participants")
    url_field: str = "inference_url"
    weight_field: str = "weight"
    moniker_field: str = ""  # Field to use as moniker (e.g. "index")


class DNSConfig(BaseModel):
    enabled: bool = False
    domain: str = ""  # e.g. "_rpc._tcp.chain.example.com"


class DiscoveryConfig(BaseModel):
    chain_registry: ChainRegistryConfig = Field(default_factory=ChainRegistryConfig)
    peer_crawl: PeerCrawlConfig = Field(default_factory=PeerCrawlConfig)
    participant_extraction: ParticipantConfig = Field(default_factory=ParticipantConfig)
    dns: DNSConfig = Field(default_factory=DNSConfig)


class MethodRouting(BaseModel):
    strategy: str = "fastest_first"
    parallel_count: int = 3
    timeout_ms: int = 6000
    prefer_types: list[str] = Field(default_factory=list)


class RoutingConfig(BaseModel):
    default_strategy: str = "fastest_first"
    parallel_count: int = 3
    timeout_ms: int = 6000
    methods: dict[str, MethodRouting] = Field(default_factory=dict)


class BackoffConfig(BaseModel):
    base_seconds: float = 5.0
    max_seconds: float = 60.0
    multiplier: float = 2.0


class LcdConfig(BaseModel):
    """Configuration for the Cosmos LCD/REST API pool (port 1317)."""

    enabled: bool = False
    port: int = 1317  # Default Cosmos LCD port
    health_endpoint: str = "/cosmos/base/tendermint/v1beta1/syncing"
    health_timeout_seconds: int = 10
    path_prefixes: list[str] = Field(default_factory=lambda: ["chain-api"])


class ChainConfig(BaseModel):
    chain_id: str
    display_name: str = ""
    seed_nodes: list[SeedNode] = Field(default_factory=list)
    health: HealthCheckConfig = Field(default_factory=HealthCheckConfig)
    discovery: DiscoveryConfig = Field(default_factory=DiscoveryConfig)
    routing: RoutingConfig = Field(default_factory=RoutingConfig)
    backoff: BackoffConfig = Field(default_factory=BackoffConfig)
    lcd: LcdConfig = Field(default_factory=LcdConfig)


# ---------------------------------------------------------------------------
# Service-level config models
# ---------------------------------------------------------------------------


class ServerConfig(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8080
    workers: int = 4


class RedisConfig(BaseModel):
    url: str = "redis://localhost:6379/0"
    key_prefix: str = "rpc_pool"


class RateLimitConfig(BaseModel):
    enabled: bool = True
    default_rps: int = 100
    default_daily: int = 10000
    max_concurrent_global: int = 500


class MetricsConfig(BaseModel):
    enabled: bool = True
    port: int = 9090


class AdminConfig(BaseModel):
    enabled: bool = True
    api_key: str = ""


class LoggingConfig(BaseModel):
    level: str = "info"
    format: str = "json"


class ServiceConfig(BaseModel):
    server: ServerConfig = Field(default_factory=ServerConfig)
    redis: RedisConfig = Field(default_factory=RedisConfig)
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    metrics: MetricsConfig = Field(default_factory=MetricsConfig)
    admin: AdminConfig = Field(default_factory=AdminConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)


# ---------------------------------------------------------------------------
# Config loader
# ---------------------------------------------------------------------------


def _resolve_env_vars(data: Any) -> Any:
    """Recursively resolve ${ENV_VAR} references in config values."""
    if isinstance(data, str) and data.startswith("${") and data.endswith("}"):
        env_key = data[2:-1]
        return os.environ.get(env_key, "")
    if isinstance(data, dict):
        return {k: _resolve_env_vars(v) for k, v in data.items()}
    if isinstance(data, list):
        return [_resolve_env_vars(v) for v in data]
    return data


def load_service_config(config_path: str | Path) -> ServiceConfig:
    """Load the service-level config from a YAML file."""
    config_path = Path(config_path)
    if not config_path.exists():
        return ServiceConfig()

    with open(config_path) as f:
        raw = yaml.safe_load(f) or {}

    raw = _resolve_env_vars(raw)
    return ServiceConfig(**raw)


def load_chain_config(config_path: str | Path) -> ChainConfig:
    """Load a single chain config from a YAML file."""
    config_path = Path(config_path)
    with open(config_path) as f:
        raw = yaml.safe_load(f) or {}

    raw = _resolve_env_vars(raw)
    return ChainConfig(**raw)


def load_all_chain_configs(chains_dir: str | Path) -> dict[str, ChainConfig]:
    """Load all chain configs from a directory of YAML files."""
    chains_dir = Path(chains_dir)
    configs: dict[str, ChainConfig] = {}

    if not chains_dir.exists():
        return configs

    for yaml_file in sorted(chains_dir.glob("*.yaml")):
        chain_cfg = load_chain_config(yaml_file)
        configs[chain_cfg.chain_id] = chain_cfg

    for yml_file in sorted(chains_dir.glob("*.yml")):
        chain_cfg = load_chain_config(yml_file)
        if chain_cfg.chain_id not in configs:
            configs[chain_cfg.chain_id] = chain_cfg

    return configs


class AppConfig:
    """Top-level application configuration container."""

    def __init__(
        self,
        service_config_path: str | Path = "config/config.yaml",
        chains_dir: str | Path = "config/chains",
    ) -> None:
        self.service = load_service_config(service_config_path)
        self.chains = load_all_chain_configs(chains_dir)

    def get_chain(self, chain_id: str) -> ChainConfig | None:
        return self.chains.get(chain_id)

    @property
    def chain_ids(self) -> list[str]:
        return list(self.chains.keys())
