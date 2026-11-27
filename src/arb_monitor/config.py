"""Pydantic-settings configuration loader with YAML and ARB_MONITOR__ env overrides."""

from pathlib import Path

from typing import Literal

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict


class CEXVenueConfig(BaseModel):
    """Per-CEX read-only connectivity, fee, and rate-limit settings."""

    id: str
    ccxt_id: str
    coingecko_exchange_id: str | None = None
    enabled: bool = True
    taker_fee: float = 0.001
    api_key: str | None = None
    api_secret: str | None = None
    password: str | None = None
    proxy: str | None = None
    rate_limit_rps: float = 5.0
    timeout_s: float = 10.0


class ThresholdsConfig(BaseModel):
    """Quantitative filter, ladder, and security threshold configuration."""

    coarse_spread_pct: float = 0.15
    net_spread_pct: float = 0.20
    marginal_capacity_spread_pct: float = 0.05
    min_dex_liquidity_usd: float = 5000.0
    min_volume_24h_usd: float = 10000.0
    min_duration_minutes: int = 2
    ladder_sizes_usd: list[float] = Field(
        default_factory=lambda: [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]
    )
    quote_anchor_sizes_usd: list[float] = Field(
        default_factory=lambda: [100.0, 500.0, 5000.0]
    )
    max_combined_tax: float = 0.15


class StorageConfig(BaseModel):
    """Parquet buffer and mapping persistence configuration."""

    data_dir: str = "data"
    flush_interval_s: float = 300.0
    max_buffer_rows: int = 5000
    mapping_refresh_hours: float = 24.0


class FSMConfig(BaseModel):
    """Anomaly lifecycle and AI cooldown configuration."""

    cooldown_minutes: float = 30.0
    uncertain_cooldown_minutes: float = 10.0
    spread_jump_threshold: float = 0.10
    resolve_after_minutes: float = 5.0


class LLMConfig(BaseModel):
    """Stage 3 AI analyst LLM and optional web-search configuration."""

    enabled: bool = True
    provider: str = "openai_compatible"
    base_url: str = "https://api.openai.com/v1"
    model: str = "gpt-4o-mini"
    api_key: str | None = None
    timeout_s: float = 20.0
    search_provider: str = "tavily"
    search_api_key: str | None = None


class WebhookConfig(BaseModel):
    """Telegram and Feishu webhook dispatch configuration."""

    telegram_bot_token: str | None = None
    telegram_chat_id: str | None = None
    feishu_webhook_url: str | None = None
    alert_on_traps: bool = False
    alert_on_uncertain: bool = True


class SchedulerConfig(BaseModel):
    """Main loop intervals, DEX whitelist policy, and registry file path."""

    poll_interval_s: float = 60.0
    wallet_refresh_s: float = 300.0
    chain_registry_path: str = "config/chain_registry.yaml"
    dex_whitelist_mode: Literal["all", "reachable", "active"] = "active"
    dex_whitelist_refresh_minutes: float = 30.0
    dex_whitelist_hysteresis_ratio: float = 0.5


class AggregatorsConfig(BaseModel):
    """Optional API keys for DEX aggregators and cross-chain bridge APIs."""

    zerox_api_key: str | None = None
    oneinch_api_key: str | None = None
    lifi_api_key: str | None = None


class AppSettings(BaseSettings):
    """Top-level application settings loaded from YAML with ARB_MONITOR__ env overrides."""

    model_config = SettingsConfigDict(
        env_prefix="ARB_MONITOR__",
        env_nested_delimiter="__",
        extra="ignore",
    )

    cexs: list[CEXVenueConfig] = Field(default_factory=list)
    enabled_chains: list[str] = Field(default_factory=list)
    proxies: dict[str, str | None] = Field(default_factory=dict)
    thresholds: ThresholdsConfig = Field(default_factory=ThresholdsConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    fsm: FSMConfig = Field(default_factory=FSMConfig)
    llm: LLMConfig = Field(default_factory=LLMConfig)
    webhook: WebhookConfig = Field(default_factory=WebhookConfig)
    scheduler: SchedulerConfig = Field(default_factory=SchedulerConfig)
    aggregators: AggregatorsConfig = Field(default_factory=AggregatorsConfig)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Allow environment variables to override YAML-supplied init kwargs."""
        return (
            env_settings,
            dotenv_settings,
            init_settings,
            file_secret_settings,
        )

    @classmethod
    def from_yaml(cls, path: Path) -> "AppSettings":
        """Load settings from a YAML file while preserving ARB_MONITOR__ env overrides."""
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        return cls(**raw)
