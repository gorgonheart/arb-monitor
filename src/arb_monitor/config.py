"""Pydantic-settings configuration loader with YAML and ARB_MONITOR__ env overrides."""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict


class CEXVenueConfig(BaseModel):
    """Per-CEX or Hybrid DEX read-only connectivity, fee, and rate-limit settings."""

    id: str
    ccxt_id: str
    coingecko_exchange_id: str | None = None
    venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"
    requires_auth: bool = True
    enabled: bool = True
    taker_fee: float = 0.001
    api_key: str | None = None
    api_secret: str | None = None
    password: str | None = None
    proxy: str | None = None
    rate_limit_rps: float = 5.0
    timeout_s: float = 10.0
    default_deposit_s: int | None = None
    default_withdraw_s: int | None = None
    hourly_withdraw_cap_usd: float | None = None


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
    max_transform_hops: int = 3
    max_total_legs: int = 5
    multihop_coarse_spread_pct: float = 0.12
    max_stage2_candidates_per_cycle: int = 25
    max_single_bridge_seconds: int = 600
    max_total_path_duration_s: int = 900
    min_projected_arrival_spread_pct: float = 0.07
    min_handoff_net_spread_pct: float = 0.15
    min_net_profit_usd: float = 25.0
    tier_a_min_profit_usd: float = 35.0
    tier_a_min_score: float = 75.0
    tier_b_min_score: float = 60.0
    trial_capital_usd: float = 100.0
    leg_slippage_guard_bps: int = 100
    max_ai_candidates_per_cycle: int = 5
    max_cycle_gap_s: float = 300.0
    min_sane_price_usd: float = 1e-12
    max_stage1_dex_cex_price_ratio: float = 100.0
    core_hub_symbols: list[str] = Field(
        default_factory=lambda: [
            "USDT",
            "USDC",
            "FDUSD",
            "DAI",
            "ETH",
            "WETH",
            "WSTETH",
            "BTC",
            "WBTC",
            "CBBTC",
            "BTCB",
            "SOL",
            "WSOL",
            "BNB",
            "WBNB",
            "ARB",
            "AVAX",
            "POL",
            "TRX",
            "WTRX",
        ]
    )
    enable_dynamic_hubs: bool = True
    hub_min_volume_24h_usd: float = 5_000_000.0
    hub_min_dex_liquidity_usd: float = 500_000.0
    max_dynamic_hubs: int = 10
    amm_fallback_chains: list[str] = Field(default_factory=lambda: ["tron:mainnet"])
    amm_fallback_haircut_bps: int = 50
    symbol_denylist: list[str] = Field(default_factory=list)
    canonical_id_denylist: list[str] = Field(default_factory=list)
    pool_denylist: list[str] = Field(default_factory=list)
    contract_denylist: list[str] = Field(
        default_factory=lambda: [
            # Legacy 2017 ERC-20 BNB on Ethereum (unbridgeable/depegged ~8.2% vs OKX BNB)
            "eip155:1:0xb8c77482e45f1f44de1745f52c74426c631bdd52",
            # Legacy ETH/BSC Wrapped TONCOIN (official TON bridge permanently sunset 2026-09-01)
            "eip155:1:0x582d872a1b094fc48f5de31d3b73f2d9be47def1",
            "eip155:56:0x76a797a59ba2c17726896976b7b3747bfd1d220f",
        ]
    )
    max_hub_dex_cex_deviation_pct: float = 0.03
    max_dex_dislocation_ratio: float = 1.80
    enable_pool_price_stability_guard: bool = True
    pool_stability_window_s: float = 360.0
    pool_stability_reversal_pct: float = 0.20
    pool_stability_exempt_liquidity_usd: float = 100_000.0
    persistent_dislocation_min_minutes: int = 15
    persistent_dislocation_max_abs_decay_slope: float = 0.002
    persistent_dislocation_min_spread_pct: float = 0.05
    min_bilateral_turnover_15m_usd: float = 500.0
    max_clip_to_15m_turnover_ratio: float = 2.0
    max_ref_vs_sim_gross_spread_diff_pct: float = 0.03
    dominance_latency_hurdle_bps_per_s: float = 1.0
    token_parity_cache_ttl_s: float = 300.0
    max_graph_search_seconds: float = 25.0
    max_symbol_trades_per_hour: int = 4

    @model_validator(mode="after")
    def validate_spread_hierarchy(self) -> "ThresholdsConfig":
        """Enforce 0 <= marginal_capacity_spread_pct <= min_handoff_net_spread_pct <= net_spread_pct."""
        marginal = self.marginal_capacity_spread_pct
        handoff = self.min_handoff_net_spread_pct
        net = self.net_spread_pct
        if marginal < 0.0:
            raise ValueError(
                f"marginal_capacity_spread_pct ({marginal}) must be >= 0.0"
            )
        if marginal > handoff:
            raise ValueError(
                f"marginal_capacity_spread_pct ({marginal}) must be <= "
                f"min_handoff_net_spread_pct ({handoff})"
            )
        if handoff > net:
            raise ValueError(
                f"min_handoff_net_spread_pct ({handoff}) must be <= "
                f"net_spread_pct ({net})"
            )
        return self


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
    native_search_enabled: bool = False


class WebhookConfig(BaseModel):
    """Telegram and Feishu webhook dispatch configuration."""

    telegram_bot_token: str | None = None
    telegram_chat_id: str | None = None
    feishu_webhook_url: str | None = None
    wecom_webhook_url: str | None = None
    alert_on_traps: bool = False
    alert_on_uncertain: bool = True
    env_label: str | None = None


class SchedulerConfig(BaseModel):
    """Main loop intervals, DEX whitelist policy, and registry file path."""

    poll_interval_s: float = 60.0
    wallet_refresh_s: float = 300.0
    chain_registry_path: str = "config/chain_registry.yaml"
    dex_whitelist_mode: Literal["all", "reachable", "active"] = "active"
    dex_whitelist_refresh_minutes: float = 30.0
    dex_whitelist_hysteresis_ratio: float = 0.5
    incremental_mapping_refresh_s: float = 300.0
    coingecko_max_ticker_pages: int = 10
    goplus_cache_ttl_s: float = 3600.0
    max_discovery_chains_per_cycle: int = 3
    graph_thread_offload_min_quotes: int = 500
    failed_discovery_retry_minutes: float = 10.0
    stage0_lifi_timeout_s: float = 180.0
    stage0_coingecko_timeout_s: float = 90.0
    enable_two_stage_dex_probing: bool = True
    two_stage_probe_capital_usd: float = 500.0
    two_stage_coarse_min_net_spread_pct: float = -0.02


class ConsoleConfig(BaseModel):
    """Read-only FastAPI console and downstream REST API server settings."""

    enabled: bool = False
    host: str = "127.0.0.1"
    port: int = 8787


class AggregatorsConfig(BaseModel):
    """Optional API keys and endpoints for DEX aggregators and cross-chain bridge APIs."""

    zerox_api_key: str | None = None
    # 0x v2 rejects burn/placeholder takers; set a real wallet address to enable 0x quotes.
    zerox_taker_address: str | None = None
    # 0x meters quote-only traffic: keys that never submit trades get throttled, so shadow runs
    # must switch it off and leave the EVM ladder to KyberSwap / LI.FI.
    enable_zerox: bool = False
    oneinch_api_key: str | None = None
    lifi_api_key: str | None = None
    coingecko_api_key: str | None = None
    trongrid_api_key: str | None = None
    enable_kyberswap: bool = True
    kyberswap_disabled_chains: list[str] = Field(default_factory=list)
    jupiter_base_url: str = "https://lite-api.jup.ag/swap/v1"
    # Per-provider request budgets (requests/second) shared across all chains. Upstream quotas
    # are per provider, so leaving these unset lets each chain run its own full-rate limiter.
    provider_rate_limits: dict[str, float] = Field(default_factory=dict)


class OpsHealthConfig(BaseModel):
    """Operational health monitoring and webhook alert cooldown configuration."""

    enabled: bool = True
    alert_cooldown_minutes: float = 15.0
    dex_outage_cycle_threshold: int = 3
    required_cex_venues: list[str] = Field(default_factory=lambda: ["binance"])
    network_probe_urls: list[str] = Field(
        default_factory=lambda: [
            "https://api.binance.com/api/v3/ping",
            "https://api.dexscreener.com/tokens/v1/solana/So11111111111111111111111111111111111111112",
        ]
    )
    offline_backoff_initial_s: float = 5.0
    offline_backoff_max_s: float = 30.0
    offline_min_failing_sources: int = 2


_PROXIES_STRUCTURED_NON_DEFAULT_KEYS = frozenset(
    {
        "auto_discover",
        "candidates",
        "discover_ports",
        "probe_timeout_s",
        "prefer_direct_margin_ms",
        "routes",
    }
)


def _normalize_proxy_policy(value: Any) -> str:
    """Normalize a raw proxy policy value to 'direct', 'auto', or a trimmed URL."""
    if value is None:
        return "direct"
    text = str(value).strip()
    if not text or text.lower() in {"none", "null", "direct"}:
        return "direct"
    if text.lower() == "auto":
        return "auto"
    return text


class ProxiesConfig(BaseModel):
    """Three-state per-site proxy routing and local proxy auto-discovery settings."""

    auto_discover: bool = True
    candidates: list[str] = Field(default_factory=list)
    discover_ports: list[int] = Field(
        default_factory=lambda: [7897, 7890, 7891, 10808, 10809, 1080]
    )
    probe_timeout_s: float = 5.0
    prefer_direct_margin_ms: float = 300.0
    default: str = "direct"
    routes: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _adapt_legacy_flat_dict(cls, raw: Any) -> Any:
        """Adapt legacy flat {default: ..., binance: ...} dicts into ProxiesConfig."""
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            return raw

        data = dict(raw)
        has_structured = any(k in _PROXIES_STRUCTURED_NON_DEFAULT_KEYS for k in data)
        extra_keys = set(data.keys()) - _PROXIES_STRUCTURED_NON_DEFAULT_KEYS - {"default"}

        if extra_keys or (not has_structured and "default" in data):
            adapted_routes: dict[str, str] = {}
            existing_routes = data.get("routes")
            if isinstance(existing_routes, Mapping):
                for rk, rv in existing_routes.items():
                    if rk and str(rk).strip():
                        adapted_routes[str(rk).strip().lower()] = _normalize_proxy_policy(rv)
            for key, val in data.items():
                if key in _PROXIES_STRUCTURED_NON_DEFAULT_KEYS or key == "default":
                    continue
                if key and str(key).strip():
                    adapted_routes[str(key).strip().lower()] = _normalize_proxy_policy(val)

            adapted: dict[str, Any] = {
                "auto_discover": bool(data.get("auto_discover", False)),
                "default": _normalize_proxy_policy(data.get("default")),
                "routes": adapted_routes,
            }
            for opt_key in (
                "candidates",
                "discover_ports",
                "probe_timeout_s",
                "prefer_direct_margin_ms",
            ):
                if opt_key in data and data[opt_key] is not None:
                    adapted[opt_key] = data[opt_key]
            return adapted

        if "default" in data:
            data["default"] = _normalize_proxy_policy(data.get("default"))
        if "routes" in data:
            raw_routes = data.get("routes") or {}
            if isinstance(raw_routes, Mapping):
                data["routes"] = {
                    str(k).strip().lower(): _normalize_proxy_policy(v)
                    for k, v in raw_routes.items()
                    if k and str(k).strip()
                }
        return data

    def policy_for(self, site: str) -> str:
        """Return 'direct', 'auto', or explicit proxy URL configured for a site."""
        site_key = site.strip().lower()
        if site_key in self.routes:
            return _normalize_proxy_policy(self.routes[site_key])
        return _normalize_proxy_policy(self.default)

    def resolve_static(self, site: str) -> str | None:
        """Return explicit proxy URL for site, or None when policy is 'direct' or 'auto'."""
        policy = self.policy_for(site)
        if policy in {"direct", "auto"}:
            return None
        return policy

    def get(self, key: str, default: str | None = None) -> str | None:
        """Dict-compatible lookup returning static proxy URL for key, or default if direct/auto."""
        norm_key = key.strip().lower()
        if norm_key == "default":
            val = _normalize_proxy_policy(self.default)
            return default if val in {"direct", "auto"} else val
        if norm_key in self.routes:
            val = _normalize_proxy_policy(self.routes[norm_key])
            return default if val in {"direct", "auto"} else val
        return default


class AppSettings(BaseSettings):
    """Top-level application settings loaded from YAML with ARB_MONITOR__ env overrides."""

    model_config = SettingsConfigDict(
        env_prefix="ARB_MONITOR__",
        env_nested_delimiter="__",
        extra="ignore",
    )

    cexs: list[CEXVenueConfig] = Field(default_factory=list)
    enabled_chains: list[str] = Field(default_factory=list)
    proxies: ProxiesConfig = Field(default_factory=ProxiesConfig)
    thresholds: ThresholdsConfig = Field(default_factory=ThresholdsConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    fsm: FSMConfig = Field(default_factory=FSMConfig)
    llm: LLMConfig = Field(default_factory=LLMConfig)
    webhook: WebhookConfig = Field(default_factory=WebhookConfig)
    scheduler: SchedulerConfig = Field(default_factory=SchedulerConfig)
    aggregators: AggregatorsConfig = Field(default_factory=AggregatorsConfig)
    console: ConsoleConfig = Field(default_factory=ConsoleConfig)
    ops: OpsHealthConfig = Field(default_factory=OpsHealthConfig)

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
        """Load settings from a YAML file while preserving ARB_MONITOR__ and per-CEX env overrides."""
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        settings = cls(**raw)
        return settings.model_copy(
            update={"cexs": hydrate_cex_credentials_from_env(settings.cexs)}
        )


def hydrate_cex_credentials_from_env(
    cexs: list[CEXVenueConfig],
    environ: Mapping[str, str] | None = None,
) -> list[CEXVenueConfig]:
    """Override per-CEX read-only credentials from ARB_MONITOR_CEX_{VENUE}_* env vars."""
    env = os.environ if environ is None else environ
    hydrated: list[CEXVenueConfig] = []
    for cex in cexs:
        if not cex.requires_auth:
            hydrated.append(cex.model_copy())
            continue
        prefix = f"ARB_MONITOR_CEX_{cex.id.upper()}_"
        updates: dict[str, str] = {}
        for suffix, field_name in (
            ("API_KEY", "api_key"),
            ("API_SECRET", "api_secret"),
            ("PASSWORD", "password"),
        ):
            val = env.get(f"{prefix}{suffix}")
            if val is not None and val.strip():
                updates[field_name] = val.strip()
        hydrated.append(cex.model_copy(update=updates) if updates else cex.model_copy())
    return hydrated
