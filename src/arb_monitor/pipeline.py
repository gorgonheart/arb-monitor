"""End-to-end Stage 0-3 arbitrage monitoring pipeline orchestrator and offline fixture replay."""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import ccxt
import httpx
import structlog
from pydantic import BaseModel, Field

from arb_monitor.ai import AIAnalyst
from arb_monitor.collectors import (
    CEXCollector,
    DexQuoteCollector,
    DexScreenerCollector,
    GasOracle,
    GoPlusSecurityCollector,
    LifiBridgeCollector,
    extract_native_prices_from_quotes,
)
from arb_monitor.collectors.token_parity import (
    TokenParityCollector,
    detect_parity_dislocation_flags,
    is_tokenized_stock_asset,
    resolve_venue_unit_basis,
)
from arb_monitor.config import AppSettings, CEXVenueConfig, WebhookConfig
from arb_monitor.engine import (
    ExecutionContext,
    GoPlusTTLCache,
    ResolvedEdgeData,
    Stage2EdgeCache,
    build_amm_reserve_fallback_ladder,
    build_execution_candidate_packet,
    compute_capacity_profile,
    detect_price_dislocation_suspect,
    discover_multihop_paths,
    filter_noisy_stage1_quotes,
    scan_coarse_candidates,
    score_and_classify_candidate,
    select_active_hub_ids,
    simulate_ladder,
    simulate_multihop_ladder,
    simulate_multihop_path,
)
from arb_monitor.engine.sanity_guard import (
    PoolPriceStabilityTracker,
    detect_quote_consistency_discrepancy,
)
from arb_monitor.engine.spread_calc import _walk_asks_for_usd
from arb_monitor.mapping import (
    AssetMappingBuilder,
    ChainRegistry,
    RawCEXCurrencyNetwork,
    RawCoinGeckoCoin,
    RawCoinGeckoExchangeTicker,
    RawLifiToken,
    enrich_hybrid_dex_networks,
    fetch_coingecko_coins_list,
    fetch_coingecko_exchange_tickers,
    fetch_lifi_tokens,
    load_mapping_parquet,
    normalize_contract_address,
    parse_ccxt_currencies,
    save_mapping_parquet,
)
from arb_monitor.models import (
    AnomalyCandidate,
    BridgeQuoteLadder,
    CandidatePath,
    ChainInfo,
    CoarseQuote,
    CycleTelemetryRecord,
    DexQuoteLadder,
    DexQuoteTier,
    ExecutionCandidatePacket,
    HandoffCycleSnapshot,
    OrderBookSnapshot,
    PathLegSpec,
    RawSpreadCandidate,
    SecurityReport,
    VenueAssetMapping,
    VerifiedSpreadRecord,
)
from arb_monitor.notifier import WebhookNotifier, format_telegram_markdown
from arb_monitor.ops import ConnectivityGuard, HealthMonitor, is_global_network_outage
from arb_monitor.state import AnomalyFSM, RouteKey
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository
from arb_monitor.storage.sink import write_handoff_snapshot

_USD_STABLES = frozenset({"USDT", "USDC", "USD", "FDUSD", "USDD"})
_DEFAULT_QUOTE_PRIORITY = ("USDT", "USDC", "USD", "FDUSD", "BTC", "ETH", "SOL", "BNB")
# Backoff before retrying a Stage 0 rebuild that lost an enabled CEX venue (CoinGecko 429).
_MAPPING_RETRY_MINUTES = 15.0
_MAPPING_RETRY_BUDGET = 2


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def merge_mappings_preserving_missing_venues(
    fresh: Sequence[VenueAssetMapping],
    previous: Sequence[VenueAssetMapping],
    enabled_cex_ids: set[str],
) -> tuple[list[VenueAssetMapping], list[str]]:
    """Preserve prior CEX rows (and matching DEX rows) for enabled CEX venues absent from fresh."""
    fresh_cex_venues = {m.venue_name for m in fresh if m.venue_type == "CEX"}
    missing_venues = sorted(
        vid
        for vid in enabled_cex_ids
        if vid not in fresh_cex_venues
        and any(m.venue_type == "CEX" and m.venue_name == vid for m in previous)
    )
    if not missing_venues:
        return list(fresh), []

    missing_set = set(missing_venues)
    merged: list[VenueAssetMapping] = list(fresh)
    seen_keys: set[tuple[str, str, str, str, str, str]] = {
        (
            m.canonical_id,
            m.venue_type,
            m.venue_name,
            m.venue_symbol,
            m.chain_id,
            normalize_contract_address(m.chain_id, m.contract_address),
        )
        for m in fresh
    }
    fresh_dex_contracts: set[tuple[str, str]] = {
        (m.chain_id, normalize_contract_address(m.chain_id, m.contract_address))
        for m in fresh
        if m.venue_type == "DEX" and m.contract_address.strip()
    }
    preserved_contracts: set[tuple[str, str]] = set()

    for m in previous:
        if m.venue_type != "CEX" or m.venue_name not in missing_set:
            continue
        norm_addr = normalize_contract_address(m.chain_id, m.contract_address)
        row_key = (
            m.canonical_id,
            m.venue_type,
            m.venue_name,
            m.venue_symbol,
            m.chain_id,
            norm_addr,
        )
        if row_key not in seen_keys:
            seen_keys.add(row_key)
            merged.append(m)
        if m.contract_address.strip():
            preserved_contracts.add((m.chain_id, norm_addr))

    for m in previous:
        if m.venue_type != "DEX" or not m.contract_address.strip():
            continue
        norm_addr = normalize_contract_address(m.chain_id, m.contract_address)
        c_key = (m.chain_id, norm_addr)
        if c_key not in preserved_contracts or c_key in fresh_dex_contracts:
            continue
        row_key = (
            m.canonical_id,
            m.venue_type,
            m.venue_name,
            m.venue_symbol,
            m.chain_id,
            norm_addr,
        )
        if row_key not in seen_keys:
            seen_keys.add(row_key)
            merged.append(m)
            fresh_dex_contracts.add(c_key)

    return merged, missing_venues


def write_mapping_freshness(
    path: Path,
    stale_venues: Sequence[str],
    ts: datetime,
) -> None:
    """Atomically persist preserved-stale CEX venue names to mapping_freshness.json."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f"{target.name}.tmp")
    payload = {
        "stale_venues": sorted({v.strip().lower() for v in stale_venues if v and v.strip()}),
        "ts": _ensure_utc(ts).isoformat(),
    }
    tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    os.replace(tmp_path, target)


def read_mapping_freshness(path: Path) -> tuple[list[str], datetime | None]:
    """Read stale CEX venues and full-rebuild timestamp from mapping_freshness.json."""
    target = Path(path)
    if not target.exists():
        return [], None
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return [], None
        stale_raw = raw.get("stale_venues")
        stale = (
            sorted({str(v).strip().lower() for v in stale_raw if v and str(v).strip()})
            if isinstance(stale_raw, list)
            else []
        )
        ts_raw = raw.get("ts")
        parsed_ts = _ensure_utc(datetime.fromisoformat(ts_raw)) if isinstance(ts_raw, str) and ts_raw.strip() else None
        return stale, parsed_ts
    except Exception:
        return [], None


def _derive_quote_usd_rate(
    pair_symbol: str,
    collector_rates: dict[str, float] | None = None,
    coarse_quotes: Sequence[CoarseQuote] = (),
) -> float:
    if "/" not in pair_symbol:
        return 1.0
    quote_ccy = pair_symbol.split("/", 1)[1].strip().upper()
    if quote_ccy in _USD_STABLES:
        return 1.0
    if collector_rates is not None:
        rate = collector_rates.get(quote_ccy)
        if rate is not None and rate > 0.0:
            return rate
    for q in coarse_quotes:
        if q.symbol.upper() == quote_ccy and q.price_usd > 0.0:
            return q.price_usd
    return 0.0


def _expand_cex_mapping_symbols(
    mappings: Sequence[VenueAssetMapping],
    venue_pairs: dict[str, dict[str, str | list[str]]] | None = None,
) -> list[VenueAssetMapping]:
    """Ensure CEX mappings carry CCXT-compatible BASE/QUOTE venue_symbol values."""
    expanded: list[VenueAssetMapping] = []
    for mapping in mappings:
        if mapping.venue_type != "CEX":
            expanded.append(mapping)
            continue
        if "/" in mapping.venue_symbol:
            if ":" not in mapping.venue_symbol:
                expanded.append(mapping)
            continue

        raw_pairs: str | list[str] | None = None
        if venue_pairs is not None:
            venue_map = venue_pairs.get(mapping.venue_name, {})
            raw_pairs = venue_map.get(mapping.venue_symbol.upper())

        if isinstance(raw_pairs, str):
            pair_list = [raw_pairs] if ":" not in raw_pairs else []
        elif isinstance(raw_pairs, list):
            pair_list = [p for p in raw_pairs if isinstance(p, str) and ":" not in p]
        else:
            pair_list = []

        if not pair_list:
            pair_list = [f"{mapping.venue_symbol}/USDT"]

        seen_pairs: set[str] = set()
        for pair_symbol in pair_list:
            if pair_symbol in seen_pairs:
                continue
            seen_pairs.add(pair_symbol)
            expanded.append(mapping.model_copy(update={"venue_symbol": pair_symbol}))
    return expanded


def _merge_security_reports(
    buy_sec: SecurityReport | None,
    sell_sec: SecurityReport | None,
) -> SecurityReport | None:
    """Merge buy-chain and sell-chain SecurityReport objects for cross-chain DEX routes."""
    if buy_sec is None:
        return sell_sec
    if sell_sec is None:
        return buy_sec
    return SecurityReport(
        chain_id=sell_sec.chain_id,
        contract_address=sell_sec.contract_address,
        buy_tax=buy_sec.buy_tax,
        sell_tax=sell_sec.sell_tax,
        transfer_tax=max(buy_sec.transfer_tax, sell_sec.transfer_tax),
        transfer_fee=max(buy_sec.transfer_fee, sell_sec.transfer_fee),
        is_honeypot=buy_sec.is_honeypot or sell_sec.is_honeypot,
        transfer_pausable=buy_sec.transfer_pausable or sell_sec.transfer_pausable,
        is_mintable=buy_sec.is_mintable or sell_sec.is_mintable,
        can_take_back_ownership=buy_sec.can_take_back_ownership or sell_sec.can_take_back_ownership,
        is_blacklisted=buy_sec.is_blacklisted or sell_sec.is_blacklisted,
        max_combined_tax_threshold=min(
            buy_sec.max_combined_tax_threshold,
            sell_sec.max_combined_tax_threshold,
        ),
    )


def _derive_buy_token_anchors(
    *,
    is_cex_buy: bool,
    buy_book: OrderBookSnapshot | None,
    buy_dex_ladder: DexQuoteLadder | None,
    buy_fee_rate: float,
    quote_anchor_sizes_usd: Sequence[float],
    ladder_sizes_usd: Sequence[float],
    ref_price: float,
) -> list[float]:
    """Derive Wave 2 token anchor amounts with top-tier headroom from Wave 1 buy results."""
    anchor_usd = sorted({float(u) for u in quote_anchor_sizes_usd if u > 0.0})
    if not anchor_usd:
        anchor_usd = [100.0, 500.0, 5000.0]
    max_ladder = max((float(u) for u in ladder_sizes_usd if u > 0.0), default=max(anchor_usd))

    if not is_cex_buy and buy_dex_ladder is not None and buy_dex_ladder.tiers:
        outs = sorted({t.amount_out for t in buy_dex_ladder.tiers if t.amount_out > 0.0})
        if outs:
            outs.append(outs[-1] * 1.10)
            return outs

    if is_cex_buy and buy_book is not None and buy_book.asks:
        tokens: list[float] = []
        for usd in anchor_usd:
            bought = _walk_asks_for_usd(buy_book.asks, usd)
            if bought is not None and bought > 0.0:
                tokens.append(bought * (1.0 - buy_fee_rate))
            elif ref_price > 0.0:
                tokens.append(usd / ref_price)

        max_bought = _walk_asks_for_usd(buy_book.asks, max_ladder)
        if max_bought is not None and max_bought > 0.0:
            tokens.append(max_bought * (1.0 - buy_fee_rate) * 1.15)
        elif tokens:
            tokens.append(max(tokens) * 1.15)
        elif ref_price > 0.0:
            tokens.append((max_ladder * 1.15) / ref_price)

        deduped = sorted({t for t in tokens if t > 0.0})
        if deduped:
            return deduped

    if ref_price <= 0.0:
        return []
    fallback = [usd / ref_price for usd in anchor_usd]
    fallback.append((max_ladder * 1.15) / ref_price)
    return sorted({t for t in fallback if t > 0.0})


class CycleSummary(BaseModel):
    """Per-cycle Stage 1-3 execution telemetry and rendered alert cards."""

    ts: datetime
    coarse_quotes_count: int
    raw_candidates_count: int
    verified_records_count: int
    ai_calls_count: int
    alerts_dispatched: int
    rendered_cards: list[str] = Field(default_factory=list)
    top_candidates_count: int = 0
    quarantined_count: int = 0
    handoff_snapshot_path: str | None = None
    top_packets: list[ExecutionCandidatePacket] = Field(default_factory=list)
    offline_paused: bool = False


class MonitorPipeline:
    """Coordinates Stage 0 mapping, Stage 1 scanning, Stage 2 simulation, and Stage 3 AI/alerts."""

    def __init__(
        self,
        *,
        settings: AppSettings,
        chain_registry: ChainRegistry,
        cex_collectors: Sequence[CEXCollector],
        dex_screener: DexScreenerCollector,
        dex_quote: DexQuoteCollector,
        bridge_collector: LifiBridgeCollector,
        goplus_collector: GoPlusSecurityCollector,
        sink: BufferedParquetSink,
        repo: DuckDBRepository,
        fsm: AnomalyFSM,
        ai_analyst: AIAnalyst,
        webhook_notifier: WebhookNotifier,
        gas_oracle: GasOracle | None = None,
        mapping_fetcher: Callable[[], Awaitable[list[VenueAssetMapping]]] | None = None,
        clock: Callable[[], datetime] | None = None,
        before_cycle_hook: Callable[[int, datetime], None] | None = None,
        connectivity_guard: ConnectivityGuard | None = None,
        enable_connectivity_guard_in_tests: bool = False,
        resolved_proxies: Mapping[str, str | None] | None = None,
    ) -> None:
        self.settings = settings
        self.chain_registry = chain_registry
        self.cex_collectors = list(cex_collectors)
        self._cex_by_id: dict[str, CEXCollector] = {c.cfg.id: c for c in self.cex_collectors}
        self._cex_cfg_by_id: dict[str, CEXVenueConfig] = {c.id: c for c in settings.cexs}
        self.dex_screener = dex_screener
        self.dex_quote = dex_quote
        self.bridge_collector = bridge_collector
        self.goplus_collector = goplus_collector
        self.gas_oracle = gas_oracle or GasOracle(
            chain_registry=chain_registry,
            enable_live_rpc=False,
        )
        self.sink = sink
        self.repo = repo
        self.fsm = fsm
        self.ai_analyst = ai_analyst
        self.webhook_notifier = webhook_notifier
        self._mapping_fetcher = mapping_fetcher
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._before_cycle_hook = before_cycle_hook

        self.mapping_path = Path(self.sink.base_dir) / "mapping" / "asset_mapping.parquet"
        self.mappings: list[VenueAssetMapping] = []
        self._map_index_key: tuple[int, int] | None = None
        self._cex_map_index: dict[tuple[str, str], list[VenueAssetMapping]] = {}
        self._dex_map_index: dict[tuple[str, str], VenueAssetMapping] = {}
        self._any_chain_map_index: dict[tuple[str, str], VenueAssetMapping] = {}
        self._last_mapping_refresh: datetime | None = None
        self._mapping_retry_after: datetime | None = None
        self._mapping_retry_budget = _MAPPING_RETRY_BUDGET
        self._last_incremental_refresh: datetime | None = None
        self._known_cex_spot_bases: dict[str, set[str]] = {}
        self._dex_active_whitelist: set[tuple[str, str]] | None = None
        self._dex_whitelist_refreshed_at: datetime | None = None
        self._dex_whitelist_refreshed_at_by_chain: dict[str, datetime] = {}
        self._dex_discovery_retry_after_by_chain: dict[str, datetime] = {}
        self._pending_discovery_chains: set[str] = set()
        self._last_failed_dex_chains: set[str] = set()
        self._dex_whitelist_mappings_sig: tuple[int, str | None, str | None] | None = None
        self._cycle_count = 0
        self._last_cycle_was_discovery = False
        self._current_cycle_error_count = 0
        self._last_dex_tasks_count = 0
        self._last_dex_quotes_count = 0
        self._goplus_ttl_cache = GoPlusTTLCache(ttl_s=settings.scheduler.goplus_cache_ttl_s)
        self._pool_stability_tracker = PoolPriceStabilityTracker()
        self._resolved_proxies: dict[str, str | None] = {
            str(k).strip().lower(): v for k, v in (resolved_proxies or {}).items() if k and str(k).strip()
        }
        self.token_parity = TokenParityCollector(
            ttl_s=getattr(settings.thresholds, "token_parity_cache_ttl_s", 300.0),
            enable_live_rpc=getattr(self.gas_oracle, "enable_live_rpc", True),
            proxy=self._resolved_proxies.get("default"),
        )
        self.health_monitor = HealthMonitor(settings.ops)
        self.connectivity_guard = connectivity_guard or ConnectivityGuard(
            settings.ops,
            proxy=settings.proxies.resolve_static("default"),
            site_proxies=self._resolved_proxies,
        )
        self._enable_connectivity_guard_in_tests = enable_connectivity_guard_in_tests
        self._last_transport_failed_sources: list[str] = []
        self._logger = structlog.get_logger().bind(component="monitor_pipeline")

    def reset_all_breakers(self) -> None:
        """Reset circuit breakers across all CEX, DEX, bridge, and GoPlus collectors."""
        collectors: list[Any] = [
            *self.cex_collectors,
            self.dex_screener,
            self.dex_quote,
            self.bridge_collector,
            self.goplus_collector,
        ]
        for col in collectors:
            if col is None:
                continue
            reset_fn = getattr(col, "reset_breakers", None)
            if callable(reset_fn):
                reset_fn()
            else:
                cb = getattr(col, "circuit_breaker", None)
                if cb is not None and hasattr(cb, "reset"):
                    cb.reset()

    @classmethod
    def from_settings(
        cls,
        settings: AppSettings,
        *,
        repo_root: Path | None = None,
        resolved_proxies: Mapping[str, str | None] | None = None,
    ) -> "MonitorPipeline":
        """Build a live read-only MonitorPipeline from AppSettings."""
        root = repo_root or Path.cwd()
        registry_path = Path(settings.scheduler.chain_registry_path)
        if not registry_path.is_absolute():
            registry_path = root / registry_path
        chain_registry = ChainRegistry.from_yaml(registry_path)

        resolved_map: dict[str, str | None] = {
            str(k).strip().lower(): v
            for k, v in (resolved_proxies or {}).items()
            if k and str(k).strip()
        }
        proxies = settings.proxies

        def _site_proxy(site: str) -> str | None:
            key = site.strip().lower()
            if key in resolved_map:
                return resolved_map[key]
            return proxies.resolve_static(key)

        def _provider_proxy(provider: str) -> str | None:
            key = provider.strip().lower()
            if key in resolved_map:
                return resolved_map[key]
            if key in proxies.routes:
                return proxies.resolve_static(key)
            if "dex_quote" in resolved_map:
                return resolved_map["dex_quote"]
            if "dex_quote" in proxies.routes:
                return proxies.resolve_static("dex_quote")
            return proxies.resolve_static(key)

        cex_collectors = [
            CEXCollector(
                cfg=cex_cfg.model_copy(
                    update={
                        "proxy": (
                            cex_cfg.proxy
                            if cex_cfg.proxy is not None
                            else _site_proxy(cex_cfg.id)
                        )
                    }
                ),
                wallet_refresh_s=settings.scheduler.wallet_refresh_s,
                chain_registry=chain_registry,
            )
            for cex_cfg in settings.cexs
            if cex_cfg.enabled
        ]

        dex_screener = DexScreenerCollector(
            proxy=_site_proxy("dexscreener"),
        )
        provider_proxies = {
            provider: _provider_proxy(provider)
            for provider in ("jupiter", "kyberswap", "lifi", "trongrid", "zerox", "oneinch")
        }
        dex_quote = DexQuoteCollector(
            jupiter_base_url=settings.aggregators.jupiter_base_url,
            zerox_api_key=settings.aggregators.zerox_api_key,
            zerox_taker_address=settings.aggregators.zerox_taker_address,
            enable_zerox=settings.aggregators.enable_zerox,
            oneinch_api_key=settings.aggregators.oneinch_api_key,
            lifi_api_key=settings.aggregators.lifi_api_key,
            trongrid_api_key=settings.aggregators.trongrid_api_key,
            enable_kyberswap=settings.aggregators.enable_kyberswap,
            kyberswap_disabled_chains=settings.aggregators.kyberswap_disabled_chains,
            provider_rate_limits=settings.aggregators.provider_rate_limits,
            proxy=_provider_proxy("dex_quote")
            or provider_proxies.get("jupiter")
            or provider_proxies.get("lifi"),
            provider_proxies=provider_proxies,
        )
        bridge_collector = LifiBridgeCollector(
            api_key=settings.aggregators.lifi_api_key,
            provider_rate_limits=settings.aggregators.provider_rate_limits,
            proxy=_site_proxy("lifi"),
        )
        goplus_collector = GoPlusSecurityCollector(
            proxy=_site_proxy("goplus"),
            max_combined_tax_threshold=settings.thresholds.max_combined_tax,
        )

        data_dir = Path(settings.storage.data_dir)
        if not data_dir.is_absolute() and repo_root is not None:
            data_dir = repo_root / data_dir
        sink = BufferedParquetSink(
            base_dir=data_dir,
            max_rows=settings.storage.max_buffer_rows,
            flush_interval_s=settings.storage.flush_interval_s,
        )
        repo = DuckDBRepository(base_dir=data_dir, sink=sink)
        fsm = AnomalyFSM(
            cooldown_minutes=settings.fsm.cooldown_minutes,
            uncertain_cooldown_minutes=settings.fsm.uncertain_cooldown_minutes,
            spread_jump_threshold=settings.fsm.spread_jump_threshold,
            resolve_after_minutes=settings.fsm.resolve_after_minutes,
        )
        ai_analyst = AIAnalyst(
            config=settings.llm,
            proxy=_site_proxy("llm"),
        )
        webhook_notifier = WebhookNotifier(
            config=settings.webhook,
            proxy=_site_proxy("webhook"),
        )

        gas_oracle = GasOracle(
            chain_registry=chain_registry,
            ttl_s=60.0,
            proxy=_site_proxy("default"),
            enable_live_rpc=True,
        )

        return cls(
            settings=settings,
            chain_registry=chain_registry,
            cex_collectors=cex_collectors,
            dex_screener=dex_screener,
            dex_quote=dex_quote,
            bridge_collector=bridge_collector,
            goplus_collector=goplus_collector,
            gas_oracle=gas_oracle,
            sink=sink,
            repo=repo,
            fsm=fsm,
            ai_analyst=ai_analyst,
            webhook_notifier=webhook_notifier,
            resolved_proxies=resolved_map,
        )

    async def _fetch_live_mappings(self) -> list[VenueAssetMapping]:
        proxies = self.settings.proxies
        cg_proxy = (
            self._resolved_proxies["coingecko"]
            if "coingecko" in self._resolved_proxies
            else proxies.resolve_static("coingecko")
        )
        lifi_proxy = (
            self._resolved_proxies["lifi"]
            if "lifi" in self._resolved_proxies
            else proxies.resolve_static("lifi")
        )

        cex_networks: list[RawCEXCurrencyNetwork] = []
        cg_coins: list[RawCoinGeckoCoin] = []
        lifi_tokens: list[RawLifiToken] = []
        cg_exchange_tickers: list[RawCoinGeckoExchangeTicker] = []
        venue_pairs: dict[str, dict[str, list[str]]] = {}

        cg_timeout = self.settings.scheduler.stage0_coingecko_timeout_s
        lifi_timeout = self.settings.scheduler.stage0_lifi_timeout_s
        async with (
            httpx.AsyncClient(
                proxy=cg_proxy,
                trust_env=False,
                timeout=httpx.Timeout(connect=15.0, read=cg_timeout, write=30.0, pool=30.0),
            ) as cg_client,
            httpx.AsyncClient(
                proxy=lifi_proxy,
                trust_env=False,
                timeout=httpx.Timeout(connect=15.0, read=lifi_timeout, write=30.0, pool=30.0),
            ) as lifi_client,
        ):
            async def _fetch_cg_task() -> None:
                nonlocal cg_coins
                cg_api_key = self.settings.aggregators.coingecko_api_key
                try:
                    cg_coins = await asyncio.wait_for(
                        fetch_coingecko_coins_list(cg_client, api_key=cg_api_key),
                        timeout=cg_timeout,
                    )
                except Exception as exc:
                    self._logger.warning("stage0_coingecko_coins_failed", error=str(exc))

                for idx, collector in enumerate(self.cex_collectors):
                    if (
                        not collector.cfg.coingecko_exchange_id
                        or collector.cfg.venue_class == "HYBRID_DEX"
                    ):
                        continue
                    venue_id = collector.cfg.id
                    if idx > 0:
                        await asyncio.sleep(0.5)
                    try:
                        tickers = await asyncio.wait_for(
                            fetch_coingecko_exchange_tickers(
                                cg_client,
                                venue_name=venue_id,
                                cg_exchange_id=collector.cfg.coingecko_exchange_id,
                                max_pages=self.settings.scheduler.coingecko_max_ticker_pages,
                                api_key=cg_api_key,
                            ),
                            timeout=60.0,
                        )
                        cg_exchange_tickers.extend(tickers)
                        vmap = venue_pairs.setdefault(venue_id, {})
                        for t in tickers:
                            base_u = t.base.strip().upper()
                            target_u = t.target.strip().upper()
                            if base_u and target_u in _DEFAULT_QUOTE_PRIORITY:
                                candidate_sym = f"{base_u}/{target_u}"
                                pair_list = vmap.setdefault(base_u, [])
                                if candidate_sym not in pair_list:
                                    pair_list.append(candidate_sym)
                    except Exception as exc:
                        self._logger.warning(
                            "stage0_cg_tickers_failed", venue=venue_id, error=str(exc)
                        )

            async def _fetch_lifi_task() -> None:
                nonlocal lifi_tokens
                try:
                    lifi_tokens = await asyncio.wait_for(
                        fetch_lifi_tokens(
                            lifi_client,
                            self.chain_registry,
                            self.settings.enabled_chains,
                            per_chain=True,
                            per_chain_timeout_s=lifi_timeout,
                        ),
                        timeout=lifi_timeout,
                    )
                except Exception as exc:
                    self._logger.warning("stage0_lifi_tokens_failed", error=str(exc))

            hybrid_raw_payloads: list[tuple[str, str, dict[str, Any] | None, dict[str, Any] | None]] = []

            async def _fetch_cex_task(collector: CEXCollector) -> None:
                venue_id = collector.cfg.id
                cur_res, mkts_res = await asyncio.gather(
                    collector.fetch_currencies_guarded(),
                    collector.load_markets_guarded(),
                    return_exceptions=True,
                )
                if isinstance(cur_res, BaseException):
                    self._logger.warning(
                        "stage0_fetch_currencies_failed", venue=venue_id, error=str(cur_res)
                    )
                elif isinstance(cur_res, dict):
                    cex_networks.extend(
                        parse_ccxt_currencies(venue_id, cur_res, self.chain_registry)
                    )

                if isinstance(mkts_res, BaseException):
                    self._logger.warning(
                        "stage0_load_markets_failed", venue=venue_id, error=str(mkts_res)
                    )
                elif isinstance(mkts_res, dict):
                    vmap = venue_pairs.setdefault(venue_id, {})
                    for sym, market in mkts_res.items():
                        if not isinstance(market, dict):
                            continue
                        if (
                            market.get("active") is False
                            or market.get("spot") is False
                            or ":" in sym
                            or market.get("swap")
                            or market.get("future")
                        ):
                            continue
                        base = str(market.get("base") or "").strip().upper()
                        quote = str(market.get("quote") or "").strip().upper()
                        if not base or quote not in _DEFAULT_QUOTE_PRIORITY:
                            continue
                        pair_list = vmap.setdefault(base, [])
                        if sym not in pair_list:
                            pair_list.append(sym)
                    for base, pair_list in vmap.items():
                        pair_list.sort(
                            key=lambda p: _DEFAULT_QUOTE_PRIORITY.index(p.split("/", 1)[1].upper())
                            if "/" in p and p.split("/", 1)[1].upper() in _DEFAULT_QUOTE_PRIORITY
                            else len(_DEFAULT_QUOTE_PRIORITY)
                        )

                if collector.cfg.venue_class == "HYBRID_DEX":
                    hybrid_raw_payloads.append(
                        (
                            venue_id,
                            collector.cfg.ccxt_id,
                            cur_res if isinstance(cur_res, dict) else None,
                            mkts_res if isinstance(mkts_res, dict) else None,
                        )
                    )

            await asyncio.gather(
                _fetch_cg_task(),
                _fetch_lifi_task(),
                *(_fetch_cex_task(c) for c in self.cex_collectors),
            )

            for venue_id, ccxt_id, cur_payload, mkts_payload in hybrid_raw_payloads:
                cex_networks.extend(
                    enrich_hybrid_dex_networks(
                        venue_id,
                        ccxt_id,
                        cur_payload,
                        mkts_payload,
                        self.chain_registry,
                        cg_coins=cg_coins,
                        lifi_tokens=lifi_tokens,
                    )
                )

        builder = AssetMappingBuilder(
            chain_registry=self.chain_registry,
            enabled_chains=self.settings.enabled_chains,
        )
        built = builder.build_mappings(
            cex_networks=cex_networks,
            cg_coins=cg_coins,
            lifi_tokens=lifi_tokens,
            cg_exchange_tickers=cg_exchange_tickers,
        )
        return _expand_cex_mapping_symbols(built, venue_pairs)

    async def refresh_mappings_if_due(
        self,
        now_ts: datetime | None = None,
        *,
        force: bool = False,
    ) -> list[VenueAssetMapping]:
        """Load or rebuild Stage 0 asset mappings when cache TTL expires."""
        ts = _ensure_utc(now_ts or self._clock())
        ttl = timedelta(hours=self.settings.storage.mapping_refresh_hours)

        if not force and self.mappings and self._last_mapping_refresh is not None:
            retry_due = (
                self._mapping_retry_after is not None and ts >= self._mapping_retry_after
            )
            if not retry_due and (ts - self._last_mapping_refresh) < ttl:
                return self.mappings

        enabled_cex_ids = {
            c.id for c in self.settings.cexs if c.enabled and c.venue_class == "CEX"
        }

        if not force and not self.mappings and self.mapping_path.exists():
            freshness_path = self.mapping_path.parent / "mapping_freshness.json"
            _, freshness_ts = read_mapping_freshness(freshness_path)
            cache_ts = (
                freshness_ts
                if freshness_ts is not None
                else datetime.fromtimestamp(self.mapping_path.stat().st_mtime, tz=timezone.utc)
            )
            if (ts - cache_ts) < ttl:
                cached = load_mapping_parquet(self.mapping_path)
                cached_cex_ids = {m.venue_name for m in cached if m.venue_type == "CEX"}
                if enabled_cex_ids.issubset(cached_cex_ids):
                    self.mappings = cached
                    self._last_mapping_refresh = cache_ts
                    return self.mappings

        previous = (
            list(self.mappings)
            if self.mappings
            else (load_mapping_parquet(self.mapping_path) if self.mapping_path.exists() else [])
        )
        rebuild_succeeded = False
        try:
            mappings = (
                await self._mapping_fetcher()
                if self._mapping_fetcher is not None
                else await self._fetch_live_mappings()
            )
            if mappings:
                merged, preserved_stale = merge_mappings_preserving_missing_venues(
                    mappings, previous, enabled_cex_ids
                )
                save_mapping_parquet(merged, self.mapping_path)
                write_mapping_freshness(
                    self.mapping_path.parent / "mapping_freshness.json",
                    preserved_stale,
                    ts,
                )
                self.mappings = merged
                self._last_mapping_refresh = ts
                self._audit_venue_coverage(
                    ts,
                    fresh_mappings=mappings,
                    preserved_stale_venues=preserved_stale,
                )
                rebuild_succeeded = True
        except Exception as exc:
            self._logger.warning("stage0_mapping_refresh_failed", error=str(exc))

        if not rebuild_succeeded:
            if not self.mappings:
                self.mappings = (
                    list(previous)
                    if previous
                    else (
                        load_mapping_parquet(self.mapping_path)
                        if self.mapping_path.exists()
                        else []
                    )
                )
            self._last_mapping_refresh = ts
            preserved_stale = sorted(
                {
                    m.venue_name
                    for m in self.mappings
                    if m.venue_type == "CEX" and m.venue_name in enabled_cex_ids
                }
            )
            if self.mappings:
                write_mapping_freshness(
                    self.mapping_path.parent / "mapping_freshness.json",
                    preserved_stale,
                    ts,
                )
            self._audit_venue_coverage(
                ts,
                fresh_mappings=[],
                preserved_stale_venues=preserved_stale,
            )

        return self.mappings

    def _audit_venue_coverage(
        self,
        ts: datetime,
        *,
        fresh_mappings: Sequence[VenueAssetMapping] | None = None,
        preserved_stale_venues: Sequence[str] = (),
    ) -> None:
        """Audit Stage 0 CEX coverage, schedule bounded retries, and surface stale fallbacks."""
        if preserved_stale_venues:
            self._logger.warning(
                "stage0_venue_preserved_stale",
                preserved_venues=list(preserved_stale_venues),
            )

        fresh_source = fresh_mappings if fresh_mappings is not None else self.mappings
        fresh_present = {m.venue_name for m in fresh_source if m.venue_type == "CEX"}
        missing_in_fresh = [
            c.id for c in self.settings.cexs if c.enabled and c.id not in fresh_present
        ]

        merged_present = {m.venue_name for m in self.mappings if m.venue_type == "CEX"}
        missing_after_merge = [
            c.id for c in self.settings.cexs if c.enabled and c.id not in merged_present
        ]

        ops_cfg = getattr(self.settings, "ops", None)
        required_cex = {
            v.strip().lower()
            for v in (ops_cfg.required_cex_venues if ops_cfg is not None else ("binance",))
            if v and v.strip()
        }
        stale_required = [
            v for v in preserved_stale_venues if v.strip().lower() in required_cex
        ]

        if missing_after_merge or stale_required or (fresh_mappings is not None and not fresh_mappings):
            self._current_cycle_error_count += 1

        if not missing_in_fresh:
            self._mapping_retry_after = None
            self._mapping_retry_budget = _MAPPING_RETRY_BUDGET
            return

        if self._mapping_retry_budget <= 0:
            self._mapping_retry_after = None
            self._logger.error(
                "stage0_venue_coverage_lost",
                missing_venues=missing_in_fresh,
                missing_after_merge=missing_after_merge,
                retry="exhausted_until_ttl",
            )
            return

        self._mapping_retry_budget -= 1
        self._mapping_retry_after = ts + timedelta(minutes=_MAPPING_RETRY_MINUTES)
        self._logger.error(
            "stage0_venue_coverage_lost",
            missing_venues=missing_in_fresh,
            missing_after_merge=missing_after_merge,
            retry_in_min=_MAPPING_RETRY_MINUTES,
        )

    async def refresh_incremental_if_due(self, now_ts: datetime) -> bool:
        """Overlay per-chain CEX wallet states and detect new spot listings every 5 minutes."""
        ts = _ensure_utc(now_ts)
        if not self.mappings:
            return False

        refresh_s = max(0.0, self.settings.scheduler.incremental_mapping_refresh_s)
        if (
            self._last_incremental_refresh is not None
            and (ts - self._last_incremental_refresh).total_seconds() < refresh_s
        ):
            return False

        updated_any = False
        new_listing_bases: dict[str, set[str]] = {}

        async def _poll_cex(collector: CEXCollector) -> tuple[str, dict[str, Any] | None]:
            await collector._maybe_refresh_wallet_status()
            mkts = await collector.load_markets_guarded()
            return collector.cfg.id, mkts

        results = await asyncio.gather(
            *(_poll_cex(c) for c in self.cex_collectors),
            return_exceptions=True,
        )

        for collector, res in zip(self.cex_collectors, results):
            if isinstance(res, BaseException):
                self._current_cycle_error_count += 1
                self._logger.warning(
                    "incremental_sync_collector_failed",
                    venue=collector.cfg.id,
                    error=str(res),
                )
                continue
            venue_id, mkts = res
            states = collector.get_wallet_network_states()
            if states:
                for idx, m in enumerate(self.mappings):
                    if m.venue_type != "CEX" or m.venue_name != venue_id:
                        continue
                    venue_base = m.venue_symbol.split("/", 1)[0].strip().upper()
                    base_u = m.base_symbol.strip().upper()
                    st = states.get((venue_base, m.chain_id)) or states.get((base_u, m.chain_id))
                    if st is None:
                        continue
                    mult = float(m.unit_multiplier)
                    updates: dict[str, Any] = {"wallet_status_verified": st.verified}
                    if st.deposit_enabled is not None:
                        updates["deposit_enabled"] = st.deposit_enabled
                    if st.withdraw_enabled is not None:
                        updates["withdraw_enabled"] = st.withdraw_enabled
                    if st.withdraw_fee_tokens is not None:
                        updates["withdraw_fee_tokens"] = st.withdraw_fee_tokens * mult
                    if st.min_withdraw_tokens is not None:
                        updates["min_withdraw_tokens"] = st.min_withdraw_tokens * mult
                    self.mappings[idx] = m.model_copy(update=updates)
                    updated_any = True
                    self._map_index_key = None

            if isinstance(mkts, dict):
                known_bases = {
                    m.base_symbol.strip().upper()
                    for m in self.mappings
                    if m.venue_type == "CEX" and m.venue_name == venue_id
                } | {
                    m.venue_symbol.split("/", 1)[0].strip().upper()
                    for m in self.mappings
                    if m.venue_type == "CEX" and m.venue_name == venue_id
                }
                current_spot_bases: set[str] = set()
                for sym, market in mkts.items():
                    if not isinstance(market, dict):
                        continue
                    if (
                        market.get("active") is False
                        or market.get("spot") is False
                        or ":" in sym
                        or market.get("swap")
                        or market.get("future")
                    ):
                        continue
                    base = str(market.get("base") or "").strip().upper()
                    quote = str(market.get("quote") or "").strip().upper()
                    if base and quote in _DEFAULT_QUOTE_PRIORITY:
                        current_spot_bases.add(base)

                if venue_id not in self._known_cex_spot_bases:
                    # Seed initial live spot snapshot so pre-existing unmapped bases never thrash whitelist.
                    self._known_cex_spot_bases[venue_id] = known_bases | current_spot_bases
                else:
                    seen_bases = known_bases | self._known_cex_spot_bases[venue_id]
                    unseen_bases = current_spot_bases - seen_bases
                    if unseen_bases:
                        new_listing_bases.setdefault(venue_id, set()).update(unseen_bases)
                        self._known_cex_spot_bases[venue_id].update(unseen_bases)

        if new_listing_bases:
            self._logger.info(
                "incremental_new_listings_detected",
                venues={k: sorted(v) for k, v in new_listing_bases.items()},
            )
            self._dex_active_whitelist = None
            updated_any = True

        if updated_any and self.mappings:
            save_mapping_parquet(self.mappings, self.mapping_path)

        self._last_incremental_refresh = ts
        return updated_any

    def _ensure_mapping_indexes(self) -> None:
        key = (id(self.mappings), len(self.mappings))
        if self._map_index_key == key:
            return
        cex_idx: dict[tuple[str, str], list[VenueAssetMapping]] = {}
        dex_idx: dict[tuple[str, str], VenueAssetMapping] = {}
        any_idx: dict[tuple[str, str], VenueAssetMapping] = {}
        for m in self.mappings:
            if m.venue_type == "CEX":
                cex_idx.setdefault((m.canonical_id, m.venue_name), []).append(m)
            elif m.venue_type == "DEX":
                dex_idx.setdefault((m.canonical_id, m.chain_id), m)
            any_idx.setdefault((m.canonical_id, m.chain_id), m)
        self._cex_map_index = cex_idx
        self._dex_map_index = dex_idx
        self._any_chain_map_index = any_idx
        self._map_index_key = key

    def _find_cex_mapping(
        self,
        canonical_id: str,
        venue_name: str,
        preferred_chain_id: str | None,
    ) -> VenueAssetMapping | None:
        self._ensure_mapping_indexes()
        matches = self._cex_map_index.get((canonical_id, venue_name))
        if not matches:
            return None
        if preferred_chain_id:
            for m in matches:
                if m.chain_id == preferred_chain_id:
                    return m
        return matches[0]

    def _find_dex_mapping(
        self,
        canonical_id: str,
        chain_id: str | None,
    ) -> VenueAssetMapping | None:
        if not chain_id:
            return None
        self._ensure_mapping_indexes()
        return self._dex_map_index.get((canonical_id, chain_id)) or self._any_chain_map_index.get(
            (canonical_id, chain_id)
        )

    def _mappings_signature(self) -> tuple[int, str | None, str | None]:
        if not self.mappings:
            return (0, None, None)
        return (
            len(self.mappings),
            self.mappings[0].canonical_id,
            self.mappings[-1].contract_address,
        )

    def _filter_reachable_dex_mappings(
        self,
        dex_mappings: Sequence[VenueAssetMapping],
    ) -> list[VenueAssetMapping]:
        """Keep only DEX tokens that can form a CEX<->DEX or cross-chain DEX<->DEX route."""
        enabled_chains = {
            self.chain_registry.normalize_chain(c) or c for c in self.settings.enabled_chains
        }
        cex_keys: set[tuple[str, str, str]] = set()
        for m in self.mappings:
            if m.venue_type != "CEX" or m.venue_name not in self._cex_by_id:
                continue
            if not m.contract_address.strip() or not (m.deposit_enabled or m.withdraw_enabled):
                continue
            if enabled_chains and m.chain_id not in enabled_chains:
                continue
            cex_keys.add(
                (
                    m.canonical_id,
                    m.chain_id,
                    normalize_contract_address(m.chain_id, m.contract_address),
                )
            )

        dex_chains_by_canonical: dict[str, set[str]] = {}
        for m in dex_mappings:
            if not m.contract_address.strip():
                continue
            if enabled_chains and m.chain_id not in enabled_chains:
                continue
            dex_chains_by_canonical.setdefault(m.canonical_id, set()).add(m.chain_id)

        reachable: list[VenueAssetMapping] = []
        for m in dex_mappings:
            if not m.contract_address.strip():
                continue
            if enabled_chains and m.chain_id not in enabled_chains:
                continue
            norm_addr = normalize_contract_address(m.chain_id, m.contract_address)
            if (m.canonical_id, m.chain_id, norm_addr) in cex_keys or len(
                dex_chains_by_canonical.get(m.canonical_id, ())
            ) >= 2:
                reachable.append(m)
        return reachable

    def _select_stage1_dex_mappings(self, now_ts: datetime) -> tuple[list[VenueAssetMapping], bool]:
        """Select Stage 1 DEX mappings according to configured two-tier whitelist policy."""
        all_dex = [m for m in self.mappings if m.venue_type == "DEX"]
        if not all_dex:
            return [], False

        mode = self.settings.scheduler.dex_whitelist_mode
        if mode == "all":
            return all_dex, False

        reachable = self._filter_reachable_dex_mappings(all_dex)
        if mode == "reachable":
            return reachable, False

        sig = self._mappings_signature()
        if sig != self._dex_whitelist_mappings_sig:
            self._dex_active_whitelist = None
            self._dex_whitelist_refreshed_at = None
            self._dex_whitelist_refreshed_at_by_chain = {}
            self._dex_discovery_retry_after_by_chain = {}
            self._dex_whitelist_mappings_sig = sig

        present_chains = {m.chain_id for m in reachable}
        ordered_chains: list[str] = []
        for raw_c in self.settings.enabled_chains:
            norm_c = self.chain_registry.normalize_chain(raw_c) or raw_c
            if norm_c in present_chains and norm_c not in ordered_chains:
                ordered_chains.append(norm_c)
        for cid in sorted(present_chains):
            if cid not in ordered_chains:
                ordered_chains.append(cid)

        refresh_minutes = self.settings.scheduler.dex_whitelist_refresh_minutes
        if self._dex_active_whitelist is None or self._dex_whitelist_refreshed_at is None:
            self._pending_discovery_chains = set(ordered_chains)
            return reachable, True

        if refresh_minutes <= 0.0:
            self._pending_discovery_chains = set(ordered_chains)
            return reachable, True

        epoch = datetime.min.replace(tzinfo=timezone.utc)
        due_candidates: list[tuple[datetime, int, str]] = []
        for idx, cid in enumerate(ordered_chains):
            retry_after = self._dex_discovery_retry_after_by_chain.get(cid)
            if retry_after is not None and now_ts < retry_after:
                continue
            last_ref = self._dex_whitelist_refreshed_at_by_chain.get(cid)
            if last_ref is None or (now_ts - last_ref) >= timedelta(minutes=refresh_minutes):
                due_candidates.append((last_ref or epoch, idx, cid))

        active_set = self._dex_active_whitelist or set()
        if due_candidates:
            due_candidates.sort(key=lambda item: (item[0], item[1]))
            max_chains = max(1, self.settings.scheduler.max_discovery_chains_per_cycle)
            discovery_chains = {cid for _, _, cid in due_candidates[:max_chains]}
            self._pending_discovery_chains = discovery_chains
            selected = [
                m
                for m in reachable
                if (
                    m.chain_id in discovery_chains
                    or (m.chain_id, normalize_contract_address(m.chain_id, m.contract_address))
                    in active_set
                )
            ]
            return selected, True

        self._pending_discovery_chains = set()
        selected = [
            m
            for m in reachable
            if (m.chain_id, normalize_contract_address(m.chain_id, m.contract_address))
            in active_set
        ]
        return selected, False

    def _update_dex_active_whitelist(
        self,
        quotes: Sequence[CoarseQuote],
        reachable_dex: Sequence[VenueAssetMapping],
        now_ts: datetime,
    ) -> None:
        """Update active liquid DEX whitelist from a full reachable discovery pass."""
        dex_quotes = [q for q in quotes if q.venue_type == "DEX"]
        if not dex_quotes and reachable_dex:
            # Do not lock out discovery if DexScreener failed completely on this cycle.
            return

        hysteresis = max(0.0, min(1.0, self.settings.scheduler.dex_whitelist_hysteresis_ratio))
        min_liq = self.settings.thresholds.min_dex_liquidity_usd * hysteresis
        min_vol = self.settings.thresholds.min_volume_24h_usd * hysteresis

        cex_overlap: set[tuple[str, str]] = {
            (m.canonical_id, m.chain_id)
            for m in self.mappings
            if m.venue_type == "CEX"
            and m.venue_name in self._cex_by_id
            and (m.deposit_enabled or m.withdraw_enabled)
        }

        liquid_chains_by_canonical: dict[str, set[str]] = {}
        for q in dex_quotes:
            if not q.chain_id:
                continue
            if (q.liquidity_usd or 0.0) < min_liq or q.volume_24h_usd < min_vol:
                continue
            liquid_chains_by_canonical.setdefault(q.canonical_id, set()).add(q.chain_id)

        discovery_chains = set(self._pending_discovery_chains)
        if not discovery_chains:
            discovery_chains = {m.chain_id for m in reachable_dex}
        failed_discovery = discovery_chains & self._last_failed_dex_chains
        retry_minutes = max(0.0, self.settings.scheduler.failed_discovery_retry_minutes)
        if retry_minutes > 0.0:
            retry_until = now_ts + timedelta(minutes=retry_minutes)
            for cid in failed_discovery:
                self._dex_discovery_retry_after_by_chain[cid] = retry_until
        effective_discovery = discovery_chains - self._last_failed_dex_chains
        for cid in effective_discovery:
            self._dex_discovery_retry_after_by_chain.pop(cid, None)
        if not effective_discovery:
            self._pending_discovery_chains = set()
            return

        cex_overlap_cids: set[str] = {cid for cid, _ in cex_overlap}
        prev_active = self._dex_active_whitelist or set()
        active: set[tuple[str, str]] = {
            item for item in prev_active if item[0] not in effective_discovery
        }
        for m in reachable_dex:
            if m.chain_id not in effective_discovery:
                continue
            liq_chains = liquid_chains_by_canonical.get(m.canonical_id)
            if not liq_chains or m.chain_id not in liq_chains:
                continue
            if (
                (m.canonical_id, m.chain_id) in cex_overlap
                or m.canonical_id in cex_overlap_cids
                or len(liq_chains) >= 2
            ):
                active.add((m.chain_id, normalize_contract_address(m.chain_id, m.contract_address)))

        self._dex_active_whitelist = active
        self._dex_whitelist_refreshed_at = now_ts
        for cid in effective_discovery:
            self._dex_whitelist_refreshed_at_by_chain[cid] = now_ts
        self._pending_discovery_chains = set()
        self._logger.info(
            "stage1_dex_whitelist_updated",
            total_dex=sum(1 for m in self.mappings if m.venue_type == "DEX"),
            reachable_dex=len(reachable_dex),
            active_dex=len(active),
            refreshed_chains=sorted(effective_discovery),
        )

    async def _collect_stage1_quotes(self, now_ts: datetime) -> list[CoarseQuote]:
        self._last_transport_failed_sources = []
        self._last_failed_dex_chains = set()
        for cex_col in self.cex_collectors:
            reset_transport = getattr(cex_col, "reset_transport_error_flag", None)
            if callable(reset_transport):
                reset_transport()
            elif hasattr(cex_col, "last_error_was_transport"):
                cex_col.last_error_was_transport = False
        if self.dex_screener is not None:
            reset_transport = getattr(self.dex_screener, "reset_transport_error_flag", None)
            if callable(reset_transport):
                reset_transport()
            elif hasattr(self.dex_screener, "last_error_was_transport"):
                self.dex_screener.last_error_was_transport = False
            if hasattr(self.dex_screener, "last_failed_chains"):
                self.dex_screener.last_failed_chains.clear()

        tasks: list[tuple[str, Awaitable[list[CoarseQuote]]]] = []
        for collector in self.cex_collectors:
            tasks.append(
                (
                    f"cex:{collector.cfg.id}",
                    collector.fetch_coarse_quotes(self.mappings, now_ts=now_ts),
                )
            )

        selected_dex, is_discovery = self._select_stage1_dex_mappings(now_ts)
        self._last_cycle_was_discovery = is_discovery
        for raw_chain in self.settings.enabled_chains:
            chain_id = self.chain_registry.normalize_chain(raw_chain) or raw_chain
            chain_info = self.chain_registry.get_chain(chain_id)
            if chain_info is None:
                continue
            chain_mappings = [m for m in selected_dex if m.chain_id == chain_id]
            if not chain_mappings:
                continue
            tasks.append(
                (
                    f"dexscreener:{chain_id}",
                    self.dex_screener.fetch_pool_quotes(chain_info, chain_mappings, now_ts=now_ts),
                )
            )

        if not tasks:
            return []

        results = await asyncio.gather(*(coro for _, coro in tasks), return_exceptions=True)
        quotes: list[CoarseQuote] = []
        transport_failed: set[str] = set()
        failed_dex_chains: set[str] = set()
        for (label, _), res in zip(tasks, results):
            if isinstance(res, BaseException):
                self._current_cycle_error_count += 1
                if label.startswith("dexscreener:"):
                    failed_dex_chains.add(label.split(":", 1)[1])
                if isinstance(
                    res,
                    (asyncio.TimeoutError, httpx.TransportError, ccxt.NetworkError, OSError),
                ):
                    source_name = "dexscreener" if label.startswith("dexscreener:") else label.split(":", 1)[-1]
                    transport_failed.add(source_name)
                self._logger.warning(
                    "stage1_collector_exception",
                    source=label,
                    error_type=type(res).__name__,
                    error=str(res),
                )
                continue
            quotes.extend(res)

        for cex_col in self.cex_collectors:
            if getattr(cex_col, "had_transport_error_since_reset", False) or getattr(
                cex_col, "last_error_was_transport", False
            ):
                transport_failed.add(cex_col.cfg.id)
        if getattr(self.dex_screener, "had_transport_error_since_reset", False) or getattr(
            self.dex_screener, "last_error_was_transport", False
        ):
            transport_failed.add("dexscreener")
        failed_dex_chains.update(getattr(self.dex_screener, "last_failed_chains", set()))
        get_parts = getattr(self.dex_screener, "get_open_partitions", None)
        if callable(get_parts):
            for part in get_parts():
                if part.startswith("dexscreener:"):
                    failed_dex_chains.add(part.split(":", 1)[1])
        self._last_failed_dex_chains = failed_dex_chains
        self._last_transport_failed_sources = sorted(transport_failed)

        dex_task_count = sum(1 for label, _ in tasks if label.startswith("dexscreener:"))
        dex_quotes_count = sum(1 for q in quotes if q.venue_type == "DEX")
        self._last_dex_tasks_count = dex_task_count
        self._last_dex_quotes_count = dex_quotes_count
        if dex_task_count and not dex_quotes_count:
            # DexScreener swallows its own transport errors and returns an empty batch, so a full
            # DEX outage would otherwise leave collector_error_count at 0 while every cycle emits
            # zero paths — exactly what happened on 2026-11-28 02:14-06:01 (240 cycles, 0 paths).
            self._current_cycle_error_count += 1
            self._logger.error(
                "stage1_dex_coverage_lost",
                dex_tasks=dex_task_count,
                dex_quotes=0,
                discovery_cycle=is_discovery,
            )

        if is_discovery:
            self._update_dex_active_whitelist(quotes, selected_dex, now_ts)
        return quotes

    async def _safe_fetch_cex_raw_depth(
        self,
        venue_name: str,
        pair_symbol: str,
        quote_usd_rate: float,
        unit_multiplier: Decimal,
        now_ts: datetime,
    ) -> tuple[OrderBookSnapshot | None, OrderBookSnapshot | None, float]:
        collector = self._cex_by_id.get(venue_name)
        if collector is None:
            return None, None, 0.0
        try:
            return await collector.fetch_raw_orderbook_and_vol15m(
                symbol=pair_symbol,
                quote_usd_rate=quote_usd_rate,
                unit_multiplier=unit_multiplier,
                now_ts=now_ts,
            )
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning(
                "stage2_cex_depth_failed",
                venue=venue_name,
                symbol=pair_symbol,
                error=str(exc),
            )
            return None, None, 0.0

    async def _safe_fetch_dex_pair_with_reason(
        self,
        chain_info: ChainInfo,
        *,
        from_token: str,
        from_decimals: int,
        to_token: str,
        to_decimals: int,
        anchor_inputs: Sequence[float],
        side: str,
    ) -> tuple[DexQuoteLadder | None, str | None]:
        try:
            if "_safe_fetch_dex_pair" in self.__dict__:
                ladder = await self._safe_fetch_dex_pair(
                    chain_info,
                    from_token=from_token,
                    from_decimals=from_decimals,
                    to_token=to_token,
                    to_decimals=to_decimals,
                    anchor_inputs=anchor_inputs,
                    side=side,
                )
                return ladder, (None if ladder is not None else "no_route")
            with_reason = getattr(self.dex_quote, "fetch_pair_ladder_with_reason", None)
            dex_cls = type(self.dex_quote)
            overrode_legacy = (
                issubclass(dex_cls, DexQuoteCollector)
                and dex_cls.fetch_pair_ladder is not DexQuoteCollector.fetch_pair_ladder
                and dex_cls.fetch_pair_ladder_with_reason
                is DexQuoteCollector.fetch_pair_ladder_with_reason
            )
            if callable(with_reason) and not overrode_legacy:
                return await with_reason(
                    chain_info,
                    from_token=from_token,
                    from_decimals=from_decimals,
                    to_token=to_token,
                    to_decimals=to_decimals,
                    anchor_inputs=anchor_inputs,
                    side=side,  # type: ignore[arg-type]
                )
            ladder = await self.dex_quote.fetch_pair_ladder(
                chain_info,
                from_token=from_token,
                from_decimals=from_decimals,
                to_token=to_token,
                to_decimals=to_decimals,
                anchor_inputs=anchor_inputs,
                side=side,  # type: ignore[arg-type]
            )
            return ladder, (None if ladder is not None else "no_route")
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning(
                "stage2_dex_pair_failed",
                chain=chain_info.chain_id,
                from_token=from_token,
                to_token=to_token,
                error=str(exc),
            )
            return None, "transport"

    async def _safe_fetch_dex_pair(
        self,
        chain_info: ChainInfo,
        *,
        from_token: str,
        from_decimals: int,
        to_token: str,
        to_decimals: int,
        anchor_inputs: Sequence[float],
        side: str,
    ) -> DexQuoteLadder | None:
        ladder, _ = await self._safe_fetch_dex_pair_with_reason(
            chain_info,
            from_token=from_token,
            from_decimals=from_decimals,
            to_token=to_token,
            to_decimals=to_decimals,
            anchor_inputs=anchor_inputs,
            side=side,
        )
        return ladder

    async def _safe_fetch_cex_depth(
        self,
        venue_name: str,
        pair_symbol: str,
        quote_usd_rate: float,
        unit_multiplier: Decimal,
        now_ts: datetime,
    ) -> tuple[OrderBookSnapshot | None, float]:
        collector = self._cex_by_id.get(venue_name)
        if collector is None:
            return None, 0.0
        try:
            return await collector.fetch_orderbook_and_vol15m(
                symbol=pair_symbol,
                quote_usd_rate=quote_usd_rate,
                unit_multiplier=unit_multiplier,
                now_ts=now_ts,
            )
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning(
                "stage2_cex_depth_failed",
                venue=venue_name,
                symbol=pair_symbol,
                error=str(exc),
            )
            return None, 0.0

    async def _safe_fetch_dex_buy(
        self,
        chain_info: ChainInfo,
        token_address: str,
        token_decimals: int,
        anchor_sizes_usd: Sequence[float] | None = None,
    ) -> DexQuoteLadder | None:
        try:
            return await self.dex_quote.fetch_buy_ladder(
                chain_info=chain_info,
                token_address=token_address,
                token_decimals=token_decimals,
                anchor_sizes_usd=anchor_sizes_usd or self.settings.thresholds.quote_anchor_sizes_usd,
            )
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning("stage2_dex_buy_failed", chain=chain_info.chain_id, error=str(exc))
            return None

    async def _safe_fetch_dex_sell(
        self,
        chain_info: ChainInfo,
        token_address: str,
        token_decimals: int,
        anchor_token_amounts: Sequence[float],
    ) -> DexQuoteLadder | None:
        try:
            return await self.dex_quote.fetch_sell_ladder(
                chain_info=chain_info,
                token_address=token_address,
                token_decimals=token_decimals,
                anchor_token_amounts=anchor_token_amounts,
            )
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning("stage2_dex_sell_failed", chain=chain_info.chain_id, error=str(exc))
            return None

    async def _safe_fetch_bridge_with_reason(
        self,
        from_chain: ChainInfo,
        to_chain: ChainInfo,
        from_token: str,
        to_token: str,
        from_decimals: int,
        to_decimals: int,
        anchor_token_amounts: Sequence[float],
    ) -> tuple[BridgeQuoteLadder | None, str | None]:
        try:
            if "_safe_fetch_bridge" in self.__dict__:
                ladder = await self._safe_fetch_bridge(
                    from_chain=from_chain,
                    to_chain=to_chain,
                    from_token=from_token,
                    to_token=to_token,
                    from_decimals=from_decimals,
                    to_decimals=to_decimals,
                    anchor_token_amounts=anchor_token_amounts,
                )
                return ladder, (None if ladder is not None else "no_route")
            with_reason = getattr(self.bridge_collector, "fetch_bridge_ladder_with_reason", None)
            br_cls = type(self.bridge_collector)
            overrode_legacy = (
                issubclass(br_cls, LifiBridgeCollector)
                and br_cls.fetch_bridge_ladder is not LifiBridgeCollector.fetch_bridge_ladder
                and br_cls.fetch_bridge_ladder_with_reason
                is LifiBridgeCollector.fetch_bridge_ladder_with_reason
            )
            if callable(with_reason) and not overrode_legacy:
                return await with_reason(
                    from_chain=from_chain,
                    to_chain=to_chain,
                    from_token=from_token,
                    to_token=to_token,
                    from_decimals=from_decimals,
                    to_decimals=to_decimals,
                    anchor_token_amounts=anchor_token_amounts,
                )
            ladder = await self.bridge_collector.fetch_bridge_ladder(
                from_chain=from_chain,
                to_chain=to_chain,
                from_token=from_token,
                to_token=to_token,
                from_decimals=from_decimals,
                to_decimals=to_decimals,
                anchor_token_amounts=anchor_token_amounts,
            )
            return ladder, (None if ladder is not None else "no_route")
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning(
                "stage2_bridge_failed",
                from_chain=from_chain.chain_id,
                to_chain=to_chain.chain_id,
                error=str(exc),
            )
            return None, "transport"

    async def _safe_fetch_bridge(
        self,
        from_chain: ChainInfo,
        to_chain: ChainInfo,
        from_token: str,
        to_token: str,
        from_decimals: int,
        to_decimals: int,
        anchor_token_amounts: Sequence[float],
    ) -> BridgeQuoteLadder | None:
        ladder, _ = await self._safe_fetch_bridge_with_reason(
            from_chain=from_chain,
            to_chain=to_chain,
            from_token=from_token,
            to_token=to_token,
            from_decimals=from_decimals,
            to_decimals=to_decimals,
            anchor_token_amounts=anchor_token_amounts,
        )
        return ladder

    async def _safe_fetch_goplus(
        self,
        chain_info: ChainInfo,
        contract_address: str,
    ) -> SecurityReport | None:
        try:
            return await self.goplus_collector.fetch_security_report(
                chain_id=chain_info.chain_id,
                goplus_chain_id=chain_info.goplus_chain_id,
                contract_address=contract_address,
            )
        except Exception as exc:
            self._current_cycle_error_count += 1
            self._logger.warning(
                "stage2_goplus_failed",
                chain=chain_info.chain_id,
                contract=contract_address,
                error=str(exc),
            )
            return None

    @staticmethod
    def _build_verified_record(
        *,
        ts: datetime,
        candidate: RawSpreadCandidate,
        net_spread_500_pct: float | None,
        optimal_size_usd: float,
        max_single_profit_usd: float,
        consecutive_duration_min: int,
        decay_slope_10m: float,
        sell_venue_vol_15m_usd: float,
        goplus_risk_flags: Sequence[str],
        ai_verdict: str,
        ai_report_json: str,
    ) -> VerifiedSpreadRecord:
        return VerifiedSpreadRecord(
            ts=ts,
            canonical_id=candidate.canonical_id,
            buy_venue=candidate.buy_quote.venue_key,
            sell_venue=candidate.sell_quote.venue_key,
            route_type=candidate.route_type,
            raw_spread_pct=candidate.raw_spread_pct,
            net_spread_500_pct=net_spread_500_pct,
            optimal_size_usd=optimal_size_usd,
            max_single_profit_usd=max_single_profit_usd,
            consecutive_duration_min=consecutive_duration_min,
            decay_slope_10m=decay_slope_10m,
            sell_venue_vol_15m_usd=sell_venue_vol_15m_usd,
            goplus_risk_flags=json.dumps(list(goplus_risk_flags)),
            ai_verdict=ai_verdict,  # type: ignore[arg-type]
            ai_report_json=ai_report_json,
        )

    async def _evaluate_candidate(
        self,
        candidate: RawSpreadCandidate,
        coarse_quotes: Sequence[CoarseQuote],
        now_ts: datetime,
        seen_stage2_keys: set[RouteKey],
    ) -> tuple[bool, bool, str | None]:
        """Evaluate one Stage 1 candidate through Stage 2 and Stage 3.

        Returns (ai_called, alert_dispatched, rendered_card_or_none).
        """
        thresholds = self.settings.thresholds
        buy_q = candidate.buy_quote
        sell_q = candidate.sell_quote
        is_cex_buy = buy_q.venue_type == "CEX"
        is_cex_sell = sell_q.venue_type == "CEX"
        is_cross_chain = (
            candidate.route_type == "DEX_DEX_CROSSCHAIN"
            and candidate.transfer_chain_id is not None
            and candidate.dest_chain_id is not None
            and candidate.transfer_chain_id != candidate.dest_chain_id
        )

        buy_cex_map = (
            self._find_cex_mapping(
                candidate.canonical_id, buy_q.venue_name, candidate.transfer_chain_id
            )
            if is_cex_buy
            else None
        )
        sell_cex_map = (
            self._find_cex_mapping(
                candidate.canonical_id, sell_q.venue_name, candidate.dest_chain_id
            )
            if is_cex_sell
            else None
        )
        buy_dex_map = (
            self._find_dex_mapping(candidate.canonical_id, buy_q.chain_id)
            if not is_cex_buy
            else None
        )
        sell_dex_map = (
            self._find_dex_mapping(candidate.canonical_id, sell_q.chain_id)
            if not is_cex_sell
            else None
        )

        ref_price = buy_q.ask_usd or buy_q.price_usd or sell_q.price_usd or 1.0
        buy_fee_rate = (
            self._cex_cfg_by_id[buy_q.venue_name].taker_fee
            if is_cex_buy and buy_q.venue_name in self._cex_cfg_by_id
            else 0.0
        )
        sell_fee_rate = (
            self._cex_cfg_by_id[sell_q.venue_name].taker_fee
            if is_cex_sell and sell_q.venue_name in self._cex_cfg_by_id
            else 0.0
        )

        # Wave 1 (concurrent): CEX books, DEX buy ladder (with headroom), and GoPlus security.
        buy_book_task: Awaitable[tuple[OrderBookSnapshot | None, float]] | None = None
        sell_book_task: Awaitable[tuple[OrderBookSnapshot | None, float]] | None = None
        buy_dex_task: Awaitable[DexQuoteLadder | None] | None = None
        buy_goplus_task: Awaitable[SecurityReport | None] | None = None
        sell_goplus_task: Awaitable[SecurityReport | None] | None = None

        if is_cex_buy:
            buy_collector = self._cex_by_id.get(buy_q.venue_name)
            buy_rates = buy_collector.last_quote_usd_rates if buy_collector is not None else None
            buy_book_task = self._safe_fetch_cex_depth(
                buy_q.venue_name,
                buy_q.pool_or_pair,
                _derive_quote_usd_rate(buy_q.pool_or_pair, buy_rates, coarse_quotes),
                buy_cex_map.unit_multiplier if buy_cex_map else Decimal("1"),
                now_ts,
            )
        elif buy_q.chain_id and buy_dex_map is not None:
            b_chain = self.chain_registry.get_chain(buy_q.chain_id)
            if b_chain is not None:
                buy_anchor_usd = [float(u) for u in thresholds.quote_anchor_sizes_usd if u > 0.0]
                max_ladder = max((float(u) for u in thresholds.ladder_sizes_usd if u > 0.0), default=0.0)
                if max_ladder > 0.0 and (not buy_anchor_usd or max_ladder >= max(buy_anchor_usd)):
                    buy_anchor_usd.append(max_ladder * 1.05)
                buy_dex_task = self._safe_fetch_dex_buy(
                    b_chain,
                    buy_dex_map.contract_address,
                    buy_dex_map.decimals,
                    anchor_sizes_usd=buy_anchor_usd,
                )

        if is_cex_sell:
            sell_collector = self._cex_by_id.get(sell_q.venue_name)
            sell_rates = sell_collector.last_quote_usd_rates if sell_collector is not None else None
            sell_book_task = self._safe_fetch_cex_depth(
                sell_q.venue_name,
                sell_q.pool_or_pair,
                _derive_quote_usd_rate(sell_q.pool_or_pair, sell_rates, coarse_quotes),
                sell_cex_map.unit_multiplier if sell_cex_map else Decimal("1"),
                now_ts,
            )

        if is_cross_chain:
            if buy_dex_map is not None and buy_dex_map.chain_id and buy_dex_map.contract_address:
                b_sec_chain = self.chain_registry.get_chain(buy_dex_map.chain_id)
                if b_sec_chain is not None:
                    buy_goplus_task = self._safe_fetch_goplus(
                        b_sec_chain,
                        normalize_contract_address(buy_dex_map.chain_id, buy_dex_map.contract_address),
                    )
            if sell_dex_map is not None and sell_dex_map.chain_id and sell_dex_map.contract_address:
                s_sec_chain = self.chain_registry.get_chain(sell_dex_map.chain_id)
                if s_sec_chain is not None:
                    sell_goplus_task = self._safe_fetch_goplus(
                        s_sec_chain,
                        normalize_contract_address(sell_dex_map.chain_id, sell_dex_map.contract_address),
                    )
        else:
            sec_map = next(
                (
                    m
                    for m in (sell_dex_map, buy_dex_map, buy_cex_map, sell_cex_map)
                    if m is not None and m.chain_id and m.contract_address
                ),
                None,
            )
            if sec_map is not None:
                sec_chain = self.chain_registry.get_chain(sec_map.chain_id)
                if sec_chain is not None:
                    sell_goplus_task = self._safe_fetch_goplus(
                        sec_chain,
                        normalize_contract_address(sec_map.chain_id, sec_map.contract_address),
                    )

        async def _noop(val: Any = None) -> Any:
            return val

        (
            (buy_book, buy_cex_vol15m),
            (sell_book, sell_cex_vol15m),
            buy_dex_ladder,
            buy_sec,
            sell_sec,
        ) = await asyncio.gather(
            buy_book_task if buy_book_task is not None else _noop((None, 0.0)),
            sell_book_task if sell_book_task is not None else _noop((None, 0.0)),
            buy_dex_task if buy_dex_task is not None else _noop(None),
            buy_goplus_task if buy_goplus_task is not None else _noop(None),
            sell_goplus_task if sell_goplus_task is not None else _noop(None),
        )
        security = _merge_security_reports(buy_sec, sell_sec) if is_cross_chain else sell_sec

        # Wave 2 (dependency-aware): derive actual token anchors from Wave 1 buy output.
        buy_token_anchors = _derive_buy_token_anchors(
            is_cex_buy=is_cex_buy,
            buy_book=buy_book,
            buy_dex_ladder=buy_dex_ladder,
            buy_fee_rate=buy_fee_rate,
            quote_anchor_sizes_usd=thresholds.quote_anchor_sizes_usd,
            ladder_sizes_usd=thresholds.ladder_sizes_usd,
            ref_price=ref_price,
        )

        bridge_ladder: BridgeQuoteLadder | None = None
        if is_cross_chain and buy_dex_map is not None and sell_dex_map is not None and buy_token_anchors:
            from_chain = self.chain_registry.get_chain(candidate.transfer_chain_id or "")
            to_chain = self.chain_registry.get_chain(candidate.dest_chain_id or "")
            if from_chain is not None and to_chain is not None:
                bridge_ladder = await self._safe_fetch_bridge(
                    from_chain=from_chain,
                    to_chain=to_chain,
                    from_token=buy_dex_map.contract_address,
                    to_token=sell_dex_map.contract_address,
                    from_decimals=buy_dex_map.decimals,
                    to_decimals=sell_dex_map.decimals,
                    anchor_token_amounts=buy_token_anchors,
                )

        sell_dex_ladder: DexQuoteLadder | None = None
        if not is_cex_sell and sell_q.chain_id and sell_dex_map is not None:
            s_chain = self.chain_registry.get_chain(sell_q.chain_id)
            if s_chain is not None:
                if is_cross_chain and bridge_ladder is not None and bridge_ladder.tiers:
                    br_outs = sorted(
                        {t.to_amount_tokens for t in bridge_ladder.tiers if t.to_amount_tokens > 0.0}
                    )
                    sell_token_anchors = (
                        [*br_outs, br_outs[-1] * 1.10] if br_outs else buy_token_anchors
                    )
                else:
                    sell_token_anchors = buy_token_anchors

                if sell_token_anchors:
                    sell_dex_ladder = await self._safe_fetch_dex_sell(
                        s_chain,
                        sell_dex_map.contract_address,
                        sell_dex_map.decimals,
                        sell_token_anchors,
                    )

        ctx = ExecutionContext(
            buy_book=buy_book,
            buy_dex_ladder=buy_dex_ladder,
            sell_book=sell_book,
            sell_dex_ladder=sell_dex_ladder,
            bridge_ladder=bridge_ladder,
            buy_fee_rate=buy_fee_rate,
            sell_fee_rate=sell_fee_rate,
            withdraw_fee_tokens=buy_cex_map.withdraw_fee_tokens if buy_cex_map else 0.0,
            min_withdraw_tokens=buy_cex_map.min_withdraw_tokens if buy_cex_map else 0.0,
            security=security,
            is_cex_buy=is_cex_buy,
            is_cex_sell=is_cex_sell,
            is_cross_chain=is_cross_chain,
        )

        simulations = simulate_ladder(ctx, thresholds.ladder_sizes_usd)
        capacity = compute_capacity_profile(
            simulations,
            min_marginal_spread_pct=thresholds.marginal_capacity_spread_pct,
        )
        stability = self.repo.query_route_stability(
            canonical_id=candidate.canonical_id,
            buy_venue=buy_q.venue_key,
            sell_venue=sell_q.venue_key,
            now_ts=now_ts,
            optimal_size_usd=capacity.optimal_size_usd,
            coarse_threshold_pct=thresholds.coarse_spread_pct,
        )

        # Override CEX buy/sell 15m volume with live Stage 2 trade turnover.
        buy_vol_15m = (
            buy_cex_vol15m if is_cex_buy else stability.bilateral_turnover_15m_usd[0]
        )
        sell_vol_15m = (
            sell_cex_vol15m if is_cex_sell else stability.bilateral_turnover_15m_usd[1]
        )
        low_sell_warn = bool(
            capacity.optimal_size_usd > 0.0 and sell_vol_15m < capacity.optimal_size_usd
        )
        stability = stability.model_copy(
            update={
                "bilateral_turnover_15m_usd": (buy_vol_15m, sell_vol_15m),
                "low_sell_turnover_warning": low_sell_warn,
            }
        )

        sim_500 = next(
            (s for s in capacity.simulations if abs(s.capital_usd - 500.0) < 1e-6),
            None,
        )
        net_spread_500_pct = (
            sim_500.net_spread_pct if (sim_500 is not None and sim_500.feasible) else None
        )
        if net_spread_500_pct is not None:
            trigger_spread_pct = net_spread_500_pct
        elif capacity.optimal_size_usd >= 100.0:
            opt_sim = next(
                (
                    s
                    for s in capacity.simulations
                    if abs(s.capital_usd - capacity.optimal_size_usd) < 1e-6 and s.feasible
                ),
                None,
            )
            trigger_spread_pct = opt_sim.net_spread_pct if opt_sim is not None else -1.0
        else:
            trigger_spread_pct = -1.0

        risk_flags = security.risk_flags if security is not None else ["GOPLUS_UNAVAILABLE"]

        # Mandatory GoPlus hard-reject before FSM/AI/webhook.
        if security is not None and security.hard_reject:
            record = self._build_verified_record(
                ts=now_ts,
                candidate=candidate,
                net_spread_500_pct=net_spread_500_pct,
                optimal_size_usd=capacity.optimal_size_usd,
                max_single_profit_usd=capacity.max_single_profit_usd,
                consecutive_duration_min=stability.consecutive_duration_min,
                decay_slope_10m=stability.decay_slope_10m,
                sell_venue_vol_15m_usd=sell_vol_15m,
                goplus_risk_flags=risk_flags,
                ai_verdict="TRAP",
                ai_report_json=json.dumps(
                    {"source": "goplus_hard_reject", "flags": risk_flags}
                ),
            )
            await self.sink.enqueue_verified_anomaly(record)
            return False, False, None

        # Quantitative net-spread + persistence gate.
        if (
            trigger_spread_pct < thresholds.net_spread_pct
            or stability.consecutive_duration_min < thresholds.min_duration_minutes
        ):
            record = self._build_verified_record(
                ts=now_ts,
                candidate=candidate,
                net_spread_500_pct=net_spread_500_pct,
                optimal_size_usd=capacity.optimal_size_usd,
                max_single_profit_usd=capacity.max_single_profit_usd,
                consecutive_duration_min=stability.consecutive_duration_min,
                decay_slope_10m=stability.decay_slope_10m,
                sell_venue_vol_15m_usd=sell_vol_15m,
                goplus_risk_flags=risk_flags,
                ai_verdict="SKIPPED",
                ai_report_json=json.dumps(
                    {
                        "source": "quant_gate_filtered",
                        "trigger_spread_pct": trigger_spread_pct,
                        "consecutive_duration_min": stability.consecutive_duration_min,
                    }
                ),
            )
            await self.sink.enqueue_verified_anomaly(record)
            return False, False, None

        route_key: RouteKey = (candidate.canonical_id, buy_q.venue_key, sell_q.venue_key)
        seen_stage2_keys.add(route_key)
        decision = self.fsm.evaluate_candidate(route_key, trigger_spread_pct, now_ts)

        if not decision.should_invoke_ai:
            record = self._build_verified_record(
                ts=now_ts,
                candidate=candidate,
                net_spread_500_pct=net_spread_500_pct,
                optimal_size_usd=capacity.optimal_size_usd,
                max_single_profit_usd=capacity.max_single_profit_usd,
                consecutive_duration_min=stability.consecutive_duration_min,
                decay_slope_10m=stability.decay_slope_10m,
                sell_venue_vol_15m_usd=sell_vol_15m,
                goplus_risk_flags=risk_flags,
                ai_verdict="SKIPPED",
                ai_report_json=json.dumps(
                    {"source": "fsm_cooldown", "reason": decision.reason}
                ),
            )
            await self.sink.enqueue_verified_anomaly(record)
            return False, False, None

        price_trajectory = self.repo.query_recent_price_trajectory(
            canonical_id=candidate.canonical_id,
            buy_venue=buy_q.venue_key,
            sell_venue=sell_q.venue_key,
            now_ts=now_ts,
            window_minutes=15,
        )
        cex_maps = [m for m in (buy_cex_map, sell_cex_map) if m is not None]
        wallet_verified = all(m.wallet_status_verified for m in cex_maps) if cex_maps else True

        anomaly_candidate = AnomalyCandidate(
            raw_candidate=candidate,
            capacity=capacity,
            stability=stability,
            security=security,
            trigger_net_spread_pct=trigger_spread_pct,
            wallet_status_verified=wallet_verified,
            price_trajectory=price_trajectory,
        )

        ai_verdict, diligence, ai_report_json = await self.ai_analyst.analyze(anomaly_candidate)
        fsm_verdict = ai_verdict if ai_verdict in ("OPPORTUNITY", "TRAP", "UNCERTAIN") else "UNCERTAIN"
        self.fsm.record_ai_outcome(route_key, fsm_verdict, trigger_spread_pct, now_ts)  # type: ignore[arg-type]

        record = self._build_verified_record(
            ts=now_ts,
            candidate=candidate,
            net_spread_500_pct=net_spread_500_pct,
            optimal_size_usd=capacity.optimal_size_usd,
            max_single_profit_usd=capacity.max_single_profit_usd,
            consecutive_duration_min=stability.consecutive_duration_min,
            decay_slope_10m=stability.decay_slope_10m,
            sell_venue_vol_15m_usd=sell_vol_15m,
            goplus_risk_flags=risk_flags,
            ai_verdict=ai_verdict,
            ai_report_json=ai_report_json,
        )
        await self.sink.enqueue_verified_anomaly(record)

        rendered_card: str | None = None
        alert_dispatched = False
        if self.webhook_notifier.should_notify(ai_verdict):
            rendered_card = format_telegram_markdown(anomaly_candidate, ai_verdict, diligence)
            outcomes = await self.webhook_notifier.dispatch(
                anomaly_candidate, ai_verdict, diligence
            )
            alert_dispatched = any(outcomes)

        return True, alert_dispatched, rendered_card

    def _raw_candidate_to_path(self, candidate: RawSpreadCandidate) -> CandidatePath | None:
        """Adapt a Phase 1 RawSpreadCandidate into a 2-hop CandidatePath."""
        buy_q = candidate.buy_quote
        sell_q = candidate.sell_quote
        is_cex_buy = buy_q.venue_type == "CEX"
        is_cex_sell = sell_q.venue_type == "CEX"
        buy_cex_map = (
            self._find_cex_mapping(
                candidate.canonical_id, buy_q.venue_name, candidate.transfer_chain_id
            )
            if is_cex_buy
            else None
        )
        sell_cex_map = (
            self._find_cex_mapping(
                candidate.canonical_id, sell_q.venue_name, candidate.dest_chain_id
            )
            if is_cex_sell
            else None
        )
        buy_dex_map = (
            self._find_dex_mapping(candidate.canonical_id, buy_q.chain_id)
            if not is_cex_buy
            else None
        )
        sell_dex_map = (
            self._find_dex_mapping(candidate.canonical_id, sell_q.chain_id)
            if not is_cex_sell
            else None
        )

        buy_fee = (
            self._cex_cfg_by_id[buy_q.venue_name].taker_fee
            if is_cex_buy and buy_q.venue_name in self._cex_cfg_by_id
            else 0.0
        )
        sell_fee = (
            self._cex_cfg_by_id[sell_q.venue_name].taker_fee
            if is_cex_sell and sell_q.venue_name in self._cex_cfg_by_id
            else 0.0
        )
        ask_usd = buy_q.ask_usd if (buy_q.ask_usd and buy_q.ask_usd > 0.0) else buy_q.price_usd
        bid_usd = sell_q.bid_usd if (sell_q.bid_usd and sell_q.bid_usd > 0.0) else sell_q.price_usd
        if ask_usd <= 0.0 or bid_usd <= 0.0:
            return None

        legs: list[PathLegSpec] = []
        step = 1
        if is_cex_buy:
            quote_sym = (
                buy_q.pool_or_pair.split("/", 1)[1].upper()
                if "/" in buy_q.pool_or_pair
                else "USDT"
            )
            legs.append(
                PathLegSpec(
                    step=step,
                    kind="CEX_SPOT_BUY",
                    venue=buy_q.venue_name,
                    pair_or_route=buy_q.pool_or_pair,
                    in_asset_id=quote_sym.lower(),
                    out_asset_id=candidate.canonical_id,
                    in_symbol=quote_sym,
                    out_symbol=candidate.symbol,
                    coarse_rate=(1.0 / ask_usd) * (1.0 - buy_fee),
                    fee_rate=buy_fee,
                    estimated_seconds=2,
                    vol_15m_usd=buy_q.vol_15m_usd,
                )
            )
        else:
            b_chain = self.chain_registry.get_chain(buy_q.chain_id or "")
            if b_chain is None or buy_dex_map is None:
                return None
            qt = b_chain.quote_token
            legs.append(
                PathLegSpec(
                    step=step,
                    kind="DEX_SWAP",
                    venue=buy_q.venue_name,
                    chain_id=b_chain.chain_id,
                    pair_or_route=f"{qt.symbol}->{candidate.symbol}",
                    in_asset_id=qt.symbol.lower(),
                    out_asset_id=candidate.canonical_id,
                    in_symbol=qt.symbol,
                    out_symbol=candidate.symbol,
                    in_contract=normalize_contract_address(b_chain.chain_id, qt.address),
                    out_contract=normalize_contract_address(
                        b_chain.chain_id, buy_dex_map.contract_address
                    ),
                    in_decimals=qt.decimals,
                    out_decimals=buy_dex_map.decimals,
                    coarse_rate=(1.0 / ask_usd) * 0.997,
                    fee_rate=0.003,
                    estimated_gas_usd=0.05 if b_chain.chain_id == "solana:mainnet" else 0.25,
                    estimated_seconds=b_chain.estimated_swap_s,
                    pool_liquidity_usd=buy_q.liquidity_usd,
                    vol_15m_usd=buy_q.vol_15m_usd,
                )
            )
        step += 1

        if candidate.route_type == "DEX_DEX_CROSSCHAIN" and buy_dex_map and sell_dex_map:
            legs.append(
                PathLegSpec(
                    step=step,
                    kind="CROSSCHAIN_BRIDGE",
                    venue="lifi",
                    chain_id=buy_dex_map.chain_id,
                    dest_chain_id=sell_dex_map.chain_id,
                    pair_or_route=f"{buy_dex_map.chain_id}->{sell_dex_map.chain_id}",
                    in_asset_id=candidate.canonical_id,
                    out_asset_id=candidate.canonical_id,
                    in_symbol=candidate.symbol,
                    out_symbol=candidate.symbol,
                    in_contract=normalize_contract_address(
                        buy_dex_map.chain_id, buy_dex_map.contract_address
                    ),
                    out_contract=normalize_contract_address(
                        sell_dex_map.chain_id, sell_dex_map.contract_address
                    ),
                    in_decimals=buy_dex_map.decimals,
                    out_decimals=sell_dex_map.decimals,
                    coarse_rate=0.998,
                    estimated_gas_usd=1.0,
                    estimated_seconds=120,
                )
            )
            step += 1
        else:
            if is_cex_buy and buy_cex_map is not None:
                c_info = self.chain_registry.get_chain(buy_cex_map.chain_id)
                legs.append(
                    PathLegSpec(
                        step=step,
                        kind="ONCHAIN_WITHDRAW",
                        venue=buy_q.venue_name,
                        chain_id=buy_cex_map.chain_id,
                        pair_or_route=f"withdraw:{buy_cex_map.base_symbol}",
                        in_asset_id=candidate.canonical_id,
                        out_asset_id=candidate.canonical_id,
                        in_symbol=candidate.symbol,
                        out_symbol=candidate.symbol,
                        in_contract=normalize_contract_address(
                            buy_cex_map.chain_id, buy_cex_map.contract_address
                        ),
                        out_contract=normalize_contract_address(
                            buy_cex_map.chain_id, buy_cex_map.contract_address
                        ),
                        in_decimals=buy_cex_map.decimals,
                        out_decimals=buy_cex_map.decimals,
                        fixed_fee_tokens=buy_cex_map.withdraw_fee_tokens,
                        min_amount_tokens=buy_cex_map.min_withdraw_tokens,
                        estimated_seconds=c_info.estimated_withdraw_s if c_info else 60,
                        wallet_status_verified=buy_cex_map.wallet_status_verified,
                    )
                )
                step += 1
            if is_cex_sell and sell_cex_map is not None:
                c_info = self.chain_registry.get_chain(sell_cex_map.chain_id)
                legs.append(
                    PathLegSpec(
                        step=step,
                        kind="ONCHAIN_DEPOSIT",
                        venue=sell_q.venue_name,
                        chain_id=sell_cex_map.chain_id,
                        pair_or_route=f"deposit:{sell_cex_map.base_symbol}",
                        in_asset_id=candidate.canonical_id,
                        out_asset_id=candidate.canonical_id,
                        in_symbol=candidate.symbol,
                        out_symbol=candidate.symbol,
                        in_contract=normalize_contract_address(
                            sell_cex_map.chain_id, sell_cex_map.contract_address
                        ),
                        out_contract=normalize_contract_address(
                            sell_cex_map.chain_id, sell_cex_map.contract_address
                        ),
                        in_decimals=sell_cex_map.decimals,
                        out_decimals=sell_cex_map.decimals,
                        estimated_seconds=c_info.estimated_deposit_s if c_info else 90,
                        wallet_status_verified=sell_cex_map.wallet_status_verified,
                    )
                )
                step += 1

        if is_cex_sell:
            quote_sym = (
                sell_q.pool_or_pair.split("/", 1)[1].upper()
                if "/" in sell_q.pool_or_pair
                else "USDT"
            )
            legs.append(
                PathLegSpec(
                    step=step,
                    kind="CEX_SPOT_SELL",
                    venue=sell_q.venue_name,
                    pair_or_route=sell_q.pool_or_pair,
                    in_asset_id=candidate.canonical_id,
                    out_asset_id=quote_sym.lower(),
                    in_symbol=candidate.symbol,
                    out_symbol=quote_sym,
                    coarse_rate=bid_usd * (1.0 - sell_fee),
                    fee_rate=sell_fee,
                    estimated_seconds=2,
                    vol_15m_usd=sell_q.vol_15m_usd,
                )
            )
        else:
            s_chain = self.chain_registry.get_chain(sell_q.chain_id or "")
            if s_chain is None or sell_dex_map is None:
                return None
            qt = s_chain.quote_token
            legs.append(
                PathLegSpec(
                    step=step,
                    kind="DEX_SWAP",
                    venue=sell_q.venue_name,
                    chain_id=s_chain.chain_id,
                    pair_or_route=f"{candidate.symbol}->{qt.symbol}",
                    in_asset_id=candidate.canonical_id,
                    out_asset_id=qt.symbol.lower(),
                    in_symbol=candidate.symbol,
                    out_symbol=qt.symbol,
                    in_contract=normalize_contract_address(
                        s_chain.chain_id, sell_dex_map.contract_address
                    ),
                    out_contract=normalize_contract_address(s_chain.chain_id, qt.address),
                    in_decimals=sell_dex_map.decimals,
                    out_decimals=qt.decimals,
                    coarse_rate=bid_usd * 0.997,
                    fee_rate=0.003,
                    estimated_gas_usd=0.05 if s_chain.chain_id == "solana:mainnet" else 0.25,
                    estimated_seconds=s_chain.estimated_swap_s,
                    pool_liquidity_usd=sell_q.liquidity_usd,
                    vol_15m_usd=sell_q.vol_15m_usd,
                )
            )

        hop_count = sum(
            1
            for l in legs
            if l.kind in ("CEX_SPOT_BUY", "CEX_SPOT_SELL", "DEX_SWAP", "CROSSCHAIN_BRIDGE")
        )
        total_dur = sum(l.estimated_seconds for l in legs)
        sig = f"{candidate.canonical_id}|" + "|".join(
            f"{l.kind}:{l.venue}:{l.chain_id or ''}:{l.pair_or_route}" for l in legs
        )
        summary = " -> ".join(f"{l.kind}({l.venue}:{l.pair_or_route})" for l in legs)
        return CandidatePath(
            ts=candidate.ts,
            target_canonical_id=candidate.canonical_id,
            target_symbol=candidate.symbol,
            route_type=candidate.route_type,
            path_signature=sig,
            path_summary=summary,
            legs=legs,
            hop_count=hop_count,
            leg_count=len(legs),
            estimated_total_duration_s=total_dur,
            coarse_net_spread_pct=candidate.raw_spread_pct,
            raw_spread_pct=candidate.raw_spread_pct,
            entry_venue=buy_q.venue_key,
            exit_venue=sell_q.venue_key,
        )

    async def _prefetch_edge_cache(
        self,
        paths: Sequence[CandidatePath],
        coarse_quotes: Sequence[CoarseQuote],
        now_ts: datetime,
    ) -> Stage2EdgeCache:
        """Populate per-cycle Stage2EdgeCache in two dependency waves without duplicate calls."""
        cache = Stage2EdgeCache()
        thresholds = self.settings.thresholds

        price_by_cid: dict[str, float] = {}
        price_by_sym: dict[str, float] = {}
        for q in coarse_quotes:
            eff_px = q.ask_usd if (q.ask_usd is not None and q.ask_usd > 0.0) else q.price_usd
            if eff_px >= 1e-12:
                prev = price_by_cid.get(q.canonical_id)
                if prev is None or eff_px < prev:
                    price_by_cid[q.canonical_id] = eff_px
                sym_u = q.symbol.strip().upper()
                if sym_u and (sym_u not in price_by_sym or q.venue_type == "CEX"):
                    price_by_sym[sym_u] = eff_px

        cache.token_prices_usd.update(price_by_cid)
        for sym_u, px in price_by_sym.items():
            cache.token_prices_usd.setdefault(sym_u, px)
            cache.quote_usd_rates.setdefault(sym_u, px)
        for col in self.cex_collectors:
            for qsym, qrate in getattr(col, "last_quote_usd_rates", {}).items():
                if qrate > 0.0:
                    cache.quote_usd_rates[qsym.strip().upper()] = float(qrate)
        for chain_id in self.chain_registry.chains:
            cache.swap_gas_by_chain[chain_id] = self.gas_oracle.get_swap_gas_usd(chain_id)
            cache.transfer_gas_by_chain[chain_id] = self.gas_oracle.get_transfer_gas_usd(chain_id)
            cache.withdraw_fallback_by_chain[chain_id] = self.gas_oracle.get_withdraw_fallback_usd(
                chain_id
            )

        anchor_usd = sorted({float(u) for u in thresholds.quote_anchor_sizes_usd if u > 0.0})
        if not anchor_usd:
            anchor_usd = [100.0, 500.0, 5000.0]
        min_ladder = min((float(u) for u in thresholds.ladder_sizes_usd if u > 0.0), default=min(anchor_usd))
        max_ladder = max((float(u) for u in thresholds.ladder_sizes_usd if u > 0.0), default=max(anchor_usd))
        usd_anchors_with_headroom = sorted({*anchor_usd, max_ladder * 1.10})

        two_stage = bool(self.settings.scheduler.enable_two_stage_dex_probing)
        probe_usd = float(self.settings.scheduler.two_stage_probe_capital_usd)
        if probe_usd <= 0.0:
            two_stage = False

        promoted_paths: set[str] = set()
        promoted_dex_edges: set[tuple[str, str, str]] = set()
        if two_stage:
            for path in paths:
                high_wd = False
                for leg in path.legs:
                    if leg.kind == "ONCHAIN_WITHDRAW" and leg.min_amount_tokens > 0.0:
                        ref_px = price_by_cid.get(leg.in_asset_id, 0.0)
                        if ref_px > 0.0 and (leg.min_amount_tokens * ref_px) > probe_usd:
                            high_wd = True
                            break
                if high_wd:
                    promoted_paths.add(path.path_signature)
                    for leg in path.legs:
                        if leg.kind == "DEX_SWAP" and leg.chain_id and leg.in_contract and leg.out_contract:
                            promoted_dex_edges.add((leg.chain_id, leg.in_contract, leg.out_contract))

        # Wave 1: CEX orderbooks, USD/Hub-input DEX swaps, and GoPlus reports
        cex_requests: dict[tuple[str, str], tuple[str, str, float, Decimal]] = {}
        dex_wave1_requests: dict[
            tuple[str, str, str], tuple[ChainInfo, str, int, str, int, list[float], str]
        ] = {}
        dex_full_specs: dict[
            tuple[str, str, str], tuple[ChainInfo, str, int, str, int, list[float], str]
        ] = {}
        dex_leg_meta: dict[tuple[str, str, str], tuple[PathLegSpec, list[float], str]] = {}
        dex_wave2_legs: list[PathLegSpec] = []
        bridge_requests: dict[
            tuple[str, str, str, str], tuple[ChainInfo, ChainInfo, str, str, int, int, list[float]]
        ] = {}
        goplus_requests: dict[tuple[str, str], tuple[ChainInfo, str]] = {}

        for path in paths:
            for leg in path.legs:
                if leg.kind in ("CEX_SPOT_BUY", "CEX_SPOT_SELL"):
                    cex_key = (leg.venue, leg.pair_or_route)
                    if cex_key in cache._cex_fetched or cex_key in cex_requests:
                        cache.hits += 1
                    else:
                        cache.misses += 1
                        col = self._cex_by_id.get(leg.venue)
                        rates = col.last_quote_usd_rates if col is not None else None
                        q_rate = _derive_quote_usd_rate(leg.pair_or_route, rates, coarse_quotes)
                        if q_rate <= 0.0:
                            q_rate = 1.0
                        traded_cid = (
                            leg.out_asset_id if leg.kind == "CEX_SPOT_BUY" else leg.in_asset_id
                        )
                        cex_map = self._find_cex_mapping(
                            traded_cid, leg.venue, leg.chain_id
                        )
                        mult = cex_map.unit_multiplier if cex_map is not None else Decimal("1")
                        cex_requests[cex_key] = (leg.venue, leg.pair_or_route, q_rate, mult)

                elif leg.kind == "DEX_SWAP" and leg.chain_id and leg.in_contract and leg.out_contract:
                    c_info = self.chain_registry.get_chain(leg.chain_id)
                    if c_info is None:
                        continue
                    d_key = (leg.chain_id, leg.in_contract, leg.out_contract)
                    in_sym_u = leg.in_symbol.strip().upper()
                    if in_sym_u in _USD_STABLES or in_sym_u == "DAI":
                        if d_key in cache.dex_ladders or d_key in dex_wave1_requests:
                            cache.hits += 1
                        else:
                            cache.misses += 1
                            dex_full_specs[d_key] = (
                                c_info,
                                leg.in_contract,
                                leg.in_decimals,
                                leg.out_contract,
                                leg.out_decimals,
                                usd_anchors_with_headroom,
                                "BUY",
                            )
                            wave1_anchors = (
                                [probe_usd]
                                if (two_stage and d_key not in promoted_dex_edges)
                                else usd_anchors_with_headroom
                            )
                            dex_wave1_requests[d_key] = (
                                c_info,
                                leg.in_contract,
                                leg.in_decimals,
                                leg.out_contract,
                                leg.out_decimals,
                                wave1_anchors,
                                "BUY",
                            )
                            dex_leg_meta[d_key] = (leg, usd_anchors_with_headroom, "BUY")
                    elif leg.in_asset_id != path.target_canonical_id:
                        in_usd = price_by_cid.get(leg.in_asset_id, 0.0)
                        if in_usd > 0.0:
                            if d_key in cache.dex_ladders or d_key in dex_wave1_requests:
                                cache.hits += 1
                            else:
                                cache.misses += 1
                                hub_anchors = sorted({u / in_usd for u in usd_anchors_with_headroom if u > 0.0})
                                dex_full_specs[d_key] = (
                                    c_info,
                                    leg.in_contract,
                                    leg.in_decimals,
                                    leg.out_contract,
                                    leg.out_decimals,
                                    hub_anchors,
                                    "BUY",
                                )
                                wave1_anchors = (
                                    [probe_usd / in_usd]
                                    if (two_stage and d_key not in promoted_dex_edges)
                                    else hub_anchors
                                )
                                dex_wave1_requests[d_key] = (
                                    c_info,
                                    leg.in_contract,
                                    leg.in_decimals,
                                    leg.out_contract,
                                    leg.out_decimals,
                                    wave1_anchors,
                                    "BUY",
                                )
                                dex_leg_meta[d_key] = (leg, hub_anchors, "BUY")
                    else:
                        dex_wave2_legs.append(leg)

                for contract_addr, contract_sym in (
                    (leg.out_contract, leg.out_symbol),
                    (leg.in_contract, leg.in_symbol),
                ):
                    if not (leg.chain_id and contract_addr and contract_sym.upper() not in _USD_STABLES):
                        continue
                    c_info = self.chain_registry.get_chain(leg.chain_id)
                    if c_info is None:
                        continue
                    norm_c = normalize_contract_address(leg.chain_id, contract_addr)
                    g_key = (leg.chain_id, norm_c)
                    if g_key in cache.security_by_contract or g_key in goplus_requests:
                        cache.hits += 1
                    else:
                        ttl_hit, cached_sec = self._goplus_ttl_cache.get(g_key)
                        if ttl_hit:
                            cache.security_by_contract[g_key] = cached_sec
                            cache.hits += 1
                        else:
                            cache.misses += 1
                            goplus_requests[g_key] = (c_info, norm_c)

        wave1_tasks: list[tuple[str, Any, Awaitable[Any]]] = []
        for k, (venue, pair, q_rate, mult) in cex_requests.items():
            wave1_tasks.append(
                ("cex", k, self._safe_fetch_cex_raw_depth(venue, pair, q_rate, mult, now_ts))
            )
        for k, (c_info, f_tok, f_dec, t_tok, t_dec, anchors, side) in dex_wave1_requests.items():
            wave1_tasks.append(
                (
                    "dex",
                    k,
                    self._safe_fetch_dex_pair_with_reason(
                        c_info,
                        from_token=f_tok,
                        from_decimals=f_dec,
                        to_token=t_tok,
                        to_decimals=t_dec,
                        anchor_inputs=anchors,
                        side=side,
                    ),
                )
            )
        for k, (c_info, norm_c) in goplus_requests.items():
            wave1_tasks.append(("goplus", k, self._safe_fetch_goplus(c_info, norm_c)))

        parity_requests: dict[tuple[str, str], str] = {}
        for path in paths:
            is_tok_stock = is_tokenized_stock_asset(path.target_canonical_id, path.target_symbol)
            for leg in path.legs:
                if not leg.chain_id:
                    continue
                for contract_addr, contract_sym in (
                    (leg.in_contract, leg.in_symbol),
                    (leg.out_contract, leg.out_symbol),
                ):
                    if not (contract_addr and contract_sym.upper() not in _USD_STABLES):
                        continue
                    if not (leg.chain_id.startswith("solana:") or is_tok_stock):
                        continue
                    norm_c = normalize_contract_address(leg.chain_id, contract_addr)
                    p_key = (leg.chain_id, norm_c)
                    if p_key not in cache.token_parity and p_key not in parity_requests:
                        cached_p = self.token_parity.get_cached(leg.chain_id, contract_addr)
                        if cached_p is not None:
                            cache.token_parity[p_key] = cached_p
                        else:
                            parity_requests[p_key] = contract_addr

        for k, raw_addr in parity_requests.items():
            wave1_tasks.append(("parity", k, self.token_parity.get_parity(k[0], raw_addr)))

        if wave1_tasks:
            wave1_res = await asyncio.gather(*(t[2] for t in wave1_tasks), return_exceptions=True)
            for (kind, key, _), res in zip(wave1_tasks, wave1_res):
                if isinstance(res, BaseException):
                    continue
                if kind == "cex":
                    usd_book, raw_book, vol_15m = res
                    cache._cex_fetched.add(key)
                    if usd_book is not None:
                        cache.cex_books_usd[key] = usd_book
                    if raw_book is not None:
                        cache.cex_books_raw[key] = raw_book
                    collector = self._cex_by_id.get(key[0])
                    vol_verified = (
                        collector.last_vol15m_verified.get(key[1], True)
                        if collector is not None
                        else True
                    )
                    if usd_book is not None and vol_verified:
                        cache.cex_vol_15m[key] = vol_15m
                elif kind == "dex":
                    ladder, reason = res
                    cache.dex_ladders[key] = ladder
                    if ladder is None and reason is not None:
                        cache.dex_ladder_failures[key] = reason
                elif kind == "goplus":
                    cache.security_by_contract[key] = res
                    self._goplus_ttl_cache.put(key, res)
                elif kind == "parity":
                    cache.token_parity[key] = res

        # Populate CEX unit basis and merge Token-2022 transfer fee / pause status into SecurityReport
        for path in paths:
            for leg in path.legs:
                if leg.kind in ("ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT") and leg.chain_id:
                    contract_addr = leg.in_contract or leg.out_contract
                    asset_id = leg.in_asset_id if leg.kind == "ONCHAIN_WITHDRAW" else leg.out_asset_id
                    sym = leg.in_symbol if leg.kind == "ONCHAIN_WITHDRAW" else leg.out_symbol
                    parity_snap = None
                    if contract_addr:
                        p_key = (leg.chain_id, normalize_contract_address(leg.chain_id, contract_addr))
                        parity_snap = cache.token_parity.get(p_key)
                        if parity_snap is not None and parity_snap.probe_succeeded:
                            existing_sec = cache.security_by_contract.get(p_key)
                            onchain_fee = parity_snap.transfer_fee_bps / 10_000.0
                            onchain_paused = parity_snap.is_paused or parity_snap.is_non_transferable
                            if existing_sec is not None:
                                if onchain_fee > existing_sec.transfer_fee or (
                                    onchain_paused and not existing_sec.transfer_pausable
                                ):
                                    cache.security_by_contract[p_key] = existing_sec.model_copy(
                                        update={
                                            "transfer_fee": max(existing_sec.transfer_fee, onchain_fee),
                                            "transfer_pausable": existing_sec.transfer_pausable or onchain_paused,
                                        }
                                    )
                            elif onchain_fee > 0.0 or onchain_paused:
                                cache.security_by_contract[p_key] = SecurityReport(
                                    chain_id=leg.chain_id,
                                    contract_address=contract_addr,
                                    transfer_fee=onchain_fee,
                                    transfer_pausable=onchain_paused,
                                )
                    basis = resolve_venue_unit_basis(leg.venue, asset_id, sym, parity_snap)
                    cache.cex_unit_basis[(leg.venue.lower(), asset_id)] = basis

        # Wave 2: Target-token DEX sells & Cross-chain bridge ladders
        dex_wave2_requests: dict[
            tuple[str, str, str], tuple[ChainInfo, str, int, str, int, list[float], str]
        ] = {}
        for path in paths:
            tok_usd = price_by_cid.get(path.target_canonical_id, 0.0)
            if tok_usd <= 0.0:
                continue
            tok_anchors = sorted({(u / tok_usd) * 1.05 for u in usd_anchors_with_headroom if u > 0.0})
            for leg in path.legs:
                if (
                    leg.kind == "DEX_SWAP"
                    and leg.chain_id
                    and leg.in_contract
                    and leg.out_contract
                    and leg.in_asset_id == path.target_canonical_id
                    and leg.in_symbol.strip().upper() not in _USD_STABLES
                    and leg.in_symbol.strip().upper() != "DAI"
                ):
                    d_key = (leg.chain_id, leg.in_contract, leg.out_contract)
                    if d_key in cache.dex_ladders or d_key in dex_wave2_requests:
                        cache.hits += 1
                    else:
                        c_info = self.chain_registry.get_chain(leg.chain_id)
                        if c_info is not None:
                            cache.misses += 1
                            dex_full_specs[d_key] = (
                                c_info,
                                leg.in_contract,
                                leg.in_decimals,
                                leg.out_contract,
                                leg.out_decimals,
                                tok_anchors,
                                "SELL",
                            )
                            wave2_anchors = (
                                [(probe_usd / tok_usd) * 1.05]
                                if (two_stage and d_key not in promoted_dex_edges)
                                else tok_anchors
                            )
                            dex_wave2_requests[d_key] = (
                                c_info,
                                leg.in_contract,
                                leg.in_decimals,
                                leg.out_contract,
                                leg.out_decimals,
                                wave2_anchors,
                                "SELL",
                            )
                            dex_leg_meta[d_key] = (leg, tok_anchors, "SELL")
                elif (
                    leg.kind == "CROSSCHAIN_BRIDGE"
                    and leg.chain_id
                    and leg.dest_chain_id
                    and leg.in_contract
                    and leg.out_contract
                ):
                    b_key = (leg.chain_id, leg.dest_chain_id, leg.in_contract, leg.out_contract)
                    if b_key in cache.bridge_ladders or b_key in bridge_requests:
                        cache.hits += 1
                    else:
                        fc = self.chain_registry.get_chain(leg.chain_id)
                        tc = self.chain_registry.get_chain(leg.dest_chain_id)
                        if fc is not None and tc is not None:
                            cache.misses += 1
                            bridge_requests[b_key] = (
                                fc,
                                tc,
                                leg.in_contract,
                                leg.out_contract,
                                leg.in_decimals,
                                leg.out_decimals,
                                tok_anchors,
                            )

        wave2_tasks: list[tuple[str, Any, Awaitable[Any]]] = []
        for k, (c_info, f_tok, f_dec, t_tok, t_dec, anchors, side) in dex_wave2_requests.items():
            wave2_tasks.append(
                (
                    "dex",
                    k,
                    self._safe_fetch_dex_pair_with_reason(
                        c_info,
                        from_token=f_tok,
                        from_decimals=f_dec,
                        to_token=t_tok,
                        to_decimals=t_dec,
                        anchor_inputs=anchors,
                        side=side,
                    ),
                )
            )
        for k, (fc, tc, f_tok, t_tok, f_dec, t_dec, anchors) in bridge_requests.items():
            wave2_tasks.append(
                (
                    "bridge",
                    k,
                    self._safe_fetch_bridge_with_reason(
                        from_chain=fc,
                        to_chain=tc,
                        from_token=f_tok,
                        to_token=t_tok,
                        from_decimals=f_dec,
                        to_decimals=t_dec,
                        anchor_token_amounts=anchors,
                    ),
                )
            )

        if wave2_tasks:
            wave2_res = await asyncio.gather(*(t[2] for t in wave2_tasks), return_exceptions=True)
            for (kind, key, _), res in zip(wave2_tasks, wave2_res):
                if isinstance(res, BaseException):
                    continue
                if kind == "dex":
                    ladder, reason = res
                    cache.dex_ladders[key] = ladder
                    if ladder is None and reason is not None:
                        cache.dex_ladder_failures[key] = reason
                elif kind == "bridge":
                    ladder, reason = res
                    cache.bridge_ladders[key] = ladder
                    if ladder is None and reason is not None:
                        cache.bridge_ladder_failures[key] = reason

        amm_fallback_chains = set(thresholds.amm_fallback_chains)
        amm_fallback_edges: set[tuple[str, str, str]] = set()
        if amm_fallback_chains:
            for d_key, (leg, anchors, side) in dex_leg_meta.items():
                if cache.dex_ladders.get(d_key) is not None:
                    continue
                if (
                    leg.chain_id not in amm_fallback_chains
                    or (leg.pool_liquidity_usd or 0.0) < thresholds.min_dex_liquidity_usd
                ):
                    continue
                in_sym_u = leg.in_symbol.strip().upper()
                in_usd = (
                    1.0
                    if (in_sym_u in _USD_STABLES or in_sym_u in {"DAI", "USDD"})
                    else price_by_cid.get(leg.in_asset_id, 0.0)
                )
                spot_rate = (
                    leg.coarse_rate / (1.0 - leg.fee_rate)
                    if 0.0 < leg.fee_rate < 1.0
                    else leg.coarse_rate
                )
                tok_addr = (leg.out_contract if side == "BUY" else leg.in_contract) or ""
                target_anchors = anchors
                if two_stage and d_key not in promoted_dex_edges and d_key in dex_wave1_requests:
                    target_anchors = dex_wave1_requests[d_key][5]
                elif two_stage and d_key not in promoted_dex_edges and d_key in dex_wave2_requests:
                    target_anchors = dex_wave2_requests[d_key][5]
                fallback_ladder = build_amm_reserve_fallback_ladder(
                    chain_id=leg.chain_id,
                    token_address=tok_addr,
                    side="BUY" if side == "BUY" else "SELL",
                    anchor_inputs=target_anchors,
                    spot_rate_out_per_in=spot_rate,
                    in_token_usd=in_usd,
                    pool_liquidity_usd=float(leg.pool_liquidity_usd or 0.0),
                    estimated_gas_usd=leg.estimated_gas_usd,
                    haircut_bps=thresholds.amm_fallback_haircut_bps,
                )
                if fallback_ladder is not None:
                    cache.dex_ladders[d_key] = fallback_ladder
                    cache.dex_ladder_failures.pop(d_key, None)
                    amm_fallback_edges.add(d_key)

        if two_stage and paths:
            probe_edge_data = cache.to_resolved_edge_data()
            passing_paths: list[CandidatePath] = []
            min_probe_spread = float(self.settings.scheduler.two_stage_coarse_min_net_spread_pct)
            for path in paths:
                if path.path_signature in promoted_paths:
                    passing_paths.append(path)
                    continue
                min_pool_liq = min(
                    (
                        leg.pool_liquidity_usd
                        for leg in path.legs
                        if leg.kind == "DEX_SWAP"
                        and leg.pool_liquidity_usd is not None
                        and leg.pool_liquidity_usd > 0.0
                    ),
                    default=None,
                )
                impact_slack = (
                    min(0.25, probe_usd / (0.5 * min_pool_liq + probe_usd))
                    if min_pool_liq is not None
                    else 0.0
                )
                effective_gate = min_probe_spread - impact_slack
                probe_sim = simulate_multihop_path(
                    probe_usd,
                    path,
                    probe_edge_data,
                    max_single_bridge_seconds=thresholds.max_single_bridge_seconds,
                    max_total_path_duration_s=thresholds.max_total_path_duration_s,
                    leg_slippage_guard_bps=thresholds.leg_slippage_guard_bps,
                )
                passed = False
                if probe_sim.simulation.feasible:
                    withdraw_fixed_usd = sum(
                        leg.fixed_fee_tokens * price_by_cid.get(leg.in_asset_id, 0.0)
                        for leg in path.legs
                        if leg.kind == "ONCHAIN_WITHDRAW" and leg.fixed_fee_tokens > 0.0
                    )
                    total_fixed_usd = probe_sim.simulation.total_fixed_cost_usd + withdraw_fixed_usd
                    amortized_max_spread = (
                        ((probe_sim.simulation.net_profit_usd + total_fixed_usd) / probe_usd)
                        - (total_fixed_usd / max_ladder)
                        if max_ladder > 0.0
                        else probe_sim.simulation.net_spread_pct
                    )
                    if (
                        probe_sim.simulation.net_spread_pct >= effective_gate
                        or amortized_max_spread >= effective_gate
                    ):
                        passed = True
                elif probe_sim.simulation.infeasible_reason == "below_min_withdraw":
                    passed = True
                elif (
                    probe_sim.simulation.infeasible_reason
                    in ("insufficient_buy_liquidity", "insufficient_sell_liquidity")
                    and min_ladder < probe_usd
                ):
                    small_sim = simulate_multihop_path(
                        min_ladder,
                        path,
                        probe_edge_data,
                        max_single_bridge_seconds=thresholds.max_single_bridge_seconds,
                        max_total_path_duration_s=thresholds.max_total_path_duration_s,
                        leg_slippage_guard_bps=thresholds.leg_slippage_guard_bps,
                    )
                    if small_sim.simulation.feasible and small_sim.simulation.net_spread_pct >= effective_gate:
                        passed = True
                elif (
                    probe_sim.simulation.infeasible_reason == "insufficient_dex_liquidity"
                    and min_pool_liq is not None
                    and min_pool_liq <= 4.0 * probe_usd
                ):
                    passed = True

                if passed:
                    passing_paths.append(path)
                else:
                    cache.wave_a_rejected_signatures.add(path.path_signature)

            expand_keys: list[tuple[str, str, str]] = []
            seen_expand: set[tuple[str, str, str]] = set()
            for path in passing_paths:
                for leg in path.legs:
                    if leg.kind != "DEX_SWAP" or not (
                        leg.chain_id and leg.in_contract and leg.out_contract
                    ):
                        continue
                    d_key = (leg.chain_id, leg.in_contract, leg.out_contract)
                    if (
                        d_key in seen_expand
                        or d_key in promoted_dex_edges
                        or d_key not in dex_full_specs
                    ):
                        continue
                    seen_expand.add(d_key)
                    expand_keys.append(d_key)

            wave_b_tasks: list[
                tuple[tuple[str, str, str], bool, Awaitable[tuple[DexQuoteLadder | None, str | None]]]
            ] = []
            for d_key in expand_keys:
                if d_key in amm_fallback_edges and d_key in dex_leg_meta:
                    leg, full_anchors, side = dex_leg_meta[d_key]
                    in_sym_u = leg.in_symbol.strip().upper()
                    in_usd = (
                        1.0
                        if (in_sym_u in _USD_STABLES or in_sym_u in {"DAI", "USDD"})
                        else price_by_cid.get(leg.in_asset_id, 0.0)
                    )
                    spot_rate = (
                        leg.coarse_rate / (1.0 - leg.fee_rate)
                        if 0.0 < leg.fee_rate < 1.0
                        else leg.coarse_rate
                    )
                    tok_addr = (leg.out_contract if side == "BUY" else leg.in_contract) or ""
                    full_fallback = build_amm_reserve_fallback_ladder(
                        chain_id=leg.chain_id or "",
                        token_address=tok_addr,
                        side="BUY" if side == "BUY" else "SELL",
                        anchor_inputs=full_anchors,
                        spot_rate_out_per_in=spot_rate,
                        in_token_usd=in_usd,
                        pool_liquidity_usd=float(leg.pool_liquidity_usd or 0.0),
                        estimated_gas_usd=leg.estimated_gas_usd,
                        haircut_bps=thresholds.amm_fallback_haircut_bps,
                    )
                    if full_fallback is not None:
                        cache.dex_ladders[d_key] = full_fallback
                    continue

                c_info, f_tok, f_dec, t_tok, t_dec, full_anchors, side = dex_full_specs[d_key]
                existing = cache.dex_ladders.get(d_key)
                existing_inputs = {t.amount_in for t in existing.tiers} if existing is not None else set()
                probe_in_full = bool(
                    existing_inputs
                    and all(
                        any(abs(a - x) <= 1e-9 * max(1.0, abs(a)) for a in full_anchors)
                        for x in existing_inputs
                    )
                )
                target_wave_b_anchors = (
                    [
                        a
                        for a in full_anchors
                        if not any(abs(a - x) <= 1e-9 * max(1.0, abs(a)) for x in existing_inputs)
                    ]
                    if probe_in_full
                    else full_anchors
                )
                if not target_wave_b_anchors:
                    continue
                wave_b_tasks.append(
                    (
                        d_key,
                        probe_in_full,
                        self._safe_fetch_dex_pair_with_reason(
                            c_info,
                            from_token=f_tok,
                            from_decimals=f_dec,
                            to_token=t_tok,
                            to_decimals=t_dec,
                            anchor_inputs=target_wave_b_anchors,
                            side=side,
                        ),
                    )
                )

            if wave_b_tasks:
                wave_b_res = await asyncio.gather(
                    *(t[2] for t in wave_b_tasks),
                    return_exceptions=True,
                )
                for (d_key, merge_existing, _), res in zip(wave_b_tasks, wave_b_res):
                    if isinstance(res, BaseException):
                        continue
                    extra_ladder, extra_reason = res
                    existing = cache.dex_ladders.get(d_key)
                    if extra_ladder is not None:
                        if merge_existing and existing is not None:
                            merged_by_in: dict[float, DexQuoteTier] = {
                                tier.amount_in: tier for tier in existing.tiers
                            }
                            for tier in extra_ladder.tiers:
                                merged_by_in[tier.amount_in] = tier
                            merged_tiers = sorted(
                                merged_by_in.values(), key=lambda tier: tier.amount_in
                            )
                            cache.dex_ladders[d_key] = existing.model_copy(
                                update={"tiers": merged_tiers}
                            )
                        else:
                            cache.dex_ladders[d_key] = extra_ladder
                        cache.dex_ladder_failures.pop(d_key, None)
                    elif extra_reason is not None and (
                        existing is None
                        or extra_reason in ("rate_limited", "circuit_open", "timeout", "transport", "http_5xx")
                    ):
                        cache.dex_ladder_failures[d_key] = extra_reason

        return cache

    @staticmethod
    def _path_hits_unstable_pool(
        path: CandidatePath,
        buy_q: CoarseQuote | None,
        sell_q: CoarseQuote | None,
        coarse_quotes: Sequence[CoarseQuote],
        unstable_pools: set[tuple[str, str, str]],
    ) -> bool:
        """Return True if any DEX_SWAP leg or target DEX quote belongs to an unstable pool."""
        for q in (buy_q, sell_q):
            if q is not None and q.venue_type == "DEX" and q.chain_id:
                if (q.chain_id, q.venue_name.lower(), q.pool_or_pair.lower()) in unstable_pools:
                    return True
        for leg in path.legs:
            if leg.kind != "DEX_SWAP" or not leg.chain_id:
                continue
            venue_low = leg.venue.lower()
            if (leg.chain_id, venue_low, leg.pair_or_route.lower()) in unstable_pools:
                return True
            leg_assets = {leg.in_asset_id, leg.out_asset_id}
            for q in coarse_quotes:
                if (
                    q.venue_type == "DEX"
                    and q.chain_id == leg.chain_id
                    and q.venue_name.lower() == venue_low
                    and q.canonical_id in leg_assets
                    and (
                        leg.pool_liquidity_usd is None
                        or q.liquidity_usd is None
                        or abs(q.liquidity_usd - leg.pool_liquidity_usd) < 1e-6
                    )
                    and (q.chain_id, venue_low, q.pool_or_pair.lower()) in unstable_pools
                ):
                    return True
        return False

    def _resolve_target_quotes_for_path(
        self,
        path: CandidatePath,
        coarse_quotes: Sequence[CoarseQuote],
    ) -> tuple[CoarseQuote | None, CoarseQuote | None, str, str]:
        """Find representative buy/sell CoarseQuotes and venue_keys for target_canonical_id."""
        target_quotes = [q for q in coarse_quotes if q.canonical_id == path.target_canonical_id]
        buy_vkey = path.entry_venue
        sell_vkey = path.exit_venue

        for leg in path.legs:
            if leg.out_asset_id == path.target_canonical_id and leg.kind in ("CEX_SPOT_BUY", "DEX_SWAP"):
                buy_vkey = leg.venue if leg.chain_id is None else f"{leg.venue}:{leg.chain_id}"
                break
        for leg in reversed(path.legs):
            if leg.in_asset_id == path.target_canonical_id and leg.kind in ("CEX_SPOT_SELL", "DEX_SWAP"):
                sell_vkey = leg.venue if leg.chain_id is None else f"{leg.venue}:{leg.chain_id}"
                break

        buy_q = next(
            (q for q in target_quotes if q.venue_key == buy_vkey or f"{q.venue_name}:{q.chain_id}" == buy_vkey),
            None,
        )
        sell_q = next(
            (q for q in target_quotes if q.venue_key == sell_vkey or f"{q.venue_name}:{q.chain_id}" == sell_vkey),
            None,
        )
        if buy_q is None and target_quotes:
            buy_q = min(target_quotes, key=lambda q: q.ask_usd or q.price_usd)
            buy_vkey = buy_q.venue_key
        elif buy_q is not None:
            buy_vkey = buy_q.venue_key

        if sell_q is None and target_quotes:
            sell_q = max(target_quotes, key=lambda q: q.bid_usd or q.price_usd)
            sell_vkey = sell_q.venue_key
        elif sell_q is not None:
            sell_vkey = sell_q.venue_key

        return buy_q, sell_q, buy_vkey, sell_vkey

    async def run_cycle(self, now_ts: datetime | None = None) -> CycleSummary:
        """Execute one complete Stage 0-3 monitoring cycle."""
        cycle_t0 = time.monotonic()
        ts = _ensure_utc(now_ts or self._clock())
        if self._before_cycle_hook is not None:
            self._before_cycle_hook(self._cycle_count, ts)
        self._cycle_count += 1
        self._last_cycle_was_discovery = False
        self._current_cycle_error_count = 0
        self._last_dex_tasks_count = 0
        self._last_dex_quotes_count = 0
        for col in (
            *self.cex_collectors,
            self.dex_screener,
            self.dex_quote,
            self.bridge_collector,
            self.goplus_collector,
        ):
            reset_counters = getattr(col, "reset_cycle_telemetry_counters", None)
            if callable(reset_counters):
                reset_counters()

        t_stage0 = time.monotonic()
        await self.refresh_mappings_if_due(now_ts=ts)
        await self.refresh_incremental_if_due(now_ts=ts)
        stage0_s = round(time.monotonic() - t_stage0, 4)

        thresholds = self.settings.thresholds
        t_stage1 = time.monotonic()
        raw_coarse_quotes = await self._collect_stage1_quotes(ts)
        if (
            (self._mapping_fetcher is None or self._enable_connectivity_guard_in_tests)
            and is_global_network_outage(
                total_quotes=len(raw_coarse_quotes),
                transport_failed_sources=self._last_transport_failed_sources,
                min_failing_sources=self.settings.ops.offline_min_failing_sources,
            )
        ):
            self.reset_all_breakers()
            self._cycle_count -= 1
            self._logger.warning(
                "network_offline_pause_entered",
                failed_sources=self._last_transport_failed_sources,
            )
            return CycleSummary(
                ts=ts,
                coarse_quotes_count=0,
                raw_candidates_count=0,
                verified_records_count=0,
                ai_calls_count=0,
                alerts_dispatched=0,
                offline_paused=True,
            )

        norm_denylist_symbols = {s.strip().upper() for s in thresholds.symbol_denylist if s and s.strip()}
        norm_denylist_cids = {c.strip().lower() for c in thresholds.canonical_id_denylist if c and c.strip()}
        denylisted_filtered_count = sum(
            1
            for q in raw_coarse_quotes
            if q.symbol.strip().upper() in norm_denylist_symbols
            or q.canonical_id.strip().lower() in norm_denylist_cids
        )
        coarse_quotes, noise_filtered = filter_noisy_stage1_quotes(
            raw_coarse_quotes,
            min_sane_price_usd=thresholds.min_sane_price_usd,
            max_dex_cex_price_ratio=thresholds.max_stage1_dex_cex_price_ratio,
            symbol_denylist=thresholds.symbol_denylist,
            canonical_id_denylist=thresholds.canonical_id_denylist,
            pool_denylist=thresholds.pool_denylist,
        )
        unstable_pools: set[tuple[str, str, str]] = set()
        if thresholds.enable_pool_price_stability_guard:
            unstable_pools = self._pool_stability_tracker.record_and_detect_unstable(
                coarse_quotes,
                now_ts=ts,
                window_s=thresholds.pool_stability_window_s,
                reversal_pct=thresholds.pool_stability_reversal_pct,
                exempt_liquidity_usd=thresholds.pool_stability_exempt_liquidity_usd,
            )
        if denylisted_filtered_count > 0:
            self._logger.info(
                "stage1_denylist_filtered",
                denylisted_filtered_count=denylisted_filtered_count,
            )
        await self.sink.enqueue_coarse_quotes(coarse_quotes)
        native_prices = extract_native_prices_from_quotes(coarse_quotes, self.chain_registry)
        await self.gas_oracle.refresh(self.settings.enabled_chains, native_prices)
        stage1_s = round(time.monotonic() - t_stage1, 4)

        t_graph = time.monotonic()
        cex_taker_fees = {c.id: c.taker_fee for c in self.settings.cexs if c.enabled}
        active_hub_ids = select_active_hub_ids(
            coarse_quotes,
            self.mappings,
            core_hub_symbols=thresholds.core_hub_symbols,
            enable_dynamic_hubs=thresholds.enable_dynamic_hubs,
            hub_min_volume_24h_usd=thresholds.hub_min_volume_24h_usd,
            hub_min_dex_liquidity_usd=thresholds.hub_min_dex_liquidity_usd,
            max_dynamic_hubs=thresholds.max_dynamic_hubs,
        )

        venue_transfer_timings: dict[tuple[str, str | None], tuple[int, int]] = {}
        for cex_cfg in self.settings.cexs:
            if cex_cfg.default_withdraw_s is not None or cex_cfg.default_deposit_s is not None:
                wd_s = cex_cfg.default_withdraw_s if cex_cfg.default_withdraw_s is not None else 60
                dp_s = cex_cfg.default_deposit_s if cex_cfg.default_deposit_s is not None else 90
                venue_transfer_timings[(cex_cfg.id, None)] = (wd_s, dp_s)
            if cex_cfg.ccxt_id == "hyperliquid" or cex_cfg.id == "hyperliquid":
                venue_transfer_timings[(cex_cfg.id, "eip155:999")] = (5, 5)

        graph_search_stats: dict[str, Any] = {}
        graph_kwargs: dict[str, Any] = {
            "cex_taker_fees": cex_taker_fees,
            "core_hub_symbols": thresholds.core_hub_symbols,
            "enable_dynamic_hubs": thresholds.enable_dynamic_hubs,
            "hub_min_volume_24h_usd": thresholds.hub_min_volume_24h_usd,
            "hub_min_dex_liquidity_usd": thresholds.hub_min_dex_liquidity_usd,
            "max_dynamic_hubs": thresholds.max_dynamic_hubs,
            "max_transform_hops": thresholds.max_transform_hops,
            "max_total_legs": thresholds.max_total_legs,
            "min_coarse_net_spread_pct": thresholds.multihop_coarse_spread_pct,
            "min_dex_liquidity_usd": thresholds.min_dex_liquidity_usd,
            "min_volume_24h_usd": thresholds.min_volume_24h_usd,
            "max_total_path_duration_s": thresholds.max_total_path_duration_s,
            "max_paths": thresholds.max_stage2_candidates_per_cycle,
            "venue_transfer_timings": venue_transfer_timings,
            "gas_oracle": self.gas_oracle,
            "max_search_seconds": thresholds.max_graph_search_seconds,
            "contract_denylist": thresholds.contract_denylist,
            "max_hub_dex_cex_deviation_pct": thresholds.max_hub_dex_cex_deviation_pct,
            "search_stats": graph_search_stats,
        }
        if len(coarse_quotes) >= self.settings.scheduler.graph_thread_offload_min_quotes:
            candidate_paths = await asyncio.to_thread(
                discover_multihop_paths,
                coarse_quotes,
                self.mappings,
                self.chain_registry,
                **graph_kwargs,
            )
        else:
            candidate_paths = discover_multihop_paths(
                coarse_quotes,
                self.mappings,
                self.chain_registry,
                **graph_kwargs,
            )
        if graph_search_stats.get("truncated"):
            self._logger.warning(
                "graph_search_truncated",
                budget_s=thresholds.max_graph_search_seconds,
                elapsed_s=graph_search_stats.get("elapsed_s"),
                expansions=graph_search_stats.get("expansions"),
                discovered_paths=len(candidate_paths),
            )

        raw_candidates = scan_coarse_candidates(
            coarse_quotes,
            self.mappings,
            min_raw_spread_pct=thresholds.coarse_spread_pct,
            min_dex_liquidity_usd=thresholds.min_dex_liquidity_usd,
            min_volume_24h_usd=thresholds.min_volume_24h_usd,
        )
        covered_pairs = {
            (p.target_canonical_id, p.entry_venue, p.exit_venue) for p in candidate_paths
        }
        for rc in raw_candidates:
            key = (rc.canonical_id, rc.buy_quote.venue_key, rc.sell_quote.venue_key)
            if key not in covered_pairs:
                adapted = self._raw_candidate_to_path(rc)
                if adapted is not None:
                    candidate_paths.append(adapted)
                    covered_pairs.add(key)

        candidate_paths = candidate_paths[: thresholds.max_stage2_candidates_per_cycle]
        graph_s = round(time.monotonic() - t_graph, 4)

        t_prefetch = time.monotonic()
        edge_cache = await self._prefetch_edge_cache(candidate_paths, coarse_quotes, ts)
        resolved_edges = edge_cache.to_resolved_edge_data()
        stage2_prefetch_s = round(time.monotonic() - t_prefetch, 4)

        t_sim = time.monotonic()

        evaluated_items: list[dict[str, Any]] = []
        seen_stage2_keys: set[RouteKey] = set()
        venue_withdraw_caps = {
            c.id: c.hourly_withdraw_cap_usd
            for c in self.settings.cexs
            if c.hourly_withdraw_cap_usd is not None and c.hourly_withdraw_cap_usd > 0.0
        }

        pre_sim_items: list[dict[str, Any]] = []
        for path in candidate_paths:
            withdraw_caps_on_path = [
                venue_withdraw_caps[leg.venue]
                for leg in path.legs
                if leg.kind == "ONCHAIN_WITHDRAW" and leg.venue in venue_withdraw_caps
            ]
            path_withdraw_cap = min(withdraw_caps_on_path) if withdraw_caps_on_path else None
            raw_ladder = sorted({float(u) for u in thresholds.ladder_sizes_usd if float(u) > 0.0})
            eval_ladder = (
                sorted(set(raw_ladder) | {path_withdraw_cap})
                if path_withdraw_cap is not None and raw_ladder and path_withdraw_cap < max(raw_ladder)
                else raw_ladder
            )
            all_sims = simulate_multihop_ladder(
                path,
                resolved_edges,
                ladder_usd=eval_ladder,
                max_single_bridge_seconds=thresholds.max_single_bridge_seconds,
                max_total_path_duration_s=thresholds.max_total_path_duration_s,
                leg_slippage_guard_bps=thresholds.leg_slippage_guard_bps,
            )
            cap_restricted = False
            if path_withdraw_cap is not None:
                unconstrained_cap = compute_capacity_profile(
                    [m.simulation for m in all_sims],
                    min_marginal_spread_pct=thresholds.marginal_capacity_spread_pct,
                )
                multi_sims = [
                    m for m in all_sims if m.simulation.capital_usd <= path_withdraw_cap + 1e-9
                ]
                cap_restricted = (
                    unconstrained_cap.optimal_size_usd > path_withdraw_cap + 1e-9
                    or unconstrained_cap.max_viable_capital_usd > path_withdraw_cap + 1e-9
                )
            else:
                multi_sims = all_sims

            capacity = compute_capacity_profile(
                [m.simulation for m in multi_sims],
                min_marginal_spread_pct=thresholds.marginal_capacity_spread_pct,
            )
            latency_reason = next(
                (
                    m.simulation.infeasible_reason
                    for m in multi_sims
                    if m.simulation.infeasible_reason
                    in ("bridge_latency_exceeded", "path_latency_exceeded")
                ),
                None,
            )
            sim_infeasible_reasons: list[str] = []
            for m in multi_sims:
                reason = m.simulation.infeasible_reason
                if reason and reason not in sim_infeasible_reasons:
                    sim_infeasible_reasons.append(reason)

            feasible_sims = [m for m in multi_sims if m.simulation.feasible]
            best_feasible_sim = (
                max(
                    feasible_sims,
                    key=lambda m: (m.simulation.net_profit_usd, -m.simulation.capital_usd),
                )
                if feasible_sims
                else None
            )
            optimal_sim = next(
                (
                    m
                    for m in multi_sims
                    if capacity.optimal_size_usd > 0.0
                    and abs(m.simulation.capital_usd - capacity.optimal_size_usd) < 1e-6
                    and m.simulation.feasible
                ),
                None,
            )
            if optimal_sim is None:
                optimal_sim = best_feasible_sim
            trial_cap_target = (
                min(thresholds.trial_capital_usd, optimal_sim.simulation.capital_usd)
                if optimal_sim is not None and optimal_sim.simulation.feasible
                else 0.0
            )
            trial_sim = (
                simulate_multihop_path(
                    trial_cap_target,
                    path,
                    resolved_edges,
                    max_single_bridge_seconds=thresholds.max_single_bridge_seconds,
                    max_total_path_duration_s=thresholds.max_total_path_duration_s,
                    leg_slippage_guard_bps=thresholds.leg_slippage_guard_bps,
                )
                if trial_cap_target > 0.0
                else None
            )

            if path_withdraw_cap is not None:
                for sim_obj in (optimal_sim, trial_sim):
                    if sim_obj is None:
                        continue
                    for leg_res in sim_obj.leg_results:
                        if leg_res.kind == "ONCHAIN_WITHDRAW" and leg_res.venue in venue_withdraw_caps:
                            leg_cap = venue_withdraw_caps[leg_res.venue]
                            cap_note = f"hourly_withdraw_cap_usd={leg_cap:.0f}"
                            if cap_note not in leg_res.guard_note:
                                leg_res.guard_note = (
                                    cap_note
                                    if leg_res.guard_note in ("", "ok")
                                    else f"{leg_res.guard_note}; {cap_note}"
                                )

            sim_500 = next(
                (
                    s
                    for s in capacity.simulations
                    if abs(s.capital_usd - 500.0) < 1e-6 and s.feasible
                ),
                None,
            )
            if optimal_sim is not None and (
                sim_500 is None or optimal_sim.simulation.capital_usd < 500.0
            ):
                trigger_spread_pct = optimal_sim.simulation.net_spread_pct
            elif sim_500 is not None:
                trigger_spread_pct = sim_500.net_spread_pct
            elif optimal_sim is not None:
                trigger_spread_pct = optimal_sim.simulation.net_spread_pct
            else:
                trigger_spread_pct = -1.0

            buy_q, sell_q, buy_vkey, sell_vkey = self._resolve_target_quotes_for_path(
                path, coarse_quotes
            )
            pre_sim_items.append(
                {
                    "path": path,
                    "capacity": capacity,
                    "latency_reason": latency_reason,
                    "sim_infeasible_reasons": sim_infeasible_reasons,
                    "optimal_sim": optimal_sim,
                    "trial_sim": trial_sim,
                    "trigger_spread_pct": trigger_spread_pct,
                    "buy_q": buy_q,
                    "sell_q": sell_q,
                    "buy_vkey": buy_vkey,
                    "sell_vkey": sell_vkey,
                    "cap_restricted": cap_restricted,
                }
            )

        batch_list_fn = getattr(self.repo, "query_route_stability_batch_list", None)
        batch_query_fn = getattr(self.repo, "query_route_stability_batch", None)
        batch_routes = [
            (
                item["path"].target_canonical_id,
                item["buy_vkey"],
                item["sell_vkey"],
                item["capacity"].optimal_size_usd,
            )
            for item in pre_sim_items
        ]
        if callable(batch_list_fn):
            stability_list = batch_list_fn(
                batch_routes,
                now_ts=ts,
                coarse_threshold_pct=thresholds.coarse_spread_pct,
                max_cycle_gap_s=thresholds.max_cycle_gap_s,
            )
        elif callable(batch_query_fn):
            stability_by_route = batch_query_fn(
                batch_routes,
                now_ts=ts,
                coarse_threshold_pct=thresholds.coarse_spread_pct,
                max_cycle_gap_s=thresholds.max_cycle_gap_s,
            )
            stability_list = [
                stability_by_route[
                    (
                        item["path"].target_canonical_id,
                        item["buy_vkey"],
                        item["sell_vkey"],
                    )
                ]
                for item in pre_sim_items
            ]
        else:
            stability_list = [
                self.repo.query_route_stability(
                    canonical_id=item["path"].target_canonical_id,
                    buy_venue=item["buy_vkey"],
                    sell_venue=item["sell_vkey"],
                    now_ts=ts,
                    optimal_size_usd=item["capacity"].optimal_size_usd,
                    coarse_threshold_pct=thresholds.coarse_spread_pct,
                    max_cycle_gap_s=thresholds.max_cycle_gap_s,
                )
                for item in pre_sim_items
            ]

        for idx, sim_item in enumerate(pre_sim_items):
            path = sim_item["path"]
            capacity = sim_item["capacity"]
            latency_reason = sim_item["latency_reason"]
            sim_infeasible_reasons = sim_item["sim_infeasible_reasons"]
            optimal_sim = sim_item["optimal_sim"]
            trial_sim = sim_item["trial_sim"]
            trigger_spread_pct = sim_item["trigger_spread_pct"]
            buy_q = sim_item["buy_q"]
            sell_q = sim_item["sell_q"]
            buy_vkey = sim_item["buy_vkey"]
            sell_vkey = sim_item["sell_vkey"]
            cap_restricted = sim_item["cap_restricted"]
            stability = stability_list[idx]

            buy_vol_15m = stability.bilateral_turnover_15m_usd[0]
            sell_vol_15m = stability.bilateral_turnover_15m_usd[1]
            for leg in path.legs:
                if leg.kind == "CEX_SPOT_BUY" and leg.out_asset_id == path.target_canonical_id:
                    buy_vol_15m = edge_cache.cex_vol_15m.get(
                        (leg.venue, leg.pair_or_route), buy_vol_15m
                    )
                if leg.kind == "CEX_SPOT_SELL" and leg.in_asset_id == path.target_canonical_id:
                    sell_vol_15m = edge_cache.cex_vol_15m.get(
                        (leg.venue, leg.pair_or_route), sell_vol_15m
                    )
                if leg.kind == "CEX_SPOT_BUY" and leg.out_asset_id == path.target_canonical_id:
                    c_key = (leg.venue, leg.pair_or_route)
                    if c_key not in edge_cache.cex_vol_15m and buy_vol_15m <= 0.0 and buy_q is not None and buy_q.volume_24h_usd > 0.0:
                        buy_vol_15m = buy_q.volume_24h_usd / 96.0
            low_sell_warn = bool(
                capacity.optimal_size_usd > 0.0 and sell_vol_15m < capacity.optimal_size_usd
            )
            stability = stability.model_copy(
                update={
                    "bilateral_turnover_15m_usd": (buy_vol_15m, sell_vol_15m),
                    "low_sell_turnover_warning": low_sell_warn,
                }
            )

            # Collect SecurityReport on target token contracts along the path
            target_secs: list[SecurityReport] = []
            for leg in path.legs:
                if not leg.chain_id:
                    continue
                if leg.out_asset_id == path.target_canonical_id and leg.out_contract:
                    rep = edge_cache.security_by_contract.get(
                        (leg.chain_id, normalize_contract_address(leg.chain_id, leg.out_contract))
                    )
                    if rep is not None:
                        target_secs.append(rep)
                if leg.in_asset_id == path.target_canonical_id and leg.in_contract:
                    rep = edge_cache.security_by_contract.get(
                        (leg.chain_id, normalize_contract_address(leg.chain_id, leg.in_contract))
                    )
                    if rep is not None:
                        target_secs.append(rep)
            security: SecurityReport | None = None
            for rep in target_secs:
                security = rep if security is None else _merge_security_reports(security, rep)

            # Check wallet verification status across all CEX transfer legs and target mappings
            transfer_legs_verified = all(
                leg.wallet_status_verified
                for leg in path.legs
                if leg.kind in ("ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT")
            )
            cex_target_maps = [
                self._find_cex_mapping(path.target_canonical_id, leg.venue, leg.chain_id)
                for leg in path.legs
                if leg.kind in ("CEX_SPOT_BUY", "CEX_SPOT_SELL", "ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT")
                and (
                    leg.in_asset_id == path.target_canonical_id
                    or leg.out_asset_id == path.target_canonical_id
                )
            ]
            cex_maps_clean = [m for m in cex_target_maps if m is not None]
            wallet_verified = transfer_legs_verified and (
                all(m.wallet_status_verified for m in cex_maps_clean) if cex_maps_clean else True
            )

            buy_px = (
                (buy_q.ask_usd or buy_q.price_usd)
                if buy_q is not None
                else 1.0
            )
            sell_px = (
                (sell_q.bid_usd or sell_q.price_usd)
                if sell_q is not None
                else 1.0
            )
            has_dex_leg = any(leg.kind == "DEX_SWAP" for leg in path.legs)
            dislocation_flags = (
                detect_price_dislocation_suspect(
                    buy_px,
                    sell_px,
                    canonical_id=path.target_canonical_id,
                    wallet_status_verified=wallet_verified,
                    sell_vol_15m_usd=sell_vol_15m,
                    has_dex_leg=has_dex_leg,
                    max_dex_dislocation_ratio=thresholds.max_dex_dislocation_ratio,
                )
                if (buy_q is not None and sell_q is not None)
                else []
            )
            if unstable_pools and self._path_hits_unstable_pool(
                path, buy_q, sell_q, coarse_quotes, unstable_pools
            ):
                if "UNSTABLE_THIN_POOL_QUOTE" not in dislocation_flags:
                    dislocation_flags.append("UNSTABLE_THIN_POOL_QUOTE")

            # Fail-closed Token-2022 / ERC-4626 / tokenized-stock unit parity check
            is_tok_stock = is_tokenized_stock_asset(path.target_canonical_id, path.target_symbol)
            for leg in path.legs:
                if leg.kind in ("ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT") and leg.chain_id:
                    c_addr = leg.in_contract or leg.out_contract
                    asset_id = leg.in_asset_id if leg.kind == "ONCHAIN_WITHDRAW" else leg.out_asset_id
                    if c_addr and asset_id == path.target_canonical_id:
                        p_key = (leg.chain_id, normalize_contract_address(leg.chain_id, c_addr))
                        p_snap = edge_cache.token_parity.get(p_key)
                        c_basis = edge_cache.cex_unit_basis.get((leg.venue.lower(), asset_id), "RAW_TOKEN")
                        for p_flag in detect_parity_dislocation_flags(
                            p_snap, c_basis, is_tokenized_stock=is_tok_stock
                        ):
                            if p_flag not in dislocation_flags:
                                dislocation_flags.append(p_flag)
            if buy_q is not None and sell_q is not None and path.raw_spread_pct > 0.0:
                for q_flag in detect_quote_consistency_discrepancy(
                    buy_px,
                    sell_px,
                    path.raw_spread_pct,
                    max_abs_diff_pct=thresholds.max_ref_vs_sim_gross_spread_diff_pct,
                ):
                    if q_flag not in dislocation_flags:
                        dislocation_flags.append(q_flag)
                # Observation-only numbers: ref spread comes from the target's own venue
                # quotes while the sim spread may be priced through a hub asset, so the
                # diff alone cannot say whether the gate caught a phantom or a real route.
                ref_gross_pct = (sell_px - buy_px) / buy_px
                quote_consistency = {
                    "ref_gross_pct": round(ref_gross_pct, 6),
                    "sim_gross_pct": round(path.raw_spread_pct, 6),
                    "diff_pct": round(abs(path.raw_spread_pct - ref_gross_pct), 6),
                    "threshold_pct": thresholds.max_ref_vs_sim_gross_spread_diff_pct,
                }
            else:
                quote_consistency = None

            dex_liqs = [leg.pool_liquidity_usd for leg in path.legs if leg.pool_liquidity_usd is not None]
            min_dex_liq = min(dex_liqs) if dex_liqs else None
            chain_public_mempool = any(
                (self.chain_registry.get_chain(leg.chain_id).mev_public_mempool)
                for leg in path.legs
                if leg.kind == "DEX_SWAP"
                and leg.chain_id
                and self.chain_registry.get_chain(leg.chain_id) is not None
            )
            est_dur = (
                optimal_sim.estimated_total_duration_s
                if optimal_sim is not None and optimal_sim.estimated_total_duration_s > 0
                else path.estimated_total_duration_s
            )
            max_impact = optimal_sim.max_leg_price_impact_pct if optimal_sim is not None else 0.0
            used_amm_fallback = any(
                lr.guard_note == "amm_reserve_estimate"
                for sim in (optimal_sim, trial_sim)
                if sim is not None
                for lr in sim.leg_results
            )

            score, breakdown, tier, risk_profile, proj_arrival = score_and_classify_candidate(
                path=path,
                capacity=capacity,
                stability=stability,
                security=security,
                trigger_net_spread_pct=trigger_spread_pct,
                wallet_status_verified=wallet_verified,
                estimated_total_duration_s=est_dur,
                max_leg_price_impact_pct=max_impact,
                dex_pool_liquidity_usd=min_dex_liq,
                chain_public_mempool=chain_public_mempool,
                dislocation_flags=dislocation_flags,
                thresholds=thresholds,
                latency_rejected_reason=latency_reason if capacity.optimal_size_usd <= 0.0 else None,
                infeasible_reasons=sim_infeasible_reasons if capacity.optimal_size_usd <= 0.0 else (),
                used_amm_fallback=used_amm_fallback,
            )
            if path.path_signature in edge_cache.wave_a_rejected_signatures and tier in (
                "TIER_A_TRIAL_EXEC",
                "TIER_B_AI_AUDIT_FIRST",
                "WATCHLIST",
            ):
                tier = "REJECTED"
                reasons_with_probe = list(risk_profile.hard_reject_reasons)
                if "wave_a_probe_rejected" not in reasons_with_probe:
                    reasons_with_probe.append("wave_a_probe_rejected")
                risk_profile = risk_profile.model_copy(
                    update={
                        "hard_reject_passed": False,
                        "hard_reject_reasons": reasons_with_probe,
                    }
                )
            if cap_restricted and "VENUE_HOURLY_WITHDRAW_CAP" not in risk_profile.execution_risk_flags:
                risk_profile = risk_profile.model_copy(
                    update={
                        "execution_risk_flags": [
                            *risk_profile.execution_risk_flags,
                            "VENUE_HOURLY_WITHDRAW_CAP",
                        ]
                    }
                )

            if quote_consistency is not None:
                risk_profile = risk_profile.model_copy(
                    update={"quote_consistency": quote_consistency}
                )

            evaluated_items.append(
                {
                    "path": path,
                    "capacity": capacity,
                    "optimal_sim": optimal_sim,
                    "trial_sim": trial_sim,
                    "stability": stability,
                    "security": security,
                    "score": score,
                    "breakdown": breakdown,
                    "tier": tier,
                    "risk_profile": risk_profile,
                    "trigger_spread_pct": trigger_spread_pct,
                    "proj_arrival": proj_arrival,
                    "wallet_verified": wallet_verified,
                    "buy_q": buy_q,
                    "sell_q": sell_q,
                    "buy_vkey": buy_vkey,
                    "sell_vkey": sell_vkey,
                    "sell_vol_15m": sell_vol_15m,
                }
            )

        evaluated_items.sort(
            key=lambda item: (
                -item["score"],
                -item["capacity"].max_single_profit_usd,
            )
        )
        stage2_sim_s = round(time.monotonic() - t_sim, 4)
        t_stage3 = time.monotonic()

        verified_count = 0
        ai_calls_count = 0
        alerts_dispatched = 0
        rendered_cards: list[str] = []
        all_packets: list[ExecutionCandidatePacket] = []

        for idx, item in enumerate(evaluated_items, start=1):
            path: CandidatePath = item["path"]
            capacity = item["capacity"]
            stability = item["stability"]
            security = item["security"]
            tier = item["tier"]
            risk_profile = item["risk_profile"]
            trigger_spread_pct = item["trigger_spread_pct"]
            buy_q = item["buy_q"]
            sell_q = item["sell_q"]
            buy_vkey = item["buy_vkey"]
            sell_vkey = item["sell_vkey"]

            ai_verdict = "SKIPPED"
            ai_diligence = None
            ai_report_json = json.dumps({"source": "scored_handoff", "tier": tier})

            packet = build_execution_candidate_packet(
                ts=ts,
                rank=idx,
                path=path,
                capacity=capacity,
                optimal_sim=item["optimal_sim"],
                trial_sim=item["trial_sim"],
                stability=stability,
                score=item["score"],
                score_breakdown=item["breakdown"],
                handoff_tier=tier,
                risk_profile=risk_profile,
                trigger_net_spread_pct=trigger_spread_pct,
                projected_arrival_spread_pct=item["proj_arrival"],
                wallet_status_verified=item["wallet_verified"],
                ai_verdict="SKIPPED",
                ai_diligence=None,
                thresholds=thresholds,
            )

            if not risk_profile.hard_reject_passed and any(
                f in ("HONEYPOT", "TRANSFER_PAUSABLE", "HIGH_COMBINED_TAX")
                for f in risk_profile.hard_reject_reasons
            ):
                ai_verdict = "TRAP"
                ai_report_json = json.dumps(
                    {
                        "source": "goplus_hard_reject",
                        "flags": risk_profile.hard_reject_reasons,
                    }
                )
                packet = packet.model_copy(update={"ai_verdict": "TRAP"})

            elif (
                tier in ("TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST")
                and ai_calls_count < thresholds.max_ai_candidates_per_cycle
                and buy_q is not None
                and sell_q is not None
            ):
                route_key: RouteKey = (
                    path.target_canonical_id,
                    path.entry_venue,
                    path.exit_venue,
                )
                seen_stage2_keys.add(route_key)
                decision = self.fsm.evaluate_candidate(route_key, trigger_spread_pct, ts)
                if decision.should_invoke_ai:
                    price_trajectory = self.repo.query_recent_price_trajectory(
                        canonical_id=path.target_canonical_id,
                        buy_venue=buy_vkey,
                        sell_venue=sell_vkey,
                        now_ts=ts,
                        window_minutes=15,
                    )
                    raw_for_ai = RawSpreadCandidate(
                        ts=ts,
                        canonical_id=path.target_canonical_id,
                        symbol=path.target_symbol,
                        buy_quote=buy_q,
                        sell_quote=sell_q,
                        route_type=path.route_type,
                        transfer_chain_id=path.legs[0].chain_id,
                        dest_chain_id=path.legs[-1].chain_id,
                        raw_spread_pct=path.raw_spread_pct,
                    )
                    anomaly_cand = AnomalyCandidate(
                        raw_candidate=raw_for_ai,
                        capacity=capacity,
                        stability=stability,
                        security=security,
                        trigger_net_spread_pct=trigger_spread_pct,
                        wallet_status_verified=item["wallet_verified"],
                        price_trajectory=price_trajectory,
                        path_summary=path.path_summary,
                        multihop_legs=packet.legs,
                        risk_profile=risk_profile,
                    )
                    ai_verdict, ai_diligence, ai_report_json = await self.ai_analyst.analyze(
                        anomaly_cand
                    )
                    ai_calls_count += 1
                    fsm_verdict = (
                        ai_verdict
                        if ai_verdict in ("OPPORTUNITY", "TRAP", "UNCERTAIN")
                        else "UNCERTAIN"
                    )
                    self.fsm.record_ai_outcome(route_key, fsm_verdict, trigger_spread_pct, ts)  # type: ignore[arg-type]
                    new_tier = "REJECTED" if ai_verdict == "TRAP" else tier
                    packet = packet.model_copy(
                        update={
                            "ai_verdict": ai_verdict,
                            "ai_diligence": ai_diligence,
                            "handoff_tier": new_tier,
                        }
                    )
                    if self.webhook_notifier.should_notify(ai_verdict):
                        rendered_card = format_telegram_markdown(
                            anomaly_cand, ai_verdict, ai_diligence
                        )
                        rendered_cards.append(rendered_card)
                        outcomes = await self.webhook_notifier.dispatch(
                            anomaly_cand, ai_verdict, ai_diligence, packet=packet
                        )
                        if any(outcomes):
                            alerts_dispatched += 1
                else:
                    ai_report_json = json.dumps(
                        {"source": "fsm_cooldown", "reason": decision.reason}
                    )

            all_packets.append(packet)

            risk_flags = (
                security.risk_flags if security is not None else ["GOPLUS_UNAVAILABLE"]
            )
            if buy_q is not None and sell_q is not None:
                raw_rec = RawSpreadCandidate(
                    ts=ts,
                    canonical_id=path.target_canonical_id,
                    symbol=path.target_symbol,
                    buy_quote=buy_q,
                    sell_quote=sell_q,
                    route_type=path.route_type,
                    raw_spread_pct=path.raw_spread_pct,
                )
                record = self._build_verified_record(
                    ts=ts,
                    candidate=raw_rec,
                    net_spread_500_pct=packet.net_spread_500_pct,
                    optimal_size_usd=capacity.optimal_size_usd,
                    max_single_profit_usd=capacity.max_single_profit_usd,
                    consecutive_duration_min=stability.consecutive_duration_min,
                    decay_slope_10m=stability.decay_slope_10m,
                    sell_venue_vol_15m_usd=item["sell_vol_15m"],
                    goplus_risk_flags=risk_flags,
                    ai_verdict=ai_verdict,
                    ai_report_json=ai_report_json,
                )
                await self.sink.enqueue_verified_anomaly(record)
                verified_count += 1

        self.fsm.mark_missing_resolved(seen_stage2_keys, ts)

        await self.sink.enqueue_candidate_packets(all_packets)

        tier_counts: dict[str, int] = {}
        for pkt in all_packets:
            tier_counts[pkt.handoff_tier] = tier_counts.get(pkt.handoff_tier, 0) + 1

        top_packets = [
            pkt
            for pkt in all_packets
            if pkt.handoff_tier in ("TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST", "WATCHLIST")
        ][:10]

        cycle_duration_s = round(time.monotonic() - cycle_t0, 4)
        edge_hit_rate = round(edge_cache.hit_rate, 4)

        wallet_stats: dict[str, dict[str, Any]] = {}
        for m in self.mappings:
            if m.venue_type != "CEX":
                continue
            venue_cfg = self._cex_cfg_by_id.get(m.venue_name)
            venue_class = venue_cfg.venue_class if venue_cfg is not None else "CEX"
            entry = wallet_stats.setdefault(
                m.venue_name,
                {"verified": 0, "total": 0, "ratio": 0.0, "venue_class": venue_class},
            )
            entry["total"] = int(entry["total"]) + 1
            if m.wallet_status_verified:
                entry["verified"] = int(entry["verified"]) + 1
        for entry in wallet_stats.values():
            total_m = int(entry["total"])
            entry["ratio"] = round(int(entry["verified"]) / total_m, 4) if total_m > 0 else 0.0
        wallet_verified_by_venue = {v: float(s["ratio"]) for v, s in wallet_stats.items()}

        all_cycle_collectors: list[Any] = [
            *self.cex_collectors,
            self.dex_screener,
            self.dex_quote,
            self.bridge_collector,
            self.goplus_collector,
        ]
        collector_429_count = sum(
            int(getattr(col, "cycle_429_count", 0))
            for col in all_cycle_collectors
            if col is not None
        )
        collector_cooldown_count = sum(
            int(getattr(col, "cycle_cooldown_count", 0))
            for col in all_cycle_collectors
            if col is not None
        )
        collector_call_failed_count = sum(
            int(getattr(col, "cycle_call_failed_count", 0))
            for col in all_cycle_collectors
            if col is not None
        )
        rate_limited_edge_count = sum(
            1
            for reason in edge_cache.dex_ladder_failures.values()
            if reason in ("rate_limited", "circuit_open")
        ) + sum(
            1
            for reason in edge_cache.bridge_ladder_failures.values()
            if reason in ("rate_limited", "circuit_open")
        )

        telemetry = CycleTelemetryRecord(
            ts=ts,
            cycle_number=self._cycle_count,
            cycle_duration_s=cycle_duration_s,
            is_discovery_cycle=self._last_cycle_was_discovery,
            coarse_quotes_count=len(coarse_quotes),
            stage1_noise_pools_filtered=noise_filtered,
            stage1_paths_count=len(candidate_paths),
            stage2_evaluated_count=len(evaluated_items),
            edge_cache_hits=edge_cache.hits,
            edge_cache_misses=edge_cache.misses,
            edge_cache_hit_rate=edge_hit_rate,
            tier_a_count=tier_counts.get("TIER_A_TRIAL_EXEC", 0),
            tier_b_count=tier_counts.get("TIER_B_AI_AUDIT_FIRST", 0),
            watchlist_count=tier_counts.get("WATCHLIST", 0),
            quarantined_count=tier_counts.get("QUARANTINED", 0),
            rejected_count=tier_counts.get("REJECTED", 0),
            ai_calls_count=ai_calls_count,
            alerts_dispatched=alerts_dispatched,
            collector_error_count=self._current_cycle_error_count,
            collector_429_count=collector_429_count,
            collector_cooldown_count=collector_cooldown_count,
            collector_call_failed_count=collector_call_failed_count,
            rate_limited_edge_count=rate_limited_edge_count,
            wallet_verified_json=json.dumps(wallet_stats, sort_keys=True),
        )
        await self.sink.enqueue_cycle_telemetry(telemetry)
        stage3_s = round(time.monotonic() - t_stage3, 4)
        other_s = round(
            max(
                0.0,
                cycle_duration_s
                - (stage0_s + stage1_s + graph_s + stage2_prefetch_s + stage2_sim_s + stage3_s),
            ),
            4,
        )
        stage_timings_s = {
            "stage0_s": stage0_s,
            "stage1_s": stage1_s,
            "graph_s": graph_s,
            "stage2_prefetch_s": stage2_prefetch_s,
            "stage2_sim_s": stage2_sim_s,
            "stage3_s": stage3_s,
            "other_s": other_s,
        }
        self._logger.info(
            "cycle_stage_timings",
            cycle=self._cycle_count,
            pruned_dominated_multihop=graph_search_stats.get("pruned_dominated_multihop", 0),
            **stage_timings_s,
        )

        if self.settings.ops.enabled:
            open_breakers: list[str] = []
            for cex_col in self.cex_collectors:
                cb = getattr(cex_col, "circuit_breaker", None)
                if cb is not None and cb.is_open:
                    open_breakers.append(cex_col.cfg.id)
            for name, col in (
                ("dexscreener", self.dex_screener),
                ("dex_quote", self.dex_quote),
                ("lifi_bridge", self.bridge_collector),
                ("goplus", self.goplus_collector),
            ):
                get_parts = getattr(col, "get_open_partitions", None)
                if callable(get_parts):
                    open_breakers.extend(get_parts())
                else:
                    cb = getattr(col, "circuit_breaker", None)
                    if cb is not None and cb.is_open:
                        open_breakers.append(name)

            present_cex_venues = {
                m.venue_name for m in self.mappings if m.venue_type == "CEX"
            }
            enabled_cex_venues = [
                c.id for c in self.settings.cexs if c.enabled and c.venue_class == "CEX"
            ]
            health_events = self.health_monitor.evaluate_cycle(
                ts=ts,
                dex_quotes_count=self._last_dex_quotes_count,
                dex_tasks_count=self._last_dex_tasks_count,
                open_breakers=open_breakers,
                present_cex_venues=present_cex_venues,
                enabled_cex_venues=enabled_cex_venues,
            )
            for event in health_events:
                await self.webhook_notifier.dispatch_system_alert(event)
        health_status = self.health_monitor.status_summary()

        snapshot = HandoffCycleSnapshot(
            cycle_ts=ts,
            cycle_duration_s=cycle_duration_s,
            active_hub_count=len(active_hub_ids),
            total_candidates=len(all_packets),
            tier_counts=tier_counts,
            is_discovery_cycle=self._last_cycle_was_discovery,
            stage1_noise_pools_filtered=noise_filtered,
            edge_cache_hit_rate=edge_hit_rate,
            collector_error_count=self._current_cycle_error_count,
            wallet_verified_by_venue=wallet_verified_by_venue,
            stage_timings_s=stage_timings_s,
            health_status=health_status,
            top_candidates=top_packets,
            all_candidates=all_packets,
        )
        snapshot_path = write_handoff_snapshot(self.sink.base_dir, snapshot)

        return CycleSummary(
            ts=ts,
            coarse_quotes_count=len(coarse_quotes),
            raw_candidates_count=len(candidate_paths),
            verified_records_count=verified_count,
            ai_calls_count=ai_calls_count,
            alerts_dispatched=alerts_dispatched,
            rendered_cards=rendered_cards,
            top_candidates_count=len(top_packets),
            quarantined_count=tier_counts.get("QUARANTINED", 0),
            handoff_snapshot_path=str(snapshot_path),
            top_packets=top_packets,
        )

    async def run_loop(
        self,
        max_cycles: int | None = None,
        max_duration_s: float | None = None,
    ) -> list[CycleSummary]:
        """Run bounded or continuous fault-tolerant monitoring cycles."""
        summaries: list[CycleSummary] = []
        poll_interval = max(0.0, self.settings.scheduler.poll_interval_s)
        deadline = None if max_duration_s is None else time.monotonic() + max(0.0, max_duration_s)

        while max_cycles is None or len(summaries) < max_cycles:
            if deadline is not None and time.monotonic() >= deadline:
                break
            cycle_start = time.monotonic()
            try:
                summary = await self.run_cycle()
                if summary.offline_paused:
                    if max_cycles == 1 and len(summaries) == 0:
                        summaries.append(summary)
                        break
                    await self.connectivity_guard.wait_until_online(stop_deadline_mono=deadline)
                    if not getattr(self.connectivity_guard, "last_wait_recovered", True):
                        self._logger.warning("network_offline_pause_deadline_reached")
                        break
                    self.reset_all_breakers()
                    self._logger.info("network_connectivity_restored")
                    continue
                summaries.append(summary)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._logger.exception("pipeline_cycle_unhandled_error", error=str(exc))
                summaries.append(
                    CycleSummary(
                        ts=_ensure_utc(self._clock()),
                        coarse_quotes_count=0,
                        raw_candidates_count=0,
                        verified_records_count=0,
                        ai_calls_count=0,
                        alerts_dispatched=0,
                    )
                )

            if max_cycles is not None and len(summaries) >= max_cycles:
                break
            if poll_interval > 0.0:
                remaining = max(0.0, poll_interval - (time.monotonic() - cycle_start))
                if deadline is not None:
                    remaining = min(remaining, max(0.0, deadline - time.monotonic()))
                if remaining > 0.0:
                    await asyncio.sleep(remaining)

        return summaries

    async def close(self) -> None:
        """Flush buffered Parquet datasets and close all collector sessions."""
        try:
            await self.sink.flush_all()
        finally:
            collectors = [
                *self.cex_collectors,
                self.dex_screener,
                self.dex_quote,
                self.bridge_collector,
                self.goplus_collector,
                self.gas_oracle,
            ]
            await asyncio.gather(*(c.close() for c in collectors), return_exceptions=True)


class _ReplayExchangeClient:
    """In-memory async CCXT-like exchange replay backed by recorded_market_bundle.json."""

    def __init__(
        self,
        venue_id: str,
        bundle: dict[str, Any],
        get_frame_idx: Callable[[], int],
    ) -> None:
        self.venue_id = venue_id
        self.bundle = bundle
        self.get_frame_idx = get_frame_idx

    async def fetch_currencies(self) -> dict[str, Any]:
        return dict(self.bundle.get("stage0", {}).get("cex_currencies", {}).get(self.venue_id, {}))

    async def load_markets(self) -> dict[str, Any]:
        markets: dict[str, Any] = {}
        venue_syms = self.bundle.get("stage0", {}).get("cex_venue_symbols", {}).get(self.venue_id, {})
        for base, pair_or_list in venue_syms.items():
            pair_list = [pair_or_list] if isinstance(pair_or_list, str) else list(pair_or_list)
            for sym in pair_list:
                if "/" in sym:
                    b, q = sym.split("/", 1)
                    markets[sym] = {"symbol": sym, "base": b, "quote": q, "active": True, "spot": True}
        return markets

    async def fetch_tickers(self) -> dict[str, Any]:
        frames = self.bundle.get("frames", [])
        if not frames:
            return {}
        idx = min(self.get_frame_idx(), len(frames) - 1)
        return dict(frames[idx].get("cex_tickers", {}).get(self.venue_id, {}))

    async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
        books = self.bundle.get("stage2", {}).get("cex_orderbooks", {}).get(self.venue_id, {})
        book = books.get(symbol, {"bids": [], "asks": []})
        return {"bids": list(book.get("bids", []))[:limit], "asks": list(book.get("asks", []))[:limit]}

    async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
        vol_map = self.bundle.get("stage2", {}).get("cex_vol_15m_usd", {}).get(self.venue_id, {})
        vol_usd = float(vol_map.get(symbol, 0.0))
        if vol_usd <= 0.0:
            return []
        frames = self.bundle.get("frames", [])
        idx = min(self.get_frame_idx(), len(frames) - 1) if frames else 0
        ts_str = frames[idx]["ts"] if frames else datetime.now(timezone.utc).isoformat()
        ts_dt = _ensure_utc(datetime.fromisoformat(ts_str))
        # Synthetic single trade inside trailing 15m window matching recorded 15m turnover.
        return [{"timestamp": int(ts_dt.timestamp() * 1000), "cost": vol_usd}]

    async def close(self) -> None:
        return None


class _ReplayAIAnalyst(AIAnalyst):
    """Offline AIAnalyst executing real payload validation against recorded diligence JSON."""

    def __init__(self, config: Any, diligence_payload: dict[str, Any]) -> None:
        super().__init__(config=config.model_copy(update={"enabled": True, "api_key": "dry-run"}))
        self._diligence_json = json.dumps(diligence_payload)

    async def _call_openai_compatible(
        self,
        client: httpx.AsyncClient,
        user_payload: dict[str, Any],
    ) -> str:
        return self._diligence_json


class FixturePipelineFactory:
    """Constructs an offline deterministic MonitorPipeline from recorded_market_bundle.json."""

    @staticmethod
    def build(
        *,
        settings: AppSettings,
        bundle_path: Path | None = None,
        repo_root: Path | None = None,
    ) -> MonitorPipeline:
        root = repo_root or Path(__file__).resolve().parents[2]
        resolved_bundle = bundle_path or (root / "tests" / "fixtures" / "recorded_market_bundle.json")
        bundle = json.loads(resolved_bundle.read_text(encoding="utf-8"))

        registry_path = Path(settings.scheduler.chain_registry_path)
        if not registry_path.is_absolute():
            registry_path = root / registry_path
        chain_registry = ChainRegistry.from_yaml(registry_path)

        frames: list[dict[str, Any]] = bundle.get("frames", [])
        base_ts = (
            _ensure_utc(datetime.fromisoformat(frames[0]["ts"]))
            if frames
            else datetime.now(timezone.utc)
        )
        replay_state = {"frame_idx": 0, "next_clock_idx": 0}

        def _clock() -> datetime:
            idx = replay_state["next_clock_idx"]
            if idx < len(frames):
                return _ensure_utc(datetime.fromisoformat(frames[idx]["ts"]))
            last_ts = _ensure_utc(datetime.fromisoformat(frames[-1]["ts"]))
            return last_ts + timedelta(minutes=(idx - len(frames) + 1))

        def _before_cycle(cycle_idx: int, _now_ts: datetime) -> None:
            replay_state["frame_idx"] = cycle_idx
            replay_state["next_clock_idx"] = cycle_idx + 1

        def _get_frame_idx() -> int:
            return replay_state["frame_idx"]

        # Build offline mapping fetcher from recorded Stage 0 payload.
        async def _offline_mapping_fetcher() -> list[VenueAssetMapping]:
            stage0 = bundle.get("stage0", {})
            cex_networks: list[RawCEXCurrencyNetwork] = []
            for venue_id, currencies_payload in stage0.get("cex_currencies", {}).items():
                cex_networks.extend(
                    parse_ccxt_currencies(venue_id, currencies_payload, chain_registry)
                )

            cg_coins = [
                RawCoinGeckoCoin.model_validate(item) for item in stage0.get("cg_coins", [])
            ]
            cg_tickers = [
                RawCoinGeckoExchangeTicker.model_validate(item)
                for item in stage0.get("cg_exchange_tickers", [])
            ]

            lifi_tokens: list[RawLifiToken] = []
            lifi_to_caip2 = {
                str(info.lifi_chain_id): cid for cid, info in chain_registry.chains.items()
            }
            for raw_chain_key, tok_list in stage0.get("lifi_tokens", {}).items():
                cid = lifi_to_caip2.get(str(raw_chain_key)) or chain_registry.normalize_chain(
                    str(raw_chain_key)
                )
                if cid is None:
                    continue
                for tok in tok_list:
                    lifi_tokens.append(
                        RawLifiToken(
                            chain_id=cid,
                            address=normalize_contract_address(cid, tok["address"]),
                            symbol=tok["symbol"],
                            decimals=int(tok.get("decimals", 18)),
                            name=tok.get("name", ""),
                        )
                    )

            builder = AssetMappingBuilder(
                chain_registry=chain_registry,
                enabled_chains=settings.enabled_chains,
            )
            built = builder.build_mappings(
                cex_networks=cex_networks,
                cg_coins=cg_coins,
                lifi_tokens=lifi_tokens,
                cg_exchange_tickers=cg_tickers,
            )
            return _expand_cex_mapping_symbols(built, stage0.get("cex_venue_symbols"))

        # DexScreener MockTransport
        def _dexscreener_handler(request: httpx.Request) -> httpx.Response:
            parts = request.url.path.strip("/").split("/")
            dex_chain = parts[2] if len(parts) >= 4 else ""
            wanted_raw = parts[3].split(",") if len(parts) >= 4 else []
            wanted = {w.lower() for w in wanted_raw}
            idx = min(replay_state["frame_idx"], max(0, len(frames) - 1))
            pairs = frames[idx].get("dexscreener_pairs", {}).get(dex_chain, []) if frames else []
            filtered = [
                p
                for p in pairs
                if str((p.get("baseToken") or {}).get("address", "")).lower() in wanted
            ]
            return httpx.Response(200, json=filtered)

        # DexQuote & LI.FI MockTransport
        sell_rates = bundle.get("stage2", {}).get("dex_sell_rates", {})
        sell_rates_ci = {k.lower(): (k, v) for k, v in sell_rates.items()}
        pair_rates = bundle.get("stage2", {}).get("dex_pair_rates", {})
        pair_rates_ci = {k.lower(): v for k, v in pair_rates.items()}
        bridge_quotes = bundle.get("stage2", {}).get("bridge_quotes", {})
        bridge_quotes_ci = {k.lower(): v for k, v in bridge_quotes.items()}
        lifi_to_chain = {str(info.lifi_chain_id): info for info in chain_registry.chains.values()}
        token_decimals_map: dict[str, int] = {}
        for info in chain_registry.chains.values():
            token_decimals_map[info.quote_token.address.lower()] = info.quote_token.decimals
            for htok in info.hub_tokens.values():
                token_decimals_map[htok.address.lower()] = htok.decimals
        for tok_list in bundle.get("stage0", {}).get("lifi_tokens", {}).values():
            for tok in tok_list:
                token_decimals_map[str(tok["address"]).lower()] = int(tok.get("decimals", 18))

        def _dex_quote_handler(request: httpx.Request) -> httpx.Response:
            if request.url.host == "aggregator-api.kyberswap.com":
                return httpx.Response(404, json={"error": "offline_fixture_skip_kyber"})
            params = request.url.params
            if request.url.host in {"lite-api.jup.ag", "quote-api.jup.ag"}:
                in_mint = params.get("inputMint", "")
                out_mint = params.get("outputMint", "")
                amount_raw = int(params.get("amount", "0"))
                pair_entry = pair_rates_ci.get(f"solana:mainnet:{in_mint}->{out_mint}".lower())
                if pair_entry is not None:
                    in_dec = token_decimals_map.get(in_mint.lower(), 9)
                    out_dec = token_decimals_map.get(out_mint.lower(), 9)
                    tokens_in = amount_raw / (10**in_dec)
                    tokens_out = tokens_in * float(pair_entry["effective_rate"])
                    out_raw = int(round(tokens_out * (10**out_dec)))
                    return httpx.Response(
                        200,
                        json={
                            "outAmount": str(out_raw),
                            "prioritizationFeeUsd": float(pair_entry.get("gas_cost_usd", 0.05)),
                        },
                    )
                rate_entry = sell_rates.get(in_mint)
                if not rate_entry:
                    return httpx.Response(404, json={"error": "no_route"})
                in_dec = token_decimals_map.get(in_mint.lower(), 6)
                out_dec = chain_registry.chains["solana:mainnet"].quote_token.decimals
                tokens_in = amount_raw / (10**in_dec)
                usd_out = tokens_in * float(rate_entry["effective_price_usd"])
                out_raw = int(round(usd_out * (10**out_dec)))
                return httpx.Response(
                    200,
                    json={
                        "outAmount": str(out_raw),
                        "prioritizationFeeUsd": float(rate_entry.get("gas_cost_usd", 0.05)),
                    },
                )

            # LI.FI same-chain EVM quote
            from_chain = params.get("fromChain", "")
            from_tok = params.get("fromToken", "").lower()
            to_tok = params.get("toToken", "").lower()
            amount_raw = int(params.get("fromAmount", "0"))
            chain_info = lifi_to_chain.get(str(from_chain))
            if chain_info is not None:
                pair_entry = pair_rates_ci.get(f"{chain_info.chain_id}:{from_tok}->{to_tok}".lower())
                if pair_entry is not None:
                    in_dec = token_decimals_map.get(from_tok, 18)
                    out_dec = token_decimals_map.get(to_tok, 18)
                    tokens_in = amount_raw / (10**in_dec)
                    tokens_out = tokens_in * float(pair_entry["effective_rate"])
                    out_raw = int(round(tokens_out * (10**out_dec)))
                    return httpx.Response(
                        200,
                        json={
                            "estimate": {
                                "toAmount": str(out_raw),
                                "gasCosts": [{"amountUSD": float(pair_entry.get("gas_cost_usd", 0.25))}],
                            }
                        },
                    )
            matched = sell_rates_ci.get(from_tok)
            if matched is None or chain_info is None:
                return httpx.Response(404, json={"error": "no_quote"})
            _, rate_entry = matched
            in_dec = token_decimals_map.get(from_tok, 18)
            out_dec = chain_info.quote_token.decimals
            tokens_in = amount_raw / (10**in_dec)
            usd_out = tokens_in * float(rate_entry["effective_price_usd"])
            out_raw = int(round(usd_out * (10**out_dec)))
            return httpx.Response(
                200,
                json={
                    "estimate": {
                        "toAmount": str(out_raw),
                        "gasCosts": [{"amountUSD": float(rate_entry.get("gas_cost_usd", 0.35))}],
                    }
                },
            )

        def _bridge_handler(request: httpx.Request) -> httpx.Response:
            params = request.url.params
            from_chain = params.get("fromChain", "")
            to_chain = params.get("toChain", "")
            from_tok = params.get("fromToken", "").lower()
            to_tok = params.get("toToken", "").lower()
            amount_raw = int(params.get("fromAmount", "0"))
            entry = bridge_quotes_ci.get(
                f"{from_chain}->{to_chain}:{from_tok}->{to_tok}".lower()
            ) or bridge_quotes_ci.get(f"{from_chain}->{to_chain}".lower())
            if entry is None:
                return httpx.Response(404, json={"error": "no_bridge_in_fixture"})
            in_dec = token_decimals_map.get(from_tok, 18)
            out_dec = token_decimals_map.get(to_tok, 18)
            tokens_in = amount_raw / (10**in_dec)
            out_raw = int(round(tokens_in * float(entry.get("rate", 1.0)) * (10**out_dec)))
            return httpx.Response(
                200,
                json={
                    "estimate": {
                        "toAmount": str(out_raw),
                        "executionDuration": int(entry.get("estimated_seconds", 120)),
                        "feeCosts": [{"amountUSD": float(entry.get("bridge_fee_usd", 0.0))}],
                        "gasCosts": [{"amountUSD": float(entry.get("gas_cost_usd", 0.0))}],
                    }
                },
            )

        goplus_data = bundle.get("stage2", {}).get("goplus", {})
        goplus_chain_lookup = {
            info.goplus_chain_id: cid for cid, info in chain_registry.chains.items()
        }

        def _goplus_handler(request: httpx.Request) -> httpx.Response:
            addr = request.url.params.get("contract_addresses", "")
            if "/solana/" in request.url.path:
                caip2 = "solana:mainnet"
            else:
                gp_id = request.url.path.rstrip("/").split("/")[-1]
                caip2 = goplus_chain_lookup.get(gp_id, gp_id)
            chain_entries = goplus_data.get(caip2, {})
            entry = chain_entries.get(addr) or chain_entries.get(addr.lower())
            if entry is None:
                return httpx.Response(200, json={"result": {}})
            return httpx.Response(200, json={"result": {addr: entry}})

        bundle_cex_ids = set(bundle.get("stage0", {}).get("cex_currencies", {}).keys())
        updated_cexs = [
            cex_cfg.model_copy(update={"enabled": True})
            if (cex_cfg.enabled or cex_cfg.id in bundle_cex_ids)
            else cex_cfg
            for cex_cfg in settings.cexs
        ]
        effective_settings = settings.model_copy(update={"cexs": updated_cexs})

        cex_collectors = [
            CEXCollector(
                cfg=cex_cfg,
                wallet_refresh_s=effective_settings.scheduler.wallet_refresh_s,
                exchange_client=_ReplayExchangeClient(cex_cfg.id, bundle, _get_frame_idx),
                chain_registry=chain_registry,
                max_retries=0,
                retry_wait_min_s=0.0,
                retry_wait_max_s=0.0,
            )
            for cex_cfg in effective_settings.cexs
            if cex_cfg.enabled
        ]

        dex_screener = DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dexscreener_handler)),
            owns_client=True,
            max_retries=0,
        )
        dex_quote = DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_quote_handler)),
            owns_client=True,
            max_retries=0,
            failure_threshold=1000,
        )
        bridge_collector = LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_bridge_handler)),
            owns_client=True,
            max_retries=0,
            failure_threshold=1000,
        )
        goplus_collector = GoPlusSecurityCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_goplus_handler)),
            owns_client=True,
            max_retries=0,
            max_combined_tax_threshold=settings.thresholds.max_combined_tax,
        )

        data_dir = Path(settings.storage.data_dir)
        if not data_dir.is_absolute() and repo_root is not None:
            data_dir = repo_root / data_dir
        sink = BufferedParquetSink(
            base_dir=data_dir,
            max_rows=settings.storage.max_buffer_rows,
            flush_interval_s=settings.storage.flush_interval_s,
        )
        repo = DuckDBRepository(base_dir=data_dir, sink=sink)
        fsm = AnomalyFSM(
            cooldown_minutes=settings.fsm.cooldown_minutes,
            uncertain_cooldown_minutes=settings.fsm.uncertain_cooldown_minutes,
            spread_jump_threshold=settings.fsm.spread_jump_threshold,
            resolve_after_minutes=settings.fsm.resolve_after_minutes,
        )
        diligence_payload = bundle.get("stage3", {}).get("default_diligence", {})
        ai_analyst = _ReplayAIAnalyst(settings.llm, diligence_payload)
        # Keep dry-run offline by stripping real webhook credentials.
        dry_webhook_cfg = WebhookConfig(
            alert_on_traps=settings.webhook.alert_on_traps,
            alert_on_uncertain=settings.webhook.alert_on_uncertain,
        )
        webhook_notifier = WebhookNotifier(config=dry_webhook_cfg)

        _ = base_ts
        return MonitorPipeline(
            settings=effective_settings,
            chain_registry=chain_registry,
            cex_collectors=cex_collectors,
            dex_screener=dex_screener,
            dex_quote=dex_quote,
            bridge_collector=bridge_collector,
            goplus_collector=goplus_collector,
            sink=sink,
            repo=repo,
            fsm=fsm,
            ai_analyst=ai_analyst,
            webhook_notifier=webhook_notifier,
            mapping_fetcher=_offline_mapping_fetcher,
            clock=_clock,
            before_cycle_hook=_before_cycle,
        )
