from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx

from arb_monitor.collectors import (
    CEXCollector,
    DexQuoteCollector,
    DexScreenerCollector,
    GoPlusSecurityCollector,
    LifiBridgeCollector,
)
from arb_monitor.config import AppSettings, CEXVenueConfig, LLMConfig, WebhookConfig
from arb_monitor.ai import AIAnalyst
from arb_monitor.main import configure_event_loop_policy
from arb_monitor.mapping import ChainRegistry, fetch_coingecko_exchange_tickers
from arb_monitor.models import VenueAssetMapping
from arb_monitor.notifier import WebhookNotifier
from arb_monitor.pipeline import FixturePipelineFactory, MonitorPipeline
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
FIXTURE_BUNDLE_PATH = REPO_ROOT / "tests" / "fixtures" / "recorded_market_bundle.json"


def test_windows_event_loop_policy_and_per_cex_proxy_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform == "win32" and hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
        monkeypatch.setattr(asyncio, "get_event_loop_policy", lambda: asyncio.WindowsProactorEventLoopPolicy())
        set_calls: list[Any] = []
        monkeypatch.setattr(asyncio, "set_event_loop_policy", lambda p: set_calls.append(p))
        configure_event_loop_policy()
        assert len(set_calls) == 1
        assert isinstance(set_calls[0], asyncio.WindowsSelectorEventLoopPolicy)

    settings = AppSettings(
        cexs=[
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True),
            CEXVenueConfig(id="okx", ccxt_id="okx", enabled=True),
            CEXVenueConfig(id="gate", ccxt_id="gateio", enabled=True, proxy="http://127.0.0.1:9999"),
        ],
        enabled_chains=["eip155:8453"],
        proxies={"default": "http://127.0.0.1:8080", "binance": "http://127.0.0.1:7897"},
    )
    settings.scheduler.chain_registry_path = str(REPO_ROOT / "config" / "chain_registry.yaml")
    settings.storage.data_dir = str(tmp_path)

    pipeline = MonitorPipeline.from_settings(settings, repo_root=REPO_ROOT)
    by_id = {c.cfg.id: c.cfg.proxy for c in pipeline.cex_collectors}
    assert by_id == {
        "binance": "http://127.0.0.1:7897",
        "okx": "http://127.0.0.1:8080",
        "gate": "http://127.0.0.1:9999",
    }
    asyncio.run(pipeline.close())


@pytest.mark.asyncio
async def test_two_tier_dex_whitelist_pruning_rediscovery_and_outage_fallback(
    tmp_path: Path,
) -> None:
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=["eip155:8453", "eip155:42161"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.min_dex_liquidity_usd = 10_000.0
    settings.thresholds.min_volume_24h_usd = 20_000.0
    settings.scheduler.dex_whitelist_mode = "active"
    settings.scheduler.dex_whitelist_refresh_minutes = 30.0
    settings.scheduler.dex_whitelist_hysteresis_ratio = 0.5

    addr_cex_liquid = "0x1111111111111111111111111111111111111111"
    addr_cex_dead = "0x2222222222222222222222222222222222222222"
    addr_cross_base = "0x3333333333333333333333333333333333333333"
    addr_cross_arb = "0x4444444444444444444444444444444444444444"
    addr_single_only = "0x5555555555555555555555555555555555555555"

    class _DummyExchange:
        async def fetch_tickers(self) -> dict[str, Any]:
            return {}

        async def close(self) -> None:
            return None

    requested_batches: list[list[str]] = []
    mode = {"outage": False}

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        addrs = request.url.path.rsplit("/", 1)[-1].split(",")
        requested_batches.append(addrs)
        if mode["outage"]:
            return httpx.Response(200, json=[])
        pairs: list[dict[str, Any]] = []
        for a in addrs:
            if a == addr_cex_liquid:
                pairs.append(
                    {
                        "chainId": "base",
                        "dexId": "aerodrome",
                        "pairAddress": "0xpool1",
                        "baseToken": {"address": a, "symbol": "LIQ"},
                        "priceUsd": "1.0",
                        "liquidity": {"usd": 6000.0},  # passes 0.5 * 10_000 = 5_000 hysteresis
                        "volume": {"h24": 12_000.0},   # passes 0.5 * 20_000 = 10_000 hysteresis
                    }
                )
            elif a == addr_cex_dead:
                pairs.append(
                    {
                        "chainId": "base",
                        "dexId": "aerodrome",
                        "pairAddress": "0xpool2",
                        "baseToken": {"address": a, "symbol": "DEAD"},
                        "priceUsd": "1.0",
                        "liquidity": {"usd": 100.0},
                        "volume": {"h24": 200.0},
                    }
                )
            elif a == addr_cross_base:
                # Only base has liquidity; arbitrum leg has no pool -> cannot form crosschain route
                pairs.append(
                    {
                        "chainId": "base",
                        "dexId": "aerodrome",
                        "pairAddress": "0xpool3",
                        "baseToken": {"address": a, "symbol": "CROSS"},
                        "priceUsd": "1.0",
                        "liquidity": {"usd": 50_000.0},
                        "volume": {"h24": 50_000.0},
                    }
                )
        return httpx.Response(200, json=pairs)

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[CEXCollector(settings.cexs[0], exchange_client=_DummyExchange(), max_retries=0)],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
            owns_client=True,
            max_retries=0,
        ),
        dex_quote=DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
        ),
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"result": {}}))),
            owns_client=True,
        ),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
    )

    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="cex-liq",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="LIQ/USDT",
            base_symbol="LIQ",
            chain_id="eip155:8453",
            contract_address=addr_cex_liquid,
        ),
        VenueAssetMapping(
            canonical_id="cex-liq",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="LIQ",
            base_symbol="LIQ",
            chain_id="eip155:8453",
            contract_address=addr_cex_liquid,
        ),
        VenueAssetMapping(
            canonical_id="cex-dead",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="DEAD/USDT",
            base_symbol="DEAD",
            chain_id="eip155:8453",
            contract_address=addr_cex_dead,
        ),
        VenueAssetMapping(
            canonical_id="cex-dead",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="DEAD",
            base_symbol="DEAD",
            chain_id="eip155:8453",
            contract_address=addr_cex_dead,
        ),
        VenueAssetMapping(
            canonical_id="cross-only",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="CROSS",
            base_symbol="CROSS",
            chain_id="eip155:8453",
            contract_address=addr_cross_base,
        ),
        VenueAssetMapping(
            canonical_id="cross-only",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="CROSS",
            base_symbol="CROSS",
            chain_id="eip155:42161",
            contract_address=addr_cross_arb,
        ),
        VenueAssetMapping(
            canonical_id="single-chain-only",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="SINGLE",
            base_symbol="SINGLE",
            chain_id="eip155:8453",
            contract_address=addr_single_only,
        ),
    ]

    t0 = datetime(2026, 11, 26, 12, 0, tzinfo=timezone.utc)
    # Discovery pass: outage returns 0 DEX quotes -> must NOT lock active whitelist to empty
    mode["outage"] = True
    pipeline._current_cycle_error_count = 0
    await pipeline._collect_stage1_quotes(t0)
    assert pipeline._dex_active_whitelist is None
    # A total DEX outage must surface on the M1 gate metric. DexScreener returns an empty batch
    # instead of raising, so without this counter the 2026-11-28 run reported 0 collector errors
    # across 240 consecutive zero-path cycles.
    assert pipeline._current_cycle_error_count == 1
    pipeline._current_cycle_error_count = 0

    # Successful discovery pass: queries all 4 reachable tokens (excludes single-chain-only)
    mode["outage"] = False
    requested_batches.clear()
    await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=1))
    queried_discovery = {a for batch in requested_batches for a in batch}
    assert queried_discovery == {addr_cex_liquid, addr_cex_dead, addr_cross_base, addr_cross_arb}
    assert addr_single_only not in queried_discovery
    assert pipeline._dex_active_whitelist == {("eip155:8453", addr_cex_liquid)}

    # Fast cycle within 30m: polls ONLY addr_cex_liquid
    requested_batches.clear()
    await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=5))
    queried_fast = {a for batch in requested_batches for a in batch}
    assert queried_fast == {addr_cex_liquid}

    # After 30m refresh interval: runs full reachable discovery again
    requested_batches.clear()
    await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=32))
    queried_refresh = {a for batch in requested_batches for a in batch}
    assert queried_refresh == {addr_cex_liquid, addr_cex_dead, addr_cross_base, addr_cross_arb}

    await pipeline.close()


@pytest.mark.asyncio
async def test_dry_run_fixture_advances_frames_in_exact_order(tmp_path: Path) -> None:
    settings = AppSettings.from_yaml(REPO_ROOT / "config" / "settings.example.yaml")
    settings.storage.data_dir = str(tmp_path)
    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=FIXTURE_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )
    summaries = [await pipeline.run_cycle() for _ in range(3)]
    await pipeline.close()

    assert [s.ts for s in summaries] == [
        datetime(2026, 11, 26, 11, 58, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 26, 11, 59, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 26, 12, 0, 0, tzinfo=timezone.utc),
    ]
    assert [s.ai_calls_count for s in summaries] == [0, 1, 0]


@pytest.mark.asyncio
async def test_coingecko_exchange_tickers_retries_429() -> None:
    calls = {"count": 0}
    with respx.mock(assert_all_called=True) as mock:
        def _handler(request: httpx.Request) -> httpx.Response:
            calls["count"] += 1
            if calls["count"] == 1:
                return httpx.Response(429, headers={"Retry-After": "0.2"})
            return httpx.Response(
                200,
                json={"tickers": [{"base": "ARB", "target": "USDT", "coin_id": "arbitrum"}]},
            )

        mock.get("https://api.coingecko.com/api/v3/exchanges/binance/tickers").mock(
            side_effect=_handler
        )
        async with httpx.AsyncClient() as client:
            res = await fetch_coingecko_exchange_tickers(
                client, venue_name="binance", cg_exchange_id="binance", max_pages=1
            )
    assert calls["count"] == 2
    assert len(res) == 1
    assert res[0].coin_id == "arbitrum"


@pytest.mark.asyncio
async def test_missing_cex_venue_forces_a_bounded_mapping_retry(tmp_path: Path) -> None:
    """A CoinGecko 429 that drops a venue must not stay invisible for the whole 24h mapping TTL."""
    settings = AppSettings(
        cexs=[
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True),
            CEXVenueConfig(id="gate", ccxt_id="gateio", enabled=True),
        ],
        enabled_chains=["eip155:8453"],
    )
    settings.storage.data_dir = str(tmp_path)
    sink = BufferedParquetSink(base_dir=tmp_path)
    builds: list[int] = []

    async def _fetcher() -> list[VenueAssetMapping]:
        builds.append(1)
        return [
            VenueAssetMapping(
                canonical_id="only-binance",
                venue_type="CEX",
                venue_name="binance",
                venue_symbol="ONLY/USDT",
                base_symbol="ONLY",
                chain_id="eip155:8453",
                contract_address="0x1111111111111111111111111111111111111111",
            )
        ]

    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[],
        dex_screener=None,  # type: ignore[arg-type]
        dex_quote=None,  # type: ignore[arg-type]
        bridge_collector=None,  # type: ignore[arg-type]
        goplus_collector=None,  # type: ignore[arg-type]
        sink=sink,
        repo=DuckDBRepository(base_dir=tmp_path, sink=sink),
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=_fetcher,
    )

    t0 = datetime(2026, 11, 28, 6, 0, tzinfo=timezone.utc)
    pipeline._current_cycle_error_count = 0
    await pipeline.refresh_mappings_if_due(t0)
    assert len(builds) == 1
    assert pipeline._current_cycle_error_count == 1
    assert pipeline._mapping_retry_after == t0 + timedelta(minutes=15)

    # Inside the 15-minute backoff the cached mapping is reused (no rebuild storm).
    await pipeline.refresh_mappings_if_due(t0 + timedelta(minutes=5))
    assert len(builds) == 1

    # After the backoff the rebuild is retried instead of waiting for the 24h TTL.
    await pipeline.refresh_mappings_if_due(t0 + timedelta(minutes=16))
    assert len(builds) == 2
