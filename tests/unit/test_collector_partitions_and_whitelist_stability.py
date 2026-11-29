from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.ai import AIAnalyst
from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.collectors.dex_screener import DexScreenerCollector
from arb_monitor.collectors.security_goplus import GoPlusSecurityCollector
from arb_monitor.collectors.bridge_lifi import LifiBridgeCollector
from arb_monitor.config import (
    AppSettings,
    CEXVenueConfig,
    LLMConfig,
    OpsHealthConfig,
    WebhookConfig,
)
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.notifier import WebhookNotifier
from arb_monitor.ops.health import HealthMonitor
from arb_monitor.pipeline import MonitorPipeline
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


@pytest.mark.asyncio
async def test_http_400_and_404_do_not_trip_circuit_breaker_while_429_and_503_do() -> None:
    statuses = [404] * 5 + [400] * 5 + [503] * 3

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(statuses.pop(0), json={"error": "test"})

    collector = AbstractBaseCollector(
        name="test_col",
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=3,
        recovery_timeout_s=60.0,
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
    )
    try:
        for _ in range(10):
            res = await collector._get_json("op_4xx", "https://example.invalid/test")
            assert res is None
            assert collector.circuit_breaker.is_open is False
            assert collector.last_error_was_transport is False

        for _ in range(3):
            res = await collector._get_json("op_503", "https://example.invalid/test")
            assert res is None

        assert collector.circuit_breaker.is_open is True
        assert collector.get_open_partitions() == ["test_col"]

        collector.reset_breakers()
        assert collector.circuit_breaker.is_open is False
        assert collector.get_open_partitions() == []

        # 429 also trips breaker when threshold reached
        statuses.extend([429, 429, 429])
        for _ in range(3):
            await collector._get_json("op_429", "https://example.invalid/test")
        assert collector.circuit_breaker.is_open is True
    finally:
        await collector.close()


@pytest.mark.asyncio
async def test_dexscreener_per_chain_breaker_isolates_failing_chain() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        if "/bsc/" in request.url.path:
            return httpx.Response(503, json={"error": "bsc down"})
        if "/solana/" in request.url.path:
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "solana",
                        "dexId": "raydium",
                        "pairAddress": "pool_sol_1",
                        "baseToken": {
                            "address": "So11111111111111111111111111111111111111112",
                            "symbol": "SOL",
                        },
                        "priceUsd": "150.0",
                        "liquidity": {"usd": 500_000.0},
                        "volume": {"h24": 1_000_000.0, "m5": 5_000.0},
                    }
                ],
            )
        return httpx.Response(200, json=[])

    dex_screener = DexScreenerCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=3,
        recovery_timeout_s=60.0,
    )
    try:
        bsc_chain = CHAIN_REGISTRY.get_chain("eip155:56")
        sol_chain = CHAIN_REGISTRY.get_chain("solana:mainnet")
        assert bsc_chain is not None and sol_chain is not None

        bsc_mapping = [
            VenueAssetMapping(
                canonical_id="tok-bsc",
                venue_type="DEX",
                venue_name="onchain",
                venue_symbol="TKN",
                base_symbol="TKN",
                chain_id="eip155:56",
                contract_address="0x1111111111111111111111111111111111111111",
            )
        ]
        sol_mapping = [
            VenueAssetMapping(
                canonical_id="solana",
                venue_type="DEX",
                venue_name="onchain",
                venue_symbol="SOL",
                base_symbol="SOL",
                chain_id="solana:mainnet",
                contract_address="So11111111111111111111111111111111111111112",
            )
        ]

        for _ in range(3):
            res = await dex_screener.fetch_pool_quotes(bsc_chain, bsc_mapping)
            assert res == []

        assert dex_screener.get_open_partitions() == ["dexscreener:eip155:56"]

        sol_quotes = await dex_screener.fetch_pool_quotes(sol_chain, sol_mapping)
        assert len(sol_quotes) == 1
        assert sol_quotes[0].chain_id == "solana:mainnet"
    finally:
        await dex_screener.close()

    monitor = HealthMonitor(OpsHealthConfig())
    events = monitor.evaluate_cycle(
        ts=datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc),
        dex_quotes_count=1,
        dex_tasks_count=2,
        open_breakers=["dexscreener:eip155:56"],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance"],
    )
    assert len(events) == 1
    assert events[0].code == "COLLECTOR_CIRCUIT_OPEN:dexscreener:eip155:56"
    assert events[0].severity == "CRITICAL"


@pytest.mark.asyncio
async def test_incremental_sync_remembers_unmapped_cex_bases_without_wiping_whitelist(
    tmp_path: Path,
) -> None:
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=["eip155:8453"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.incremental_mapping_refresh_s = 300.0

    markets_state: dict[str, dict[str, Any]] = {
        "MAPPED/USDT": {"base": "MAPPED", "quote": "USDT", "active": True, "spot": True},
        "UNMAPPED1/USDT": {"base": "UNMAPPED1", "quote": "USDT", "active": True, "spot": True},
    }

    class _MockExchange:
        async def load_markets(self) -> dict[str, Any]:
            return dict(markets_state)

        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self) -> dict[str, Any]:
            return {}

        async def close(self) -> None:
            return None

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[CEXCollector(settings.cexs[0], exchange_client=_MockExchange(), max_retries=0)],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))),
            owns_client=True,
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
    try:
        pipeline.mappings = [
            VenueAssetMapping(
                canonical_id="mapped-tok",
                venue_type="CEX",
                venue_name="binance",
                venue_symbol="MAPPED/USDT",
                base_symbol="MAPPED",
                chain_id="eip155:8453",
                contract_address="0x1111111111111111111111111111111111111111",
            )
        ]
        seeded_wl = {("eip155:8453", "0x1111111111111111111111111111111111111111")}
        pipeline._dex_active_whitelist = set(seeded_wl)

        t0 = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
        # Pass 1 seeds UNMAPPED1 from initial live markets without wiping active whitelist
        await pipeline.refresh_incremental_if_due(t0)
        assert pipeline._dex_active_whitelist == seeded_wl

        # Passes 2 & 3 across 5m intervals MUST keep _dex_active_whitelist intact
        await pipeline.refresh_incremental_if_due(t0 + timedelta(minutes=6))
        assert pipeline._dex_active_whitelist == seeded_wl
        await pipeline.refresh_incremental_if_due(t0 + timedelta(minutes=12))
        assert pipeline._dex_active_whitelist == seeded_wl

        # Pass 4: genuinely new listing BRANDNEW2/USDT resets _dex_active_whitelist to None once
        markets_state["BRANDNEW2/USDT"] = {
            "base": "BRANDNEW2",
            "quote": "USDT",
            "active": True,
            "spot": True,
        }
        await pipeline.refresh_incremental_if_due(t0 + timedelta(minutes=18))
        assert pipeline._dex_active_whitelist is None

        # Pass 5: after whitelist rebuilds, BRANDNEW2 is remembered and no longer wipes
        pipeline._dex_active_whitelist = set(seeded_wl)
        await pipeline.refresh_incremental_if_due(t0 + timedelta(minutes=24))
        assert pipeline._dex_active_whitelist == seeded_wl
    finally:
        await pipeline.close()


@pytest.mark.asyncio
async def test_staggered_discovery_rotates_at_most_max_discovery_chains_after_cold_start(
    tmp_path: Path,
) -> None:
    chains = ["eip155:1", "solana:mainnet", "eip155:56", "eip155:42161", "eip155:8453"]
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=chains,
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.min_dex_liquidity_usd = 10_000.0
    settings.thresholds.min_volume_24h_usd = 20_000.0
    settings.scheduler.dex_whitelist_mode = "active"
    settings.scheduler.dex_whitelist_refresh_minutes = 30.0
    settings.scheduler.dex_whitelist_hysteresis_ratio = 0.5
    settings.scheduler.max_discovery_chains_per_cycle = 2

    class _DummyExchange:
        async def fetch_tickers(self) -> dict[str, Any]:
            return {}

        async def close(self) -> None:
            return None

    active_addrs = {
        "eip155:1": "0x1000000000000000000000000000000000000001",
        "solana:mainnet": "So11111111111111111111111111111111111111112",
        "eip155:56": "0x5600000000000000000000000000000000000001",
        "eip155:42161": "0x4216100000000000000000000000000000000001",
        "eip155:8453": "0x8453000000000000000000000000000000000001",
    }
    inactive_addrs = {
        "eip155:1": "0x1000000000000000000000000000000000000002",
        "solana:mainnet": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        "eip155:56": "0x5600000000000000000000000000000000000002",
        "eip155:42161": "0x4216100000000000000000000000000000000002",
        "eip155:8453": "0x8453000000000000000000000000000000000002",
    }
    ds_to_caip2 = {
        CHAIN_REGISTRY.get_chain(c).dexscreener_id: c  # type: ignore[union-attr]
        for c in chains
    }
    queried_by_chain: dict[str, set[str]] = {}

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.strip("/").split("/")
        ds_id = parts[2]
        caip2 = ds_to_caip2[ds_id]
        addrs = parts[3].split(",")
        queried_by_chain.setdefault(caip2, set()).update(addrs)
        pairs: list[dict[str, Any]] = []
        for a in addrs:
            if a == active_addrs[caip2]:
                pairs.append(
                    {
                        "chainId": ds_id,
                        "dexId": "uniswap",
                        "pairAddress": f"pair_{caip2}",
                        "baseToken": {"address": a, "symbol": "ACT"},
                        "priceUsd": "1.0",
                        "liquidity": {"usd": 50_000.0},
                        "volume": {"h24": 100_000.0},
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
            rate_limit_rps=100.0,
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
    try:
        mappings: list[VenueAssetMapping] = []
        for idx, cid in enumerate(chains):
            act_addr = active_addrs[cid]
            inact_addr = inactive_addrs[cid]
            mappings.extend(
                [
                    VenueAssetMapping(
                        canonical_id=f"act-{idx}",
                        venue_type="CEX",
                        venue_name="binance",
                        venue_symbol=f"ACT{idx}/USDT",
                        base_symbol=f"ACT{idx}",
                        chain_id=cid,
                        contract_address=act_addr,
                    ),
                    VenueAssetMapping(
                        canonical_id=f"act-{idx}",
                        venue_type="DEX",
                        venue_name="onchain",
                        venue_symbol=f"ACT{idx}",
                        base_symbol=f"ACT{idx}",
                        chain_id=cid,
                        contract_address=act_addr,
                    ),
                    VenueAssetMapping(
                        canonical_id=f"inact-{idx}",
                        venue_type="CEX",
                        venue_name="binance",
                        venue_symbol=f"INACT{idx}/USDT",
                        base_symbol=f"INACT{idx}",
                        chain_id=cid,
                        contract_address=inact_addr,
                    ),
                    VenueAssetMapping(
                        canonical_id=f"inact-{idx}",
                        venue_type="DEX",
                        venue_name="onchain",
                        venue_symbol=f"INACT{idx}",
                        base_symbol=f"INACT{idx}",
                        chain_id=cid,
                        contract_address=inact_addr,
                    ),
                ]
            )
        pipeline.mappings = mappings

        t0 = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
        # Cold start discovers all 5 chains
        queried_by_chain.clear()
        await pipeline._collect_stage1_quotes(t0)
        discovered_t0 = {c for c in chains if inactive_addrs[c] in queried_by_chain.get(c, set())}
        assert discovered_t0 == set(chains)

        # At t0+31m: at most 2 chains run full reachable discovery; 3 poll active whitelist only
        queried_by_chain.clear()
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=31))
        discovered_31 = {c for c in chains if inactive_addrs[c] in queried_by_chain.get(c, set())}
        assert len(discovered_31) == 2
        for c in set(chains) - discovered_31:
            assert queried_by_chain[c] == {active_addrs[c]}

        # At t0+32m: next 2 chains discover
        queried_by_chain.clear()
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=32))
        discovered_32 = {c for c in chains if inactive_addrs[c] in queried_by_chain.get(c, set())}
        assert len(discovered_32) == 2
        assert discovered_31.isdisjoint(discovered_32)

        # At t0+33m: final 1 chain discovers; all 5 chains refreshed
        queried_by_chain.clear()
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=33))
        discovered_33 = {c for c in chains if inactive_addrs[c] in queried_by_chain.get(c, set())}
        assert len(discovered_33) == 1
        assert discovered_31 | discovered_32 | discovered_33 == set(chains)

        # At t0+34m: all 5 chains are fresh -> fast active polling only
        queried_by_chain.clear()
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=34))
        discovered_34 = {c for c in chains if inactive_addrs[c] in queried_by_chain.get(c, set())}
        assert discovered_34 == set()
    finally:
        await pipeline.close()


@pytest.mark.asyncio
async def test_staggered_discovery_preserves_failing_chain_whitelist_while_other_chains_succeed(
    tmp_path: Path,
) -> None:
    chains = ["eip155:1", "eip155:56"]
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=chains,
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.min_dex_liquidity_usd = 10_000.0
    settings.thresholds.min_volume_24h_usd = 20_000.0
    settings.scheduler.dex_whitelist_mode = "active"
    settings.scheduler.dex_whitelist_refresh_minutes = 30.0
    settings.scheduler.dex_whitelist_hysteresis_ratio = 0.5
    settings.scheduler.max_discovery_chains_per_cycle = 2

    class _DummyExchange:
        async def fetch_tickers(self) -> dict[str, Any]:
            return {}

        async def close(self) -> None:
            return None

    addrs = {
        "eip155:1": "0x1000000000000000000000000000000000000001",
        "eip155:56": "0x5600000000000000000000000000000000000001",
    }
    fail_bsc = {"active": False}

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.strip("/").split("/")
        ds_id = parts[2]
        if ds_id == "bsc" and fail_bsc["active"]:
            return httpx.Response(503, json={"error": "bsc down"})
        caip2 = "eip155:1" if ds_id == "ethereum" else "eip155:56"
        return httpx.Response(
            200,
            json=[
                {
                    "chainId": ds_id,
                    "dexId": "uniswap",
                    "pairAddress": f"pair_{caip2}",
                    "baseToken": {"address": addrs[caip2], "symbol": "TOK"},
                    "priceUsd": "1.0",
                    "liquidity": {"usd": 50_000.0},
                    "volume": {"h24": 100_000.0},
                }
            ],
        )

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[CEXCollector(settings.cexs[0], exchange_client=_DummyExchange(), max_retries=0)],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
            owns_client=True,
            rate_limit_rps=100.0,
            max_retries=0,
            failure_threshold=1,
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
    try:
        pipeline.mappings = [
            item
            for idx, cid in enumerate(chains)
            for item in (
                VenueAssetMapping(
                    canonical_id=f"tok-{idx}",
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"T{idx}/USDT",
                    base_symbol=f"T{idx}",
                    chain_id=cid,
                    contract_address=addrs[cid],
                ),
                VenueAssetMapping(
                    canonical_id=f"tok-{idx}",
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=f"T{idx}",
                    base_symbol=f"T{idx}",
                    chain_id=cid,
                    contract_address=addrs[cid],
                ),
            )
        ]

        t0 = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
        await pipeline._collect_stage1_quotes(t0)
        assert pipeline._dex_active_whitelist == {
            ("eip155:1", addrs["eip155:1"]),
            ("eip155:56", addrs["eip155:56"]),
        }

        # At t0+31m: BSC fails 503 while Ethereum succeeds -> BSC active whitelist MUST be preserved,
        # and BSC refreshed timestamp MUST NOT advance to t0+31m
        fail_bsc["active"] = True
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=31))
        assert ("eip155:56", addrs["eip155:56"]) in (pipeline._dex_active_whitelist or set())
        assert ("eip155:1", addrs["eip155:1"]) in (pipeline._dex_active_whitelist or set())
        assert pipeline._dex_whitelist_refreshed_at_by_chain["eip155:1"] == t0 + timedelta(minutes=31)
        assert pipeline._dex_whitelist_refreshed_at_by_chain["eip155:56"] == t0
    finally:
        await pipeline.close()


@pytest.mark.asyncio
async def test_failed_chain_discovery_enters_cooldown_without_forcing_every_cycle_discovery(
    tmp_path: Path,
) -> None:
    chains = ["eip155:1", "eip155:56"]
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=chains,
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.min_dex_liquidity_usd = 10_000.0
    settings.thresholds.min_volume_24h_usd = 20_000.0
    settings.scheduler.dex_whitelist_mode = "active"
    settings.scheduler.dex_whitelist_refresh_minutes = 30.0
    settings.scheduler.dex_whitelist_hysteresis_ratio = 0.5
    settings.scheduler.max_discovery_chains_per_cycle = 2
    settings.scheduler.failed_discovery_retry_minutes = 10.0

    class _DummyExchange:
        async def fetch_tickers(self) -> dict[str, Any]:
            return {}

        async def close(self) -> None:
            return None

    addrs = {
        "eip155:1": "0x1000000000000000000000000000000000000001",
        "eip155:56": "0x5600000000000000000000000000000000000001",
    }
    fail_bsc = {"active": False}

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        parts = request.url.path.strip("/").split("/")
        ds_id = parts[2]
        if ds_id == "bsc" and fail_bsc["active"]:
            return httpx.Response(503, json={"error": "bsc down"})
        caip2 = "eip155:1" if ds_id == "ethereum" else "eip155:56"
        return httpx.Response(
            200,
            json=[
                {
                    "chainId": ds_id,
                    "dexId": "uniswap",
                    "pairAddress": f"pair_{caip2}",
                    "baseToken": {"address": addrs[caip2], "symbol": "TOK"},
                    "priceUsd": "1.0",
                    "liquidity": {"usd": 50_000.0},
                    "volume": {"h24": 100_000.0},
                }
            ],
        )

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[CEXCollector(settings.cexs[0], exchange_client=_DummyExchange(), max_retries=0)],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
            owns_client=True,
            rate_limit_rps=100.0,
            max_retries=0,
            failure_threshold=1,
            recovery_timeout_s=0.0,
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
    try:
        pipeline.mappings = [
            item
            for idx, cid in enumerate(chains)
            for item in (
                VenueAssetMapping(
                    canonical_id=f"tok-{idx}",
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"T{idx}/USDT",
                    base_symbol=f"T{idx}",
                    chain_id=cid,
                    contract_address=addrs[cid],
                ),
                VenueAssetMapping(
                    canonical_id=f"tok-{idx}",
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=f"T{idx}",
                    base_symbol=f"T{idx}",
                    chain_id=cid,
                    contract_address=addrs[cid],
                ),
            )
        ]

        t0 = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
        await pipeline._collect_stage1_quotes(t0)

        # At t0+31m: BSC fails 503 while ETH succeeds -> BSC enters 10m discovery cooldown
        fail_bsc["active"] = True
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=31))

        # At t0+32m (inside 10m cooldown): regular polling cycle (is_discovery is False)
        _, is_disc_32 = pipeline._select_stage1_dex_mappings(t0 + timedelta(minutes=32))
        assert is_disc_32 is False

        # At t0+42m (past 10m cooldown): BSC recovers and refreshes cleanly
        fail_bsc["active"] = False
        _, is_disc_42 = pipeline._select_stage1_dex_mappings(t0 + timedelta(minutes=42))
        assert is_disc_42 is True
        await pipeline._collect_stage1_quotes(t0 + timedelta(minutes=42))
        assert pipeline._dex_whitelist_refreshed_at_by_chain["eip155:56"] == t0 + timedelta(minutes=42)
    finally:
        await pipeline.close()
