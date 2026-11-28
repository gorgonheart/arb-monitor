from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import ccxt
import httpx
import pytest

from arb_monitor.ai import AIAnalyst
from arb_monitor.collectors import (
    CEXCollector,
    DexQuoteCollector,
    DexScreenerCollector,
    GoPlusSecurityCollector,
    LifiBridgeCollector,
)
from arb_monitor.config import AppSettings, CEXVenueConfig, WebhookConfig
from arb_monitor.engine.path_graph import discover_multihop_paths
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote, DexQuoteLadder, DexQuoteTier
from arb_monitor.models.path import CandidatePath, PathLegSpec
from arb_monitor.notifier import WebhookNotifier
from arb_monitor.pipeline import MonitorPipeline
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

NOW = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)


def test_build_ccxt_client_omits_credentials_when_requires_auth_false() -> None:
    cfg = CEXVenueConfig(
        id="aster",
        ccxt_id="aster",
        venue_class="HYBRID_DEX",
        requires_auth=False,
        api_key="should-ignore",
        api_secret="should-ignore",
        password="should-ignore",
    )
    client = CEXCollector._build_ccxt_client(cfg)
    assert not getattr(client, "apiKey", None)
    assert not getattr(client, "secret", None)
    assert not getattr(client, "password", None)


@pytest.mark.asyncio
async def test_fetch_coarse_quotes_uses_spot_params_for_hyperliquid_and_aster() -> None:
    recorded_params: list[Any] = []

    class _SpotParamsExchange:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            recorded_params.append(params)
            return {
                "SOL/USDC": {
                    "last": 150.0,
                    "bid": 149.9,
                    "ask": 150.1,
                    "quoteVolume": 1_000_000.0,
                }
            }

        async def close(self) -> None:
            return None

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    mapping = VenueAssetMapping(
        canonical_id="solana",
        venue_type="CEX",
        venue_name="hyperliquid",
        venue_symbol="SOL",
        base_symbol="SOL",
        chain_id="solana:mainnet",
        contract_address="So11111111111111111111111111111111111111112",
        decimals=9,
    )
    cfg = CEXVenueConfig(
        id="hyperliquid",
        ccxt_id="hyperliquid",
        venue_class="HYBRID_DEX",
        requires_auth=False,
    )
    collector = CEXCollector(cfg, exchange_client=_SpotParamsExchange(), chain_registry=reg)
    quotes = await collector.fetch_coarse_quotes([mapping], now_ts=NOW)

    assert recorded_params == [{"type": "spot"}]
    assert len(quotes) == 1
    assert quotes[0].price_usd == pytest.approx(150.0)


@pytest.mark.asyncio
async def test_hyperliquid_ohlcv_turnover_fallback_and_unavailable_guard() -> None:
    recent_ms = int((NOW - timedelta(minutes=5)).timestamp() * 1000)

    class _HyperliquidStub:
        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[100.5, 10.0]], "asks": [[101.0, 10.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            raise ccxt.ArgumentsRequired("private userFills requires walletAddress")

        async def fetch_ohlcv(self, symbol: str, timeframe: str = "15m", limit: int = 2) -> list[list[Any]]:
            assert timeframe == "15m"
            return [[recent_ms, 100.0, 102.0, 99.0, 101.0, 50.0]]

        async def close(self) -> None:
            return None

    cfg = CEXVenueConfig(
        id="hyperliquid",
        ccxt_id="hyperliquid",
        venue_class="HYBRID_DEX",
        requires_auth=False,
    )
    collector = CEXCollector(cfg, exchange_client=_HyperliquidStub(), retry_wait_min_s=0.0, retry_wait_max_s=0.0)

    for _ in range(5):
        usd_book, raw_book, vol_15m = await collector.fetch_raw_orderbook_and_vol15m(
            "SOL/USDC", quote_usd_rate=1.0, now_ts=NOW
        )
        assert usd_book is not None
        assert raw_book is not None
        assert vol_15m == pytest.approx(5050.0)
        assert collector.last_vol15m_verified["SOL/USDC"] is True
        assert collector.circuit_breaker.is_open is False

    class _NoTradesOrOhlcvStub:
        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[100.5, 10.0]], "asks": [[101.0, 10.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            raise ccxt.ArgumentsRequired("private")

        async def fetch_ohlcv(self, symbol: str, timeframe: str = "15m", limit: int = 2) -> list[list[Any]]:
            raise ccxt.NotSupported("ohlcv unsupported")

        async def close(self) -> None:
            return None

    collector_unavail = CEXCollector(
        cfg, exchange_client=_NoTradesOrOhlcvStub(), retry_wait_min_s=0.0, retry_wait_max_s=0.0
    )
    usd_book2, _, vol2 = await collector_unavail.fetch_raw_orderbook_and_vol15m(
        "SOL/USDC", quote_usd_rate=1.0, now_ts=NOW
    )
    assert usd_book2 is not None
    assert vol2 == pytest.approx(0.0)
    assert collector_unavail.last_vol15m_verified["SOL/USDC"] is False
    assert collector_unavail.circuit_breaker.is_open is False


@pytest.mark.asyncio
async def test_hybrid_dex_wallet_status_refresh_enriches_hyperliquid_networks() -> None:
    class _HyperliquidSpotMetaStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {
                "USDC": {
                    "id": "USDC",
                    "code": "USDC",
                    "networks": None,
                    "info": {"name": "USDC", "weiDecimals": 8},
                }
            }

        async def load_markets(self) -> dict[str, Any]:
            return {
                "HYPE/USDC": {
                    "symbol": "HYPE/USDC",
                    "base": "HYPE",
                    "quote": "USDC",
                    "baseName": "HYPE",
                    "spot": True,
                }
            }

        async def close(self) -> None:
            return None

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    cfg = CEXVenueConfig(
        id="hyperliquid",
        ccxt_id="hyperliquid",
        venue_class="HYBRID_DEX",
        requires_auth=False,
    )
    collector = CEXCollector(cfg, exchange_client=_HyperliquidSpotMetaStub(), chain_registry=reg)
    await collector._maybe_refresh_wallet_status()

    states = collector.get_wallet_network_states()
    assert ("USDC", "eip155:42161") in states
    arb_usdc = states[("USDC", "eip155:42161")]
    assert arb_usdc.withdraw_fee_tokens == pytest.approx(1.0)
    assert arb_usdc.min_withdraw_tokens == pytest.approx(5.0)
    assert arb_usdc.verified is True


def test_crosschain_passthrough_enabled_and_samechain_roundtrip_pruned() -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    sol_tok = "TokenSolana111111111111111111111111111111111"
    bsc_tok = "0x1111111111111111111111111111111111111111"
    sol_usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    bsc_usdt = "0x55d398326f99059ff775485246999027b3197955"

    mappings = [
        VenueAssetMapping(
            canonical_id="usd-coin",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="USDC",
            base_symbol="USDC",
            chain_id="solana:mainnet",
            contract_address=sol_usdc,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="tether",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="USDT",
            base_symbol="USDT",
            chain_id="eip155:56",
            contract_address=bsc_usdt,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="tok-x",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOKX",
            base_symbol="TOKX",
            chain_id="solana:mainnet",
            contract_address=sol_tok,
            decimals=9,
        ),
        VenueAssetMapping(
            canonical_id="tok-x",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOKX",
            base_symbol="TOKX",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
        ),
        # Verified deposit & withdraw on both chains for backpack (HYBRID_DEX) and binance (CEX), NO CEX spot quote
        VenueAssetMapping(
            canonical_id="tok-x",
            venue_type="CEX",
            venue_name="backpack",
            venue_symbol="TOKX",
            base_symbol="TOKX",
            chain_id="solana:mainnet",
            contract_address=sol_tok,
            decimals=9,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="tok-x",
            venue_type="CEX",
            venue_name="backpack",
            venue_symbol="TOKX",
            base_symbol="TOKX",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="tok-x",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOKX",
            base_symbol="TOKX",
            chain_id="solana:mainnet",
            contract_address=sol_tok,
            decimals=9,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="tok-x",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOKX",
            base_symbol="TOKX",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
    ]

    quotes = [
        CoarseQuote(
            ts=NOW,
            canonical_id="tok-x",
            symbol="TOKX",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="raydium:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="pool_sol",
            price_usd=1.00,
            bid_usd=1.00,
            ask_usd=1.00,
            volume_24h_usd=100_000.0,
            liquidity_usd=100_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="tok-x",
            symbol="TOKX",
            venue_type="DEX",
            venue_name="pancakeswap",
            venue_key="pancakeswap:eip155:56",
            chain_id="eip155:56",
            pool_or_pair="pool_bsc",
            price_usd=1.30,
            bid_usd=1.30,
            ask_usd=1.30,
            volume_24h_usd=100_000.0,
            liquidity_usd=100_000.0,
        ),
        # Same-chain higher-price DEX pool on Solana to verify same-chain DEPOSIT->WITHDRAW is still pruned
        CoarseQuote(
            ts=NOW,
            canonical_id="tok-x",
            symbol="TOKX",
            venue_type="DEX",
            venue_name="orca",
            venue_key="orca:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="pool_sol_orca",
            price_usd=1.35,
            bid_usd=1.35,
            ask_usd=1.35,
            volume_24h_usd=100_000.0,
            liquidity_usd=100_000.0,
        ),
    ]

    paths = discover_multihop_paths(
        quotes,
        mappings,
        reg,
        cex_taker_fees={"backpack": 0.001, "binance": 0.001},
        core_hub_symbols=["USDC", "USDT"],
        max_transform_hops=4,
        max_total_legs=6,
        min_coarse_net_spread_pct=0.05,
    )

    passthrough_venues = set()
    for p in paths:
        kinds = [leg.kind for leg in p.legs]
        if kinds == ["DEX_SWAP", "ONCHAIN_DEPOSIT", "ONCHAIN_WITHDRAW", "DEX_SWAP"]:
            dep_leg, wd_leg = p.legs[1], p.legs[2]
            assert dep_leg.chain_id != wd_leg.chain_id
            assert dep_leg.venue == wd_leg.venue
            passthrough_venues.add(dep_leg.venue)

        for idx in range(len(p.legs) - 1):
            a, b = p.legs[idx], p.legs[idx + 1]
            if a.kind == "ONCHAIN_DEPOSIT" and b.kind == "ONCHAIN_WITHDRAW":
                assert a.chain_id != b.chain_id

    assert {"backpack", "binance"}.issubset(passthrough_venues)


def test_discover_multihop_paths_applies_venue_transfer_timings() -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    hype_addr = "0x5555555555555555555555555555555555555555"
    usdc_hyperevm = "0xb88339cb7199b77e23db6e890353e22632ba630f"
    usdc_arb = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
    arb_tok = "0x912ce59144191c1204e64559fe8253a0e49e6548"

    mappings = [
        VenueAssetMapping(
            canonical_id="usd-coin",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="USDC",
            base_symbol="USDC",
            chain_id="eip155:999",
            contract_address=usdc_hyperevm,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="usd-coin",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="USDC",
            base_symbol="USDC",
            chain_id="eip155:42161",
            contract_address=usdc_arb,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="hype-tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="HYPE",
            base_symbol="HYPE",
            chain_id="eip155:999",
            contract_address=hype_addr,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="hype-tok",
            venue_type="CEX",
            venue_name="hyperliquid",
            venue_symbol="HYPE",
            base_symbol="HYPE",
            chain_id="eip155:999",
            contract_address=hype_addr,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="arb-tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="ARB",
            base_symbol="ARB",
            chain_id="eip155:42161",
            contract_address=arb_tok,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="arb-tok",
            venue_type="CEX",
            venue_name="hyperliquid",
            venue_symbol="ARB",
            base_symbol="ARB",
            chain_id="eip155:42161",
            contract_address=arb_tok,
            decimals=18,
        ),
    ]
    quotes = [
        CoarseQuote(
            ts=NOW,
            canonical_id="hype-tok",
            symbol="HYPE",
            venue_type="CEX",
            venue_name="hyperliquid",
            venue_key="hyperliquid",
            pool_or_pair="HYPE/USDC",
            price_usd=10.0,
            bid_usd=10.0,
            ask_usd=10.0,
            volume_24h_usd=500_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="hype-tok",
            symbol="HYPE",
            venue_type="DEX",
            venue_name="hyperswap",
            venue_key="hyperswap:eip155:999",
            chain_id="eip155:999",
            pool_or_pair="pool_hype",
            price_usd=12.0,
            bid_usd=12.0,
            ask_usd=12.0,
            volume_24h_usd=500_000.0,
            liquidity_usd=200_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="arb-tok",
            symbol="ARB",
            venue_type="CEX",
            venue_name="hyperliquid",
            venue_key="hyperliquid",
            pool_or_pair="ARB/USDC",
            price_usd=1.0,
            bid_usd=1.0,
            ask_usd=1.0,
            volume_24h_usd=500_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="arb-tok",
            symbol="ARB",
            venue_type="DEX",
            venue_name="uniswap",
            venue_key="uniswap:eip155:42161",
            chain_id="eip155:42161",
            pool_or_pair="pool_arb",
            price_usd=1.2,
            bid_usd=1.2,
            ask_usd=1.2,
            volume_24h_usd=500_000.0,
            liquidity_usd=200_000.0,
        ),
    ]

    paths = discover_multihop_paths(
        quotes,
        mappings,
        reg,
        cex_taker_fees={"hyperliquid": 0.0007},
        core_hub_symbols=["USDC"],
        min_coarse_net_spread_pct=0.05,
        venue_transfer_timings={
            ("hyperliquid", "eip155:999"): (5, 5),
            ("hyperliquid", None): (90, 60),
        },
    )

    hype_wd = [
        leg
        for p in paths
        for leg in p.legs
        if leg.kind == "ONCHAIN_WITHDRAW" and leg.venue == "hyperliquid" and leg.chain_id == "eip155:999"
    ]
    arb_wd = [
        leg
        for p in paths
        for leg in p.legs
        if leg.kind == "ONCHAIN_WITHDRAW" and leg.venue == "hyperliquid" and leg.chain_id == "eip155:42161"
    ]
    assert hype_wd and all(leg.estimated_seconds == 5 for leg in hype_wd)
    assert arb_wd and all(leg.estimated_seconds == 90 for leg in arb_wd)


async def _run_aster_pipeline_for_cap(
    tmp_path: Path,
    *,
    hourly_withdraw_cap_usd: float,
) -> tuple[dict[str, Any], CEXCollector, DuckDBRepository]:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    bsc_tok = "0x2222222222222222222222222222222222222222"
    bsc_usdt = "0x55d398326f99059ff775485246999027b3197955"

    settings = AppSettings(
        cexs=[
            CEXVenueConfig(
                id="aster",
                ccxt_id="aster",
                venue_class="HYBRID_DEX",
                requires_auth=False,
                enabled=True,
                taker_fee=0.001,
                default_deposit_s=60,
                default_withdraw_s=120,
                hourly_withdraw_cap_usd=hourly_withdraw_cap_usd,
            ),
            CEXVenueConfig(
                id="binance",
                ccxt_id="binance",
                venue_class="CEX",
                requires_auth=True,
                enabled=True,
                taker_fee=0.001,
            ),
        ],
        enabled_chains=["eip155:56"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.ladder_sizes_usd = [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]
    settings.thresholds.min_net_profit_usd = 5.0

    mappings = [
        VenueAssetMapping(
            canonical_id="tether",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="USDT",
            base_symbol="USDT",
            chain_id="eip155:56",
            contract_address=bsc_usdt,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="cap-tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="CAP",
            base_symbol="CAP",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="cap-tok",
            venue_type="CEX",
            venue_name="aster",
            venue_symbol="CAP",
            base_symbol="CAP",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=False,
        ),
        VenueAssetMapping(
            canonical_id="bin-tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="BIN",
            base_symbol="BIN",
            chain_id="eip155:56",
            contract_address="0x3333333333333333333333333333333333333333",
            decimals=18,
            wallet_status_verified=True,
        ),
    ]

    class _AsterStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            return {
                "CAP/USDT": {
                    "last": 1.00,
                    "bid": 1.00,
                    "ask": 1.00,
                    "quoteVolume": 1_000_000.0,
                }
            }

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {
                "bids": [[1.00, 100_000.0]],
                "asks": [[1.00, 100_000.0]],
            }

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            raise ccxt.ArgumentsRequired("private")

        async def fetch_ohlcv(self, symbol: str, timeframe: str = "15m", limit: int = 2) -> list[list[Any]]:
            raise ccxt.NotSupported("no ohlcv")

        async def close(self) -> None:
            return None

    class _BinanceStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self) -> dict[str, Any]:
            return {}

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [], "asks": []}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return []

        async def close(self) -> None:
            return None

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        if "dexscreener.com" in str(request.url):
            return httpx.Response(
                200,
                json=[
                    {
                        "chainId": "bsc",
                        "dexId": "pancakeswap",
                        "pairAddress": "0xpool_cap",
                        "baseToken": {"address": bsc_tok, "symbol": "CAP"},
                        "quoteToken": {"address": bsc_usdt, "symbol": "USDT"},
                        "priceUsd": "1.20",
                        "liquidity": {"usd": 500_000.0},
                        "volume": {"h24": 500_000.0, "h1": 20_000.0},
                    }
                ],
            )
        return httpx.Response(200, json={})

    class _StubDexQuote(DexQuoteCollector):
        async def fetch_pair_ladder(
            self,
            chain_info: Any,
            *,
            from_token: str,
            from_decimals: int,
            to_token: str,
            to_decimals: int,
            anchor_inputs: list[float],
            side: str,
        ) -> DexQuoteLadder:
            tiers = [
                DexQuoteTier(
                    amount_in=float(amt),
                    amount_out=float(amt) * 1.20,
                    price_impact_pct=0.001,
                    gas_cost_usd=0.2,
                )
                for amt in anchor_inputs
            ]
            return DexQuoteLadder(
                chain_id=chain_info.chain_id,
                token_address=from_token,
                side=side,  # type: ignore[arg-type]
                tiers=tiers,
            )

    transport = httpx.MockTransport(_dex_handler)
    dex_client = httpx.AsyncClient(transport=transport)
    goplus_client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"result": {}})))
    lifi_client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})))

    sink = BufferedParquetSink(tmp_path)
    repo = DuckDBRepository(tmp_path, sink=sink)
    aster_col = CEXCollector(
        settings.cexs[0], exchange_client=_AsterStub(), chain_registry=reg, retry_wait_min_s=0.0, retry_wait_max_s=0.0
    )
    binance_col = CEXCollector(
        settings.cexs[1], exchange_client=_BinanceStub(), chain_registry=reg, retry_wait_min_s=0.0, retry_wait_max_s=0.0
    )

    async def _mappings() -> list[VenueAssetMapping]:
        return mappings

    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=reg,
        cex_collectors=[aster_col, binance_col],
        dex_screener=DexScreenerCollector(client=dex_client),
        dex_quote=_StubDexQuote(client=dex_client),
        bridge_collector=LifiBridgeCollector(client=lifi_client),
        goplus_collector=GoPlusSecurityCollector(client=goplus_client),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(settings.fsm),
        ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=_mappings,
        clock=lambda: NOW,
    )

    await pipeline.run_cycle(now_ts=NOW)
    summary = await pipeline.run_cycle(now_ts=NOW + timedelta(minutes=1))
    await pipeline.close()

    assert summary.handoff_snapshot_path is not None
    snapshot_path = Path(summary.handoff_snapshot_path)
    assert snapshot_path.exists()
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    pkts = snapshot["all_candidates"]
    assert len(pkts) >= 1
    return pkts[0], aster_col, repo


@pytest.mark.asyncio
async def test_pipeline_aster_unverified_tier_b_withdraw_cap_vol_preservation_and_telemetry(
    tmp_path: Path,
) -> None:
    pkt, aster_col, repo = await _run_aster_pipeline_for_cap(tmp_path, hourly_withdraw_cap_usd=1000.0)

    assert pkt["handoff_tier"] == "TIER_B_AI_AUDIT_FIRST"
    assert "UNVERIFIED_WALLET_STATUS" in pkt["risk_profile"]["execution_risk_flags"]
    assert pkt["optimal_capital_usd"] <= 1000.0
    assert pkt["max_viable_capital_usd"] <= 1000.0
    assert "VENUE_HOURLY_WITHDRAW_CAP" in pkt["risk_profile"]["execution_risk_flags"]
    assert "LOW_SELL_TURNOVER" not in pkt["risk_profile"]["execution_risk_flags"]
    assert aster_col.last_vol15m_verified["CAP/USDT"] is False

    wd_legs = [leg for leg in pkt["legs"] if leg["kind"] == "ONCHAIN_WITHDRAW"]
    assert wd_legs and "hourly_withdraw_cap_usd=1000" in wd_legs[0]["guard_note"]

    telemetry_rows = repo.query_cycle_telemetry(hours=24.0).to_dicts()
    assert len(telemetry_rows) >= 1
    wallet_json = json.loads(telemetry_rows[-1]["wallet_verified_json"])
    assert wallet_json["aster"]["venue_class"] == "HYBRID_DEX"
    assert wallet_json["binance"]["venue_class"] == "CEX"


@pytest.mark.asyncio
async def test_pipeline_aster_withdraw_cap_above_ladder_does_not_expand_eval_ladder(
    tmp_path: Path,
) -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    bsc_tok = "0x2222222222222222222222222222222222222222"

    settings = AppSettings(
        cexs=[
            CEXVenueConfig(
                id="aster",
                ccxt_id="aster",
                venue_class="HYBRID_DEX",
                requires_auth=False,
                enabled=True,
                taker_fee=0.001,
                default_deposit_s=60,
                default_withdraw_s=120,
                hourly_withdraw_cap_usd=100_000.0,
            ),
            CEXVenueConfig(
                id="binance",
                ccxt_id="binance",
                venue_class="CEX",
                requires_auth=True,
                enabled=True,
                taker_fee=0.001,
            ),
        ],
        enabled_chains=["eip155:56"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.ladder_sizes_usd = [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]
    settings.thresholds.min_net_profit_usd = 5.0

    mappings = [
        VenueAssetMapping(
            canonical_id="cap-tok",
            venue_type="CEX",
            venue_name="aster",
            venue_symbol="CAP",
            base_symbol="CAP",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=False,
        ),
        VenueAssetMapping(
            canonical_id="cap-tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="CAP",
            base_symbol="CAP",
            chain_id="eip155:56",
            contract_address=bsc_tok,
            decimals=18,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
    ]

    class _AsterCexStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            return {"CAP/USDT": {"last": 1.00, "bid": 1.00, "ask": 1.00, "quoteVolume": 2_000_000.0}}

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[1.00, 200_000.0]], "asks": [[1.00, 200_000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            raise ccxt.ArgumentsRequired("private")

        async def fetch_ohlcv(self, symbol: str, timeframe: str = "15m", limit: int = 2) -> list[list[Any]]:
            raise ccxt.NotSupported("no ohlcv")

        async def close(self) -> None:
            return None

    class _BinanceCexStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self) -> dict[str, Any]:
            return {"CAP/USDT": {"last": 1.20, "bid": 1.20, "ask": 1.20, "quoteVolume": 2_000_000.0}}

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[1.20, 200_000.0]], "asks": [[1.20, 200_000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"timestamp": int((NOW - timedelta(minutes=2)).timestamp() * 1000), "price": 1.20, "amount": 500_000.0}]

        async def close(self) -> None:
            return None

    empty_client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})))
    sink = BufferedParquetSink(tmp_path)
    repo = DuckDBRepository(tmp_path, sink=sink)
    aster_col = CEXCollector(
        settings.cexs[0], exchange_client=_AsterCexStub(), chain_registry=reg, retry_wait_min_s=0.0, retry_wait_max_s=0.0
    )
    binance_col = CEXCollector(
        settings.cexs[1], exchange_client=_BinanceCexStub(), chain_registry=reg, retry_wait_min_s=0.0, retry_wait_max_s=0.0
    )

    async def _mappings() -> list[VenueAssetMapping]:
        return mappings

    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=reg,
        cex_collectors=[aster_col, binance_col],
        dex_screener=DexScreenerCollector(client=empty_client),
        dex_quote=DexQuoteCollector(client=empty_client),
        bridge_collector=LifiBridgeCollector(client=empty_client),
        goplus_collector=GoPlusSecurityCollector(client=empty_client),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(settings.fsm),
        ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=_mappings,
        clock=lambda: NOW,
    )

    await pipeline.run_cycle(now_ts=NOW)
    summary = await pipeline.run_cycle(now_ts=NOW + timedelta(minutes=1))
    await pipeline.close()

    assert summary.handoff_snapshot_path is not None
    snapshot = json.loads(Path(summary.handoff_snapshot_path).read_text(encoding="utf-8"))
    pkts = [p for p in snapshot["all_candidates"] if p["route_type"] == "CEX_CEX"]
    assert len(pkts) >= 1
    pkt = pkts[0]

    assert pkt["optimal_capital_usd"] <= 5000.0
    assert pkt["max_viable_capital_usd"] <= 5000.0
    assert "VENUE_HOURLY_WITHDRAW_CAP" not in pkt["risk_profile"]["execution_risk_flags"]
    wd_legs = [leg for leg in pkt["legs"] if leg["kind"] == "ONCHAIN_WITHDRAW"]
    assert wd_legs and "hourly_withdraw_cap_usd=100000" in wd_legs[0]["guard_note"]


@pytest.mark.asyncio
async def test_prefetch_edge_cache_skips_vol15m_when_orderbook_fetch_fails(tmp_path: Path) -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    settings = AppSettings(
        cexs=[
            CEXVenueConfig(
                id="aster",
                ccxt_id="aster",
                venue_class="HYBRID_DEX",
                requires_auth=False,
                enabled=True,
                taker_fee=0.001,
            ),
        ],
        enabled_chains=["eip155:56"],
    )
    settings.storage.data_dir = str(tmp_path)

    class _NoopExchangeStub:
        async def close(self) -> None:
            return None

    sink = BufferedParquetSink(tmp_path)
    repo = DuckDBRepository(tmp_path, sink=sink)
    aster_col = CEXCollector(
        settings.cexs[0],
        exchange_client=_NoopExchangeStub(),
        chain_registry=reg,
        retry_wait_min_s=0.0,
        retry_wait_max_s=0.0,
    )

    async def _raise_depth(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom during depth fetch")

    aster_col.fetch_raw_orderbook_and_vol15m = _raise_depth  # type: ignore[method-assign]
    empty_client = httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={})))
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=reg,
        cex_collectors=[aster_col],
        dex_screener=DexScreenerCollector(client=empty_client),
        dex_quote=DexQuoteCollector(client=empty_client),
        bridge_collector=LifiBridgeCollector(client=empty_client),
        goplus_collector=GoPlusSecurityCollector(client=empty_client),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(settings.fsm),
        ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        clock=lambda: NOW,
    )

    path = CandidatePath(
        ts=NOW,
        target_canonical_id="fail-tok",
        target_symbol="FAIL",
        route_type="CEX_CEX",
        path_signature="aster:FAIL/USDT->fail",
        path_summary="aster FAIL/USDT",
        legs=[
            PathLegSpec(
                step=0,
                kind="CEX_SPOT_SELL",
                venue="aster",
                pair_or_route="FAIL/USDT",
                in_asset_id="fail-tok",
                out_asset_id="tether",
                in_symbol="FAIL",
                out_symbol="USDT",
            )
        ],
        hop_count=1,
        leg_count=1,
        estimated_total_duration_s=10,
        coarse_net_spread_pct=0.5,
        raw_spread_pct=0.6,
        entry_venue="aster",
        exit_venue="aster",
    )

    edge_cache = await pipeline._prefetch_edge_cache([path], [], NOW)
    await pipeline.close()

    assert ("aster", "FAIL/USDT") not in edge_cache.cex_books_usd
    assert ("aster", "FAIL/USDT") not in edge_cache.cex_vol_15m


@pytest.mark.asyncio
async def test_dexscreener_chunk_fanout_is_bounded_to_protect_the_connection_pool() -> None:
    """A discovery pass must not fire every 30-token chunk at once (PoolTimeout storm -> breaker open)."""
    in_flight = 0
    peak = 0

    async def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            await asyncio.sleep(0.01)
            return httpx.Response(200, json=[])
        finally:
            in_flight -= 1

    client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    collector = DexScreenerCollector(client=client, rate_limit_rps=200.0, owns_client=True)
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    chain_info = reg.get_chain("eip155:8453")
    assert chain_info is not None
    mappings = [
        VenueAssetMapping(
            canonical_id=f"tok-{i}",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol=f"T{i}",
            base_symbol=f"T{i}",
            chain_id="eip155:8453",
            contract_address=f"0x{i:040x}",
        )
        for i in range(240)  # 8 chunks of 30
    ]
    await collector.fetch_pool_quotes(chain_info, mappings, max_concurrent_chunks=3)
    assert peak <= 3, f"chunk fan-out was not bounded (peak in-flight={peak})"
    await client.aclose()
