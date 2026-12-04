"""Unit tests for legacy contract denylist, Hub Sanity Guard, enriched hubs, and native_search_enabled."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest

from arb_monitor.config import AppSettings, LLMConfig, ThresholdsConfig
from arb_monitor.diagnostics.preflight import run_preflight
from arb_monitor.engine.path_graph import discover_multihop_paths
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote

REPO_ROOT = Path(__file__).resolve().parents[2]
LEGACY_ETH_BNB = "0xb8c77482e45f1f44de1745f52c74426c631bdd52"
LEGACY_ETH_TON = "0x582d872a1b094fc48f5de31d3b73f2d9be47def1"
SHIB_ETH = "0x95ad61b0a150d79219dcf64e1e6cc01f0b64c4ce"


def test_legacy_eth_bnb_and_toncoin_excluded_from_graph_by_default() -> None:
    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    mappings = [
        VenueAssetMapping(
            canonical_id="binancecoin",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="BNB",
            base_symbol="BNB",
            chain_id="eip155:1",
            contract_address=LEGACY_ETH_BNB,
            decimals=18,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="binancecoin",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="BNB",
            base_symbol="BNB",
            chain_id="eip155:1",
            contract_address=LEGACY_ETH_BNB,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="shiba-inu",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="SHIB",
            base_symbol="SHIB",
            chain_id="eip155:1",
            contract_address=SHIB_ETH,
            decimals=18,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="shiba-inu",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="SHIB",
            base_symbol="SHIB",
            chain_id="eip155:1",
            contract_address=SHIB_ETH,
            decimals=18,
        ),
    ]
    quotes = [
        CoarseQuote(
            ts=now, canonical_id="binancecoin", symbol="BNB", venue_type="CEX",
            venue_name="okx", venue_key="okx", pool_or_pair="BNB/USDT",
            price_usd=650.0, bid_usd=649.9, ask_usd=650.1, volume_24h_usd=50_000_000.0,
        ),
        CoarseQuote(
            ts=now, canonical_id="binancecoin", symbol="BNB", venue_type="DEX",
            venue_name="uniswap", venue_key="uniswap:eip155:1", chain_id="eip155:1",
            pool_or_pair="0xpool_bnb", price_usd=596.0, volume_24h_usd=1_000_000.0,
            liquidity_usd=500_000.0,
        ),
        CoarseQuote(
            ts=now, canonical_id="shiba-inu", symbol="SHIB", venue_type="CEX",
            venue_name="okx", venue_key="okx", pool_or_pair="SHIB/USDT",
            price_usd=0.000025, bid_usd=0.000025, ask_usd=0.000025, volume_24h_usd=50_000_000.0,
        ),
        CoarseQuote(
            ts=now, canonical_id="shiba-inu", symbol="SHIB", venue_type="DEX",
            venue_name="uniswap", venue_key="uniswap:eip155:1", chain_id="eip155:1",
            pool_or_pair="0xpool_shib", price_usd=0.000025, volume_24h_usd=5_000_000.0,
            liquidity_usd=2_000_000.0,
        ),
    ]
    stats: dict = {}
    paths = discover_multihop_paths(
        quotes,
        mappings,
        reg,
        cex_taker_fees={"okx": 0.001},
        core_hub_symbols=ThresholdsConfig().core_hub_symbols,
        min_coarse_net_spread_pct=0.05,
        search_stats=stats,
    )
    # Legacy ETH BNB must be filtered out so neither BNB nor SHIB via BNB-hub produces phantom 8%+ paths
    assert paths == []


def test_hub_sanity_guard_disqualifies_depegged_hub_on_chain() -> None:
    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    fake_wbtc = "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599"
    mappings = [
        VenueAssetMapping(
            canonical_id="wrapped-bitcoin",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="WBTC",
            base_symbol="WBTC",
            chain_id="eip155:1",
            contract_address=fake_wbtc,
            decimals=8,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="wrapped-bitcoin",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="WBTC",
            base_symbol="WBTC",
            chain_id="eip155:1",
            contract_address=fake_wbtc,
            decimals=8,
        ),
        VenueAssetMapping(
            canonical_id="shiba-inu",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="SHIB",
            base_symbol="SHIB",
            chain_id="eip155:1",
            contract_address=SHIB_ETH,
            decimals=18,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="shiba-inu",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="SHIB",
            base_symbol="SHIB",
            chain_id="eip155:1",
            contract_address=SHIB_ETH,
            decimals=18,
        ),
    ]
    quotes = [
        CoarseQuote(
            ts=now, canonical_id="wrapped-bitcoin", symbol="WBTC", venue_type="CEX",
            venue_name="okx", venue_key="okx", pool_or_pair="WBTC/USDT",
            price_usd=100_000.0, bid_usd=99_990.0, ask_usd=100_010.0, volume_24h_usd=50_000_000.0,
        ),
        # Depegged WBTC DEX quote (-8% vs CEX) must NOT poison SHIB multi-hop
        CoarseQuote(
            ts=now, canonical_id="wrapped-bitcoin", symbol="WBTC", venue_type="DEX",
            venue_name="uniswap", venue_key="uniswap:eip155:1", chain_id="eip155:1",
            pool_or_pair="0xpool_wbtc", price_usd=92_000.0, volume_24h_usd=5_000_000.0,
            liquidity_usd=2_000_000.0,
        ),
        CoarseQuote(
            ts=now, canonical_id="shiba-inu", symbol="SHIB", venue_type="CEX",
            venue_name="okx", venue_key="okx", pool_or_pair="SHIB/USDT",
            price_usd=0.000025, bid_usd=0.000025, ask_usd=0.000025, volume_24h_usd=50_000_000.0,
        ),
        CoarseQuote(
            ts=now, canonical_id="shiba-inu", symbol="SHIB", venue_type="DEX",
            venue_name="uniswap", venue_key="uniswap:eip155:1", chain_id="eip155:1",
            pool_or_pair="0xpool_shib", price_usd=0.000025, volume_24h_usd=5_000_000.0,
            liquidity_usd=2_000_000.0,
        ),
    ]
    stats: dict = {}
    paths = discover_multihop_paths(
        quotes,
        mappings,
        reg,
        cex_taker_fees={"okx": 0.001},
        core_hub_symbols=ThresholdsConfig().core_hub_symbols,
        min_coarse_net_spread_pct=0.05,
        max_hub_dex_cex_deviation_pct=0.03,
        search_stats=stats,
    )
    shib_paths = [p for p in paths if p.target_canonical_id == "shiba-inu"]
    assert shib_paths == []
    assert "wrapped-bitcoin@eip155:1" in stats.get("disqualified_hub_chains", [])


def test_chain_registry_includes_enriched_healthy_hubs() -> None:
    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    eth = reg.get_chain("eip155:1")
    bsc = reg.get_chain("eip155:56")
    sol = reg.get_chain("solana:mainnet")
    assert eth is not None and "cbBTC" in eth.hub_tokens and "wstETH" in eth.hub_tokens
    assert bsc is not None and "BTCB" in bsc.hub_tokens
    assert sol is not None and "cbBTC" in sol.hub_tokens and "WBTC" in sol.hub_tokens
    t = ThresholdsConfig()
    assert "BTCB" in t.core_hub_symbols
    assert "WSTETH" in t.core_hub_symbols


@pytest.mark.asyncio
async def test_preflight_marks_search_ready_when_native_search_enabled() -> None:
    settings = AppSettings(
        llm=LLMConfig(enabled=True, api_key="dummy-key", search_api_key=None, native_search_enabled=True)
    )
    report = await run_preflight(settings, config_path=REPO_ROOT / "config" / "settings.example.yaml", offline=True)
    assert report.llm_ready is True
    assert report.search_ready is True
