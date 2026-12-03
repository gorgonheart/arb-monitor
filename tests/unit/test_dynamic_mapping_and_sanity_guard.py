from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from arb_monitor.collectors.cex_ccxt import CEXCollector, WalletNetworkState
from arb_monitor.config import CEXVenueConfig, ThresholdsConfig
from arb_monitor.engine.sanity_guard import (
    PoolPriceStabilityTracker,
    detect_price_dislocation_suspect,
    estimate_mev_exposure,
)
from arb_monitor.engine.scoring import score_and_classify_candidate
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.market import CoarseQuote
from arb_monitor.models.path import CandidatePath, PathLegSpec
from arb_monitor.mapping.builder import AssetMappingBuilder
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.sources import (
    RawCEXCurrencyNetwork,
    RawCoinGeckoCoin,
    RawCoinGeckoExchangeTicker,
)


def test_wallet_backfill_merges_contractless_cex_network_onto_verified_cg_contract():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    builder = AssetMappingBuilder(reg, enabled_chains=["eip155:56"])
    cex_nets = [
        RawCEXCurrencyNetwork(
            venue_name="gate",
            currency_code="ACE",
            raw_network="BEP20",
            chain_id="eip155:56",
            contract_address=None,
            deposit_enabled=False,
            withdraw_enabled=True,
            withdraw_fee=1.5,
            min_withdraw=5.0,
        )
    ]
    cg_coins = [
        RawCoinGeckoCoin(
            id="endurance",
            symbol="ace",
            name="Endurance",
            platforms={"binance-smart-chain": "0xc27a719105a987b4c34116223cae8bd8f4b5def4"},
        )
    ]
    cg_tickers = [
        RawCoinGeckoExchangeTicker(
            venue_name="gate", base="ACE", target="USDT", coin_id="endurance"
        )
    ]

    mappings = builder.build_mappings(cex_nets, cg_coins, [], cg_tickers)
    gate_ace = next(
        m
        for m in mappings
        if m.venue_type == "CEX" and m.venue_name == "gate" and m.canonical_id == "endurance"
    )
    assert gate_ace.wallet_status_verified is True
    assert gate_ace.deposit_enabled is False
    assert gate_ace.withdraw_fee_tokens == 1.5
    assert gate_ace.min_withdraw_tokens == 5.0


def test_split_dislocation_and_mev_exposure_guards():
    flags = detect_price_dislocation_suspect(
        60.25,
        587.06,
        canonical_id="netflix-ondo-tokenized-stock",
        wallet_status_verified=False,
        sell_vol_15m_usd=1200.0,
    )
    assert "CORP_ACTION_SPLIT_SUSPECT" in flags

    normal_flags = detect_price_dislocation_suspect(
        1.00,
        1.25,
        canonical_id="popcat",
        wallet_status_verified=True,
        sell_vol_15m_usd=25000.0,
    )
    assert normal_flags == []

    # 2026-11-27 M1 shadow run: Binance BEP20 SNDKB at $80.34 vs PancakeSwap $640.55
    # (ratio 7.97) was promoted to TIER_A because the 8x split factor was missing from the
    # canonical list, so the tokenized-stock mismatch was never quarantined.
    eight_x_flags = detect_price_dislocation_suspect(
        80.34,
        640.55,
        canonical_id="sandisk-bstocks-tokenized-stock",
        wallet_status_verified=True,
        sell_vol_15m_usd=92072.0,
    )
    assert "CORP_ACTION_SPLIT_SUSPECT" in eight_x_flags
    assert "TOKENIZED_STOCK_UNIT_MISMATCH" in eight_x_flags

    # Bid/ask drift pulled the live ratio to ~7.4x, outside the +-6% band around 8x; the
    # tokenized-stock cap must still quarantine it.
    drifted_flags = detect_price_dislocation_suspect(
        80.34,
        596.0,
        canonical_id="sandisk-bstocks-tokenized-stock",
        wallet_status_verified=True,
        sell_vol_15m_usd=92072.0,
    )
    assert "TOKENIZED_STOCK_UNIT_MISMATCH" in drifted_flags
    assert "CORP_ACTION_SPLIT_SUSPECT" not in drifted_flags

    mev_lvl, mev_notes = estimate_mev_exposure(
        capital_usd=2500.0,
        dex_pool_liquidity_usd=20000.0,
        price_impact_pct=0.025,
        chain_public_mempool=True,
        has_dex_leg=True,
    )
    assert mev_lvl == "HIGH"
    assert len(mev_notes) >= 1


@pytest.mark.asyncio
async def test_cex_collector_wallet_network_states_and_raw_cross_pair_orderbook():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    fake_exchange = AsyncMock()
    fake_exchange.fetch_currencies = AsyncMock(
        return_value={
            "ACE": {
                "code": "ACE",
                "deposit": True,
                "withdraw": True,
                "networks": {
                    "BEP20": {
                        "network": "BEP20",
                        "deposit": False,
                        "withdraw": True,
                        "fee": 1.5,
                        "limits": {"withdraw": {"min": 5.0}},
                    }
                },
            }
        }
    )
    fake_exchange.fetch_order_book = AsyncMock(
        return_value={
            "bids": [[0.0020, 1000.0]],
            "asks": [[0.0021, 500.0]],
        }
    )
    fake_exchange.fetch_trades = AsyncMock(
        return_value=[{"price": 0.0020, "amount": 100.0, "timestamp": 1700000000000}]
    )

    collector = CEXCollector(
        CEXVenueConfig(id="gate", ccxt_id="gateio"),
        exchange_client=fake_exchange,
        chain_registry=reg,
    )
    await collector._maybe_refresh_wallet_status()
    states = collector.get_wallet_network_states()
    assert ("ACE", "eip155:56") in states
    st = states[("ACE", "eip155:56")]
    assert isinstance(st, WalletNetworkState)
    assert st.deposit_enabled is False
    assert st.withdraw_enabled is True
    assert st.withdraw_fee_tokens == 1.5
    assert st.min_withdraw_tokens == 5.0
    assert st.verified is True

    usd_book, raw_book, vol_15m = await collector.fetch_raw_orderbook_and_vol15m(
        "TOKEN/ETH",
        quote_usd_rate=3000.0,
        unit_multiplier=Decimal("1"),
        now_ts=datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc),
    )
    assert usd_book is not None and raw_book is not None
    assert raw_book.asks[0].price_usd == pytest.approx(0.0021)
    assert usd_book.asks[0].price_usd == pytest.approx(0.0021 * 3000.0)
    assert vol_15m == pytest.approx(0.0020 * 100.0 * 3000.0)


def test_live_caip19_sndkb_eight_x_gap_is_quarantined_without_wallet_exemption() -> None:
    """The 18 leaked TIER_A packets used a CAIP-19 id, so the slug-based tokenized-stock cap missed."""
    flags = detect_price_dislocation_suspect(
        80.34,
        640.55,
        canonical_id="caip19:eip155:56/0x3ee4df61bd4f867e349beae8bfe07bc31b4850fb",
        wallet_status_verified=True,
        sell_vol_15m_usd=92072.0,
    )
    assert "CORP_ACTION_SPLIT_SUSPECT" in flags

    # Drift outside every split band but still >=5x: not face value either.
    drifted = detect_price_dislocation_suspect(
        80.34,
        441.9,
        canonical_id="caip19:eip155:56/0x3ee4df61bd4f867e349beae8bfe07bc31b4850fb",
        wallet_status_verified=True,
        sell_vol_15m_usd=92072.0,
    )
    assert "EXTREME_PRICE_DISLOCATION" in drifted


@pytest.mark.parametrize("liq_usd", [8_800.0, 40_000.0])
def test_pool_stability_tracker_flags_river_v_bounce_and_quarantines(liq_usd: float) -> None:
    tracker = PoolPriceStabilityTracker()
    t0 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)
    pool_key = ("eip155:8453", "pancakeswap", "0xriverpool")

    for idx, px in enumerate((0.9891, 0.5584, 0.7891)):
        quotes = [
            CoarseQuote(
                ts=t0 + timedelta(minutes=idx),
                canonical_id="river",
                symbol="RIVER",
                venue_type="DEX",
                venue_name="pancakeswap",
                venue_key="pancakeswap:eip155:8453",
                chain_id="eip155:8453",
                pool_or_pair="0xRIVERPool",
                price_usd=px,
                liquidity_usd=liq_usd,
                vol_15m_usd=5000.0,
            )
        ]
        unstable = tracker.record_and_detect_unstable(
            quotes,
            now_ts=t0 + timedelta(minutes=idx),
            window_s=360.0,
            reversal_pct=0.20,
            exempt_liquidity_usd=100_000.0,
        )
        if idx < 2:
            assert pool_key not in unstable
        else:
            assert pool_key in unstable

    # Verify downstream scoring classifies UNSTABLE_THIN_POOL_QUOTE as QUARANTINED
    path = CandidatePath(
        ts=t0,
        target_canonical_id="river",
        target_symbol="RIVER",
        route_type="MULTI_HOP",
        path_signature="sig_river",
        path_summary="USDT->ETH->RIVER->USDT",
        hop_count=3,
        leg_count=4,
        estimated_total_duration_s=60,
        coarse_net_spread_pct=0.25,
        raw_spread_pct=0.26,
        entry_venue="binance",
        exit_venue="pancakeswap:eip155:8453",
        legs=[
            PathLegSpec(
                step=1,
                kind="DEX_SWAP",
                venue="pancakeswap",
                chain_id="eip155:8453",
                pair_or_route="RIVER->USDC",
                in_asset_id="river",
                out_asset_id="usd-coin",
                in_symbol="RIVER",
                out_symbol="USDC",
                pool_liquidity_usd=liq_usd,
            )
        ],
    )
    cap = CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=500.0,
                feasible=True,
                net_profit_usd=125.0,
                net_spread_pct=0.25,
            )
        ],
        optimal_size_usd=500.0,
        max_viable_capital_usd=1000.0,
        max_single_profit_usd=125.0,
        sweet_spot_label="MICRO",
    )
    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(20_000.0, 20_000.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier, risk, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=None,
        trigger_net_spread_pct=0.25,
        wallet_status_verified=True,
        estimated_total_duration_s=60,
        max_leg_price_impact_pct=0.005,
        dex_pool_liquidity_usd=liq_usd,
        chain_public_mempool=False,
        dislocation_flags=["UNSTABLE_THIN_POOL_QUOTE"],
        thresholds=ThresholdsConfig(),
    )
    assert tier == "QUARANTINED"
    assert "UNSTABLE_THIN_POOL_QUOTE" in risk.dislocation_flags


def test_pool_stability_tracker_does_not_flag_monotonic_crash_or_deep_pool() -> None:
    tracker = PoolPriceStabilityTracker()
    t0 = datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    # 1. LUNA-style monotonic crash on $40k pool must NOT be quarantined
    for idx, px in enumerate((1.00, 0.70, 0.50)):
        unstable = tracker.record_and_detect_unstable(
            [
                CoarseQuote(
                    ts=t0 + timedelta(minutes=idx),
                    canonical_id="luna",
                    symbol="LUNA",
                    venue_type="DEX",
                    venue_name="raydium",
                    venue_key="raydium:solana:mainnet",
                    chain_id="solana:mainnet",
                    pool_or_pair="LunaPool",
                    price_usd=px,
                    liquidity_usd=40_000.0,
                )
            ],
            now_ts=t0 + timedelta(minutes=idx),
        )
        assert unstable == set()

    # 2. Deep pool (>= $100k) with sharp V bounce must NOT be flagged
    for idx, px in enumerate((1.00, 0.55, 0.85)):
        unstable = tracker.record_and_detect_unstable(
            [
                CoarseQuote(
                    ts=t0 + timedelta(minutes=idx),
                    canonical_id="deep-token",
                    symbol="DEEP",
                    venue_type="DEX",
                    venue_name="uniswap",
                    venue_key="uniswap:eip155:1",
                    chain_id="eip155:1",
                    pool_or_pair="0xDeepPool",
                    price_usd=px,
                    liquidity_usd=250_000.0,
                )
            ],
            now_ts=t0 + timedelta(minutes=idx),
        )
        assert unstable == set()


def test_sanity_guard_flags_cex_cex_2x_split_or_unverified_but_allows_28pct_black_swan() -> None:
    # 2.08x CEX-CEX gap (like OKX vs Binance endurance 0.481x) must be quarantined.
    flags_2x = detect_price_dislocation_suspect(
        0.481,
        1.000,
        canonical_id="endurance",
        wallet_status_verified=True,
        sell_vol_15m_usd=50_000.0,
        has_dex_leg=False,
    )
    assert "CEX_CEX_FALSE_MAPPING_SUSPECT" in flags_2x

    # Unverified 2.3x CEX-CEX gap must also be quarantined.
    flags_unverified = detect_price_dislocation_suspect(
        1.0,
        2.3,
        canonical_id="mystery-coin",
        wallet_status_verified=False,
        sell_vol_15m_usd=50_000.0,
        has_dex_leg=False,
    )
    assert "CEX_CEX_FALSE_MAPPING_SUSPECT" in flags_unverified

    # Legitimate 28% black-swan CEX-CEX gap (S6) must NOT be flagged.
    flags_black_swan = detect_price_dislocation_suspect(
        1.0,
        1.28,
        canonical_id="real-black-swan",
        wallet_status_verified=True,
        sell_vol_15m_usd=50_000.0,
        has_dex_leg=False,
    )
    assert flags_black_swan == []
