from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from arb_monitor.collectors.cex_ccxt import CEXCollector, WalletNetworkState
from arb_monitor.config import CEXVenueConfig
from arb_monitor.engine.sanity_guard import (
    detect_price_dislocation_suspect,
    estimate_mev_exposure,
)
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
