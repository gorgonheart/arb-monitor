from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
import respx

from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.engine.multihop_sim import (
    ResolvedEdgeData,
    simulate_multihop_ladder,
    simulate_multihop_path,
)
from arb_monitor.engine.path_graph import discover_multihop_paths, select_active_hub_ids
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import (
    BridgeQuoteLadder,
    BridgeQuoteTier,
    CoarseQuote,
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
)
from arb_monitor.models.path import CandidatePath, PathLegSpec


def test_dynamic_hub_promotion_beyond_5_core_hubs():
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    mappings = [
        VenueAssetMapping(
            canonical_id="jito-governance-token",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="JTO",
            base_symbol="JTO",
            chain_id="solana:mainnet",
            contract_address="jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL",
            decimals=9,
        ),
        VenueAssetMapping(
            canonical_id="jito-governance-token",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="JTO",
            base_symbol="JTO",
            chain_id="solana:mainnet",
            contract_address="jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL",
            decimals=9,
        ),
        VenueAssetMapping(
            canonical_id="tiny-microcap",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TINY",
            base_symbol="TINY",
            chain_id="solana:mainnet",
            contract_address="TinyMint11111111111111111111111111111111111",
            decimals=6,
        ),
    ]
    quotes = [
        CoarseQuote(
            ts=now,
            canonical_id="jito-governance-token",
            symbol="JTO",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="JTO/USDT",
            price_usd=3.0,
            bid_usd=2.999,
            ask_usd=3.001,
            volume_24h_usd=5_500_000.0,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="jito-governance-token",
            symbol="JTO",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="solana:mainnet:raydium",
            chain_id="solana:mainnet",
            pool_or_pair="pool_jto",
            price_usd=3.0,
            volume_24h_usd=2_500_000.0,
            liquidity_usd=900_000.0,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="tiny-microcap",
            symbol="TINY",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="solana:mainnet:raydium",
            chain_id="solana:mainnet",
            pool_or_pair="pool_tiny",
            price_usd=0.05,
            volume_24h_usd=50_000.0,
            liquidity_usd=25_000.0,
        ),
    ]

    hub_ids = select_active_hub_ids(
        quotes,
        mappings,
        core_hub_symbols=["USDT", "USDC", "SOL", "ETH", "BTC", "BNB"],
        enable_dynamic_hubs=True,
        hub_min_volume_24h_usd=5_000_000.0,
        hub_min_dex_liquidity_usd=500_000.0,
        max_dynamic_hubs=20,
    )
    assert "jito-governance-token" in hub_ids
    assert "tiny-microcap" not in hub_ids


def test_discover_4_leg_crosschain_dex_bridge_cex_and_hub_bypass_paths():
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))

    base_usdc = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
    base_aero = "0x940181a94a35a4569e4529a3cdfb74e38fd98631"
    arb_aero = "0x940181a94a35a4569e4529a3cdfb74e38fd98999"
    sol_usdt = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
    sol_wsol = "So11111111111111111111111111111111111111112"
    sol_popcat = "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr"

    mappings = [
        # (a) DEX(Base) -> Bridge(Base->Arb) -> Deposit(OKX) -> Sell(OKX)
        VenueAssetMapping(
            canonical_id="usd-coin",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="USDC",
            base_symbol="USDC",
            chain_id="eip155:8453",
            contract_address=base_usdc,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="aerodrome-finance",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="AERO",
            base_symbol="AERO",
            chain_id="eip155:8453",
            contract_address=base_aero,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="aerodrome-finance",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="AERO",
            base_symbol="AERO",
            chain_id="eip155:42161",
            contract_address=arb_aero,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="aerodrome-finance",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="AERO",
            base_symbol="AERO",
            chain_id="eip155:42161",
            contract_address=arb_aero,
            decimals=18,
            deposit_enabled=True,
            withdraw_enabled=True,
        ),
        # (b) CEX(Binance USDT->SOL) -> Withdraw SOL -> DEX(Raydium SOL->POPCAT) -> Deposit(Gate) -> Sell(Gate POPCAT/USDT)
        VenueAssetMapping(
            canonical_id="tether",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="USDT",
            base_symbol="USDT",
            chain_id="solana:mainnet",
            contract_address=sol_usdt,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="solana",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="SOL",
            base_symbol="SOL",
            chain_id="solana:mainnet",
            contract_address=sol_wsol,
            decimals=9,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=0.005,
        ),
        VenueAssetMapping(
            canonical_id="solana",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="SOL",
            base_symbol="SOL",
            chain_id="solana:mainnet",
            contract_address=sol_wsol,
            decimals=9,
        ),
        VenueAssetMapping(
            canonical_id="popcat",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="POPCAT",
            base_symbol="POPCAT",
            chain_id="solana:mainnet",
            contract_address=sol_popcat,
            decimals=9,
        ),
        VenueAssetMapping(
            canonical_id="popcat",
            venue_type="CEX",
            venue_name="gate",
            venue_symbol="POPCAT",
            base_symbol="POPCAT",
            chain_id="solana:mainnet",
            contract_address=sol_popcat,
            decimals=9,
            deposit_enabled=True,
            withdraw_enabled=True,
        ),
    ]

    quotes = [
        # (a) AERO on Base DEX ($1.00) -> Bridge Base->Arb -> OKX ($1.28)
        CoarseQuote(
            ts=now,
            canonical_id="aerodrome-finance",
            symbol="AERO",
            venue_type="DEX",
            venue_name="aerodrome",
            venue_key="eip155:8453:aerodrome",
            chain_id="eip155:8453",
            pool_or_pair="pool_aero_base",
            price_usd=1.00,
            volume_24h_usd=500_000.0,
            liquidity_usd=250_000.0,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="aerodrome-finance",
            symbol="AERO",
            venue_type="CEX",
            venue_name="okx",
            venue_key="okx",
            pool_or_pair="AERO/USDT",
            price_usd=1.28,
            bid_usd=1.28,
            ask_usd=1.282,
            volume_24h_usd=800_000.0,
            deposit_ok=True,
            withdraw_ok=True,
        ),
        # (b) SOL hub ($150 on Binance, $150 on Solana) + POPCAT ($0.50 on Raydium vs $0.65 on Gate)
        CoarseQuote(
            ts=now,
            canonical_id="solana",
            symbol="SOL",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="SOL/USDT",
            price_usd=150.0,
            bid_usd=149.95,
            ask_usd=150.0,
            volume_24h_usd=100_000_000.0,
            deposit_ok=True,
            withdraw_ok=True,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="solana",
            symbol="SOL",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="solana:mainnet:raydium",
            chain_id="solana:mainnet",
            pool_or_pair="pool_sol_usdc",
            price_usd=150.0,
            volume_24h_usd=50_000_000.0,
            liquidity_usd=10_000_000.0,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="popcat",
            symbol="POPCAT",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="solana:mainnet:raydium",
            chain_id="solana:mainnet",
            pool_or_pair="pool_popcat_sol",
            price_usd=0.50,
            volume_24h_usd=600_000.0,
            liquidity_usd=300_000.0,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="popcat",
            symbol="POPCAT",
            venue_type="CEX",
            venue_name="gate",
            venue_key="gate",
            pool_or_pair="POPCAT/USDT",
            price_usd=0.65,
            bid_usd=0.65,
            ask_usd=0.652,
            volume_24h_usd=900_000.0,
            deposit_ok=True,
            withdraw_ok=True,
        ),
    ]

    paths = discover_multihop_paths(
        quotes,
        mappings,
        reg,
        cex_taker_fees={"binance": 0.001, "okx": 0.001, "gate": 0.002},
        core_hub_symbols=["USDT", "USDC", "SOL", "ETH", "BTC", "BNB"],
        max_transform_hops=4,
        max_total_legs=6,
        min_coarse_net_spread_pct=0.12,
        max_total_path_duration_s=900,
    )

    aero_bridge_paths = [
        p
        for p in paths
        if p.target_canonical_id == "aerodrome-finance"
        and any(l.kind == "CROSSCHAIN_BRIDGE" for l in p.legs)
    ]
    assert len(aero_bridge_paths) >= 1
    assert aero_bridge_paths[0].hop_count <= 4
    assert aero_bridge_paths[0].leg_count <= 6

    popcat_hub_paths = [
        p
        for p in paths
        if p.target_canonical_id == "popcat"
        and any(l.kind == "ONCHAIN_WITHDRAW" and l.in_symbol == "SOL" for l in p.legs)
        and any(l.kind == "DEX_SWAP" and l.in_symbol == "SOL" and l.out_symbol == "POPCAT" for l in p.legs)
    ]
    assert len(popcat_hub_paths) >= 1
    assert popcat_hub_paths[0].hop_count <= 4
    assert popcat_hub_paths[0].leg_count <= 6


def test_simulate_multihop_rejects_slow_canonical_bridge_and_total_latency():
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="token-x",
        target_symbol="TOKX",
        route_type="MULTI_HOP",
        path_signature="sig_bridge",
        path_summary="DEX(Base) -> Bridge(Base->Arb) -> OKX",
        hop_count=3,
        leg_count=4,
        estimated_total_duration_s=150,
        coarse_net_spread_pct=0.40,
        raw_spread_pct=0.45,
        entry_venue="eip155:8453:aerodrome",
        exit_venue="okx",
        legs=[
            PathLegSpec(
                step=1,
                kind="DEX_SWAP",
                venue="aerodrome",
                chain_id="eip155:8453",
                pair_or_route="USDC->TOKX",
                in_asset_id="usd-coin",
                out_asset_id="token-x",
                in_symbol="USDC",
                out_symbol="TOKX",
                in_contract="0xusdc",
                out_contract="0xtokx_base",
                in_decimals=6,
                out_decimals=18,
                estimated_seconds=5,
            ),
            PathLegSpec(
                step=2,
                kind="CROSSCHAIN_BRIDGE",
                venue="lifi",
                chain_id="eip155:8453",
                dest_chain_id="eip155:42161",
                pair_or_route="eip155:8453->eip155:42161",
                in_asset_id="token-x",
                out_asset_id="token-x",
                in_symbol="TOKX",
                out_symbol="TOKX",
                in_contract="0xtokx_base",
                out_contract="0xtokx_arb",
                in_decimals=18,
                out_decimals=18,
                estimated_seconds=120,
            ),
            PathLegSpec(
                step=3,
                kind="ONCHAIN_DEPOSIT",
                venue="okx",
                chain_id="eip155:42161",
                pair_or_route="deposit:TOKX",
                in_asset_id="token-x",
                out_asset_id="token-x",
                in_symbol="TOKX",
                out_symbol="TOKX",
                in_contract="0xtokx_arb",
                out_contract="0xtokx_arb",
                estimated_seconds=60,
            ),
            PathLegSpec(
                step=4,
                kind="CEX_SPOT_SELL",
                venue="okx",
                pair_or_route="TOKX/USDT",
                in_asset_id="token-x",
                out_asset_id="tether",
                in_symbol="TOKX",
                out_symbol="USDT",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
        ],
    )

    slow_bridge_edges = ResolvedEdgeData(
        dex_ladders={
            ("eip155:8453", "0xusdc", "0xtokx_base"): DexQuoteLadder(
                chain_id="eip155:8453",
                token_address="0xtokx_base",
                side="BUY",
                tiers=[DexQuoteTier(amount_in=500.0, amount_out=500.0, gas_cost_usd=0.2)],
            )
        },
        bridge_ladders={
            ("eip155:8453", "eip155:42161", "0xtokx_base", "0xtokx_arb"): BridgeQuoteLadder(
                from_chain_id="eip155:8453",
                to_chain_id="eip155:42161",
                tiers=[
                    BridgeQuoteTier(
                        amount_in_tokens=500.0,
                        to_amount_tokens=499.0,
                        bridge_fee_usd=2.0,
                        gas_cost_usd=0.5,
                        estimated_seconds=1800,  # 30 minutes > 600s ceiling
                    )
                ],
            )
        },
        cex_books_usd={
            ("okx", "TOKX/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="okx",
                symbol="TOKX/USDT",
                bids=[OrderBookLevel(price_usd=1.40, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=1.41, qty=1000.0)],
            )
        },
    )

    res_slow = simulate_multihop_path(
        500.0, path, slow_bridge_edges, max_single_bridge_seconds=600, max_total_path_duration_s=900
    )
    assert res_slow.simulation.feasible is False
    assert res_slow.simulation.infeasible_reason == "bridge_latency_exceeded"

    # Also test 7-day canonical bridge
    seven_day_edges = slow_bridge_edges.model_copy(deep=True)
    seven_day_edges.bridge_ladders[
        ("eip155:8453", "eip155:42161", "0xtokx_base", "0xtokx_arb")
    ].tiers[0].estimated_seconds = 604800
    res_7d = simulate_multihop_path(
        500.0, path, seven_day_edges, max_single_bridge_seconds=600, max_total_path_duration_s=900
    )
    assert res_7d.simulation.feasible is False
    assert res_7d.simulation.infeasible_reason == "bridge_latency_exceeded"

    # Fast bridge (500s <= 600s) but cumulative path duration > 900s (e.g. deposit 450s -> total 957s)
    total_slow_path = path.model_copy(deep=True)
    total_slow_path.legs[2].estimated_seconds = 450
    fast_bridge_edges = slow_bridge_edges.model_copy(deep=True)
    fast_bridge_edges.bridge_ladders[
        ("eip155:8453", "eip155:42161", "0xtokx_base", "0xtokx_arb")
    ].tiers[0].estimated_seconds = 500
    res_total = simulate_multihop_path(
        500.0,
        total_slow_path,
        fast_bridge_edges,
        max_single_bridge_seconds=600,
        max_total_path_duration_s=900,
    )
    assert res_total.simulation.feasible is False
    assert res_total.simulation.infeasible_reason == "path_latency_exceeded"


def test_simulate_multihop_non_usd_cross_pair_exact_quote_book():
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    # USDT -> ETH (Binance ETH/USDT at $2000/ETH) -> TOKEN (Binance TOKEN/ETH at 0.005 ETH/TOKEN)
    # -> Withdraw TOKEN (fee 1.0 TOKEN) -> DEX Sell TOKEN -> USDC (at $13/TOKEN -> $10/ETH equiv)
    path = CandidatePath(
        ts=now,
        target_canonical_id="tok-eth",
        target_symbol="TOK",
        route_type="MULTI_HOP",
        path_signature="sig_cross_pair",
        path_summary="USDT->ETH(Binance)->TOK(Binance TOK/ETH)->DEX(Base TOK->USDC)",
        hop_count=3,
        leg_count=4,
        estimated_total_duration_s=54,
        coarse_net_spread_pct=0.28,
        raw_spread_pct=0.30,
        entry_venue="binance",
        exit_venue="eip155:8453:aerodrome",
        legs=[
            PathLegSpec(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="ETH/USDT",
                in_asset_id="tether",
                out_asset_id="ethereum",
                in_symbol="USDT",
                out_symbol="ETH",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=2,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="TOK/ETH",
                in_asset_id="ethereum",
                out_asset_id="tok-eth",
                in_symbol="ETH",
                out_symbol="TOK",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=3,
                kind="ONCHAIN_WITHDRAW",
                venue="binance",
                chain_id="eip155:8453",
                pair_or_route="withdraw:TOK",
                in_asset_id="tok-eth",
                out_asset_id="tok-eth",
                in_symbol="TOK",
                out_symbol="TOK",
                in_contract="0xtok",
                out_contract="0xtok",
                fixed_fee_tokens=1.0,
                min_amount_tokens=5.0,
                estimated_seconds=45,
            ),
            PathLegSpec(
                step=4,
                kind="DEX_SWAP",
                venue="aerodrome",
                chain_id="eip155:8453",
                pair_or_route="TOK->USDC",
                in_asset_id="tok-eth",
                out_asset_id="usd-coin",
                in_symbol="TOK",
                out_symbol="USDC",
                in_contract="0xtok",
                out_contract="0xusdc",
                estimated_seconds=5,
            ),
        ],
    )

    # Note: USD book for TOK/ETH is deliberately different from raw quote book!
    # Raw book price is 0.005 ETH per TOK (so 0.4995 ETH buys 99.9 TOK gross -> 99.8001 TOK net).
    edge_data = ResolvedEdgeData(
        cex_books_usd={
            ("binance", "ETH/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="ETH/USDT",
                bids=[OrderBookLevel(price_usd=1999.0, qty=100.0)],
                asks=[OrderBookLevel(price_usd=2000.0, qty=100.0)],
            ),
            ("binance", "TOK/ETH"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/ETH",
                bids=[OrderBookLevel(price_usd=9.9, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=10.0, qty=1000.0)],
            ),
        },
        cex_books_raw={
            ("binance", "TOK/ETH"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/ETH",
                bids=[OrderBookLevel(price_usd=0.00495, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=0.005, qty=1000.0)],
            )
        },
        dex_ladders={
            ("eip155:8453", "0xtok", "0xusdc"): DexQuoteLadder(
                chain_id="eip155:8453",
                token_address="0xtok",
                side="SELL",
                tiers=[
                    DexQuoteTier(amount_in=50.0, amount_out=650.0, gas_cost_usd=0.25),
                    DexQuoteTier(amount_in=150.0, amount_out=1950.0, gas_cost_usd=0.25),
                ],
            )
        },
    )

    sim = simulate_multihop_path(1000.0, path, edge_data, leg_slippage_guard_bps=100)
    assert sim.simulation.feasible is True
    assert len(sim.leg_results) == 4
    # Leg 1: 1000 / 2000 * 0.999 = 0.4995 ETH
    assert sim.leg_results[0].out_amount == pytest.approx(0.4995)
    assert sim.leg_results[0].min_out_amount == pytest.approx(0.4995 * 0.99)
    # Leg 2: 0.4995 ETH / 0.005 ETH/TOK * 0.999 = 99.8001 TOK
    assert sim.leg_results[1].in_amount == pytest.approx(0.4995)
    assert sim.leg_results[1].out_amount == pytest.approx(99.8001)
    assert sim.leg_results[1].min_out_amount == pytest.approx(99.8001 * 0.99)
    # Leg 3: withdraw deducts 1.0 TOK -> 98.8001 TOK
    assert sim.leg_results[2].out_amount == pytest.approx(98.8001)
    # Leg 4: 98.8001 * 13.0 = 1284.4013 USDC
    assert sim.leg_results[3].out_amount == pytest.approx(98.8001 * 13.0)
    assert sim.leg_results[3].min_out_amount == pytest.approx(98.8001 * 13.0 * 0.99)
    assert sim.simulation.v_out_usd == pytest.approx(98.8001 * 13.0)
    assert sim.simulation.net_profit_usd > 280.0

    ladder_sims = simulate_multihop_ladder(path, edge_data, ladder_usd=(500.0, 1000.0))
    assert len(ladder_sims) == 2


@pytest.mark.asyncio
async def test_dex_quote_collector_fetch_pair_ladder():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    sol_chain = reg.get_chain("solana:mainnet")
    assert sol_chain is not None

    with respx.mock(assert_all_called=True) as mock_http:
        mock_http.get(
            "https://lite-api.jup.ag/swap/v1/quote",
            params={
                "inputMint": "So11111111111111111111111111111111111111112",
                "outputMint": "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
                "amount": str(int(round(1.0 * 10**9))),
                "slippageBps": 50,
            },
        ).mock(return_value=httpx.Response(200, json={"outAmount": str(300 * 10**9), "prioritizationFeeUsd": 0.01}))

        async with httpx.AsyncClient() as client:
            collector = DexQuoteCollector(client=client, owns_client=False)
            ladder = await collector.fetch_pair_ladder(
                sol_chain,
                from_token="So11111111111111111111111111111111111111112",
                from_decimals=9,
                to_token="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
                to_decimals=9,
                anchor_inputs=[1.0],
                side="BUY",
            )
    assert ladder is not None
    assert len(ladder.tiers) == 1
    assert ladder.tiers[0].amount_out == pytest.approx(300.0)


def test_cex_non_usd_pair_computes_trading_fee_usd_and_queue_slippage():
    now = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="tok-eth",
        target_symbol="TOK",
        route_type="MULTI_HOP",
        path_signature="sig_non_usd_cost",
        path_summary="USDT->ETH->TOK->USDT",
        hop_count=3,
        leg_count=3,
        estimated_total_duration_s=6,
        coarse_net_spread_pct=0.10,
        raw_spread_pct=0.11,
        entry_venue="binance",
        exit_venue="binance",
        legs=[
            PathLegSpec(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="ETH/USDT",
                in_asset_id="tether",
                out_asset_id="ethereum",
                in_symbol="USDT",
                out_symbol="ETH",
                fee_rate=0.001,
                estimated_seconds=2,
                vol_15m_usd=200_000.0,
            ),
            PathLegSpec(
                step=2,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="TOK/ETH",
                in_asset_id="ethereum",
                out_asset_id="tok-eth",
                in_symbol="ETH",
                out_symbol="TOK",
                fee_rate=0.001,
                estimated_seconds=2,
                vol_15m_usd=20_000.0,
            ),
            PathLegSpec(
                step=3,
                kind="CEX_SPOT_SELL",
                venue="binance",
                pair_or_route="TOK/USDT",
                in_asset_id="tok-eth",
                out_asset_id="tether",
                in_symbol="TOK",
                out_symbol="USDT",
                fee_rate=0.001,
                estimated_seconds=2,
                vol_15m_usd=50_000.0,
            ),
        ],
    )
    edge_data = ResolvedEdgeData(
        cex_books_usd={
            ("binance", "ETH/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="ETH/USDT",
                bids=[OrderBookLevel(price_usd=1999.0, qty=100.0)],
                asks=[OrderBookLevel(price_usd=2000.0, qty=100.0)],
            ),
            ("binance", "TOK/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/USDT",
                bids=[OrderBookLevel(price_usd=11.0, qty=500.0)],
                asks=[OrderBookLevel(price_usd=11.1, qty=500.0)],
            ),
        },
        cex_books_raw={
            ("binance", "TOK/ETH"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/ETH",
                bids=[OrderBookLevel(price_usd=0.00495, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=0.005, qty=1000.0)],
            )
        },
        quote_usd_rates={"ETH": 2000.0},
    )

    sim = simulate_multihop_path(1000.0, path, edge_data)
    assert sim.simulation.feasible is True
    # Non-USD leg (TOK/ETH) must compute nonzero USD trading fee (~$0.999) and queue slippage
    leg2 = sim.leg_results[1]
    assert leg2.trading_fee_usd == pytest.approx(0.4995 * 2000.0 * 0.001, rel=1e-4)
    assert leg2.estimated_slippage_usd > 0.0
    assert leg2.fee_usd == pytest.approx(leg2.trading_fee_usd + leg2.gas_fee_usd + leg2.estimated_slippage_usd)
    assert sim.simulation.total_trading_fee_usd > 2.5
    assert sim.simulation.total_slippage_usd > 0.0
    # Extra queue slippage is deducted from net_profit_usd
    assert sim.simulation.net_profit_usd < (sim.simulation.v_out_usd - 1000.0)


def test_dex_swap_deducts_real_gas_fallback_and_liquidity_slippage_without_double_counting_lp_fee():
    now = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="tok",
        target_symbol="TOK",
        route_type="CEX_DEX",
        path_signature="sig_dex_cost",
        path_summary="USDT->TOK(DEX)->USDT(CEX)",
        hop_count=2,
        leg_count=2,
        estimated_total_duration_s=17,
        coarse_net_spread_pct=0.12,
        raw_spread_pct=0.13,
        entry_venue="uniswap",
        exit_venue="binance",
        legs=[
            PathLegSpec(
                step=1,
                kind="DEX_SWAP",
                venue="uniswap",
                chain_id="eip155:1",
                pair_or_route="USDC->TOK",
                in_asset_id="usd-coin",
                out_asset_id="tok",
                in_symbol="USDC",
                out_symbol="TOK",
                in_contract="0xusdc",
                out_contract="0xtok",
                fee_rate=0.003,
                estimated_gas_usd=0.0,
                estimated_seconds=15,
                pool_liquidity_usd=25_000.0,
            ),
            PathLegSpec(
                step=2,
                kind="CEX_SPOT_SELL",
                venue="binance",
                pair_or_route="TOK/USDT",
                in_asset_id="tok",
                out_asset_id="tether",
                in_symbol="TOK",
                out_symbol="USDT",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
        ],
    )
    edge_data = ResolvedEdgeData(
        dex_ladders={
            ("eip155:1", "0xusdc", "0xtok"): DexQuoteLadder(
                chain_id="eip155:1",
                token_address="0xtok",
                side="BUY",
                tiers=[DexQuoteTier(amount_in=500.0, amount_out=500.0, gas_cost_usd=0.0)],
                quote_includes_dex_fee=True,
            )
        },
        cex_books_usd={
            ("binance", "TOK/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/USDT",
                bids=[OrderBookLevel(price_usd=1.15, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=1.16, qty=1000.0)],
            )
        },
        swap_gas_by_chain={"eip155:1": 4.50},
    )

    sim = simulate_multihop_path(500.0, path, edge_data)
    assert sim.simulation.feasible is True
    dex_leg = sim.leg_results[0]
    assert dex_leg.gas_fee_usd == pytest.approx(4.50)
    assert dex_leg.trading_fee_usd == pytest.approx(500.0 * 0.003)
    assert dex_leg.estimated_slippage_usd > 0.0
    # LP fee ($1.50) is ALREADY inside quote_includes_dex_fee=True, so total_fixed_cost_usd
    # must include gas ($4.50) + liquidity slippage penalty, NOT double-count LP fee ($1.50).
    assert sim.simulation.total_fixed_cost_usd == pytest.approx(4.50 + dex_leg.estimated_slippage_usd, rel=1e-4)
    assert sim.simulation.total_gas_fee_usd == pytest.approx(4.50)


def test_onchain_withdraw_and_deposit_account_for_fixed_fee_usd_and_transfer_gas():
    now = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="tok",
        target_symbol="TOK",
        route_type="CEX_CEX",
        path_signature="sig_wd_dp_cost",
        path_summary="USDT->TOK(binance)->WD->DP->USDT(okx)",
        hop_count=2,
        leg_count=4,
        estimated_total_duration_s=120,
        coarse_net_spread_pct=0.10,
        raw_spread_pct=0.11,
        entry_venue="binance",
        exit_venue="okx",
        legs=[
            PathLegSpec(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="TOK/USDT",
                in_asset_id="tether",
                out_asset_id="tok",
                in_symbol="USDT",
                out_symbol="TOK",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=2,
                kind="ONCHAIN_WITHDRAW",
                venue="binance",
                chain_id="eip155:1",
                pair_or_route="withdraw:TOK",
                in_asset_id="tok",
                out_asset_id="tok",
                in_symbol="TOK",
                out_symbol="TOK",
                fixed_fee_tokens=2.0,
                min_amount_tokens=5.0,
                estimated_gas_usd=0.0,
                estimated_seconds=60,
                wallet_status_verified=True,
            ),
            PathLegSpec(
                step=3,
                kind="ONCHAIN_DEPOSIT",
                venue="okx",
                chain_id="eip155:1",
                pair_or_route="deposit:TOK",
                in_asset_id="tok",
                out_asset_id="tok",
                in_symbol="TOK",
                out_symbol="TOK",
                estimated_gas_usd=0.0,
                estimated_seconds=56,
                wallet_status_verified=True,
            ),
            PathLegSpec(
                step=4,
                kind="CEX_SPOT_SELL",
                venue="okx",
                pair_or_route="TOK/USDT",
                in_asset_id="tok",
                out_asset_id="tether",
                in_symbol="TOK",
                out_symbol="USDT",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
        ],
    )
    edge_data = ResolvedEdgeData(
        cex_books_usd={
            ("binance", "TOK/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/USDT",
                bids=[OrderBookLevel(price_usd=1.99, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=2.00, qty=1000.0)],
            ),
            ("okx", "TOK/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="okx",
                symbol="TOK/USDT",
                bids=[OrderBookLevel(price_usd=2.30, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=2.31, qty=1000.0)],
            ),
        },
        token_prices_usd={"tok": 2.00},
        transfer_gas_by_chain={"eip155:1": 1.80},
    )

    sim = simulate_multihop_path(500.0, path, edge_data)
    assert sim.simulation.feasible is True
    wd_leg = sim.leg_results[1]
    dp_leg = sim.leg_results[2]
    # Withdraw: 2.0 TOK * $2.00 = $4.00 recorded in gas_fee_usd (not double-counted in fixed_cost)
    assert wd_leg.gas_fee_usd == pytest.approx(4.00)
    assert wd_leg.fee_usd == pytest.approx(4.00)
    # Deposit: transfer gas $1.80 recorded in gas_fee_usd AND deducted via total_fixed_cost_usd
    assert dp_leg.gas_fee_usd == pytest.approx(1.80)
    assert dp_leg.fee_usd == pytest.approx(1.80)
    assert sim.simulation.total_fixed_cost_usd == pytest.approx(1.80)
    assert sim.simulation.total_gas_fee_usd == pytest.approx(5.80)


def test_bridge_leg_derives_implied_fee_when_lifi_fee_costs_empty():
    now = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="tok",
        target_symbol="TOK",
        route_type="DEX_DEX_CROSSCHAIN",
        path_signature="sig_bridge_implied",
        path_summary="USDC->TOK(base)->BRIDGE->TOK->USDC(arb)",
        hop_count=3,
        leg_count=3,
        estimated_total_duration_s=130,
        coarse_net_spread_pct=0.10,
        raw_spread_pct=0.11,
        entry_venue="aerodrome",
        exit_venue="uniswap",
        legs=[
            PathLegSpec(
                step=1,
                kind="DEX_SWAP",
                venue="aerodrome",
                chain_id="eip155:8453",
                pair_or_route="USDC->TOK",
                in_asset_id="usd-coin",
                out_asset_id="tok",
                in_symbol="USDC",
                out_symbol="TOK",
                in_contract="0xusdc_b",
                out_contract="0xtok_b",
                estimated_gas_usd=0.03,
                estimated_seconds=5,
            ),
            PathLegSpec(
                step=2,
                kind="CROSSCHAIN_BRIDGE",
                venue="lifi",
                chain_id="eip155:8453",
                dest_chain_id="eip155:42161",
                pair_or_route="eip155:8453->eip155:42161",
                in_asset_id="tok",
                out_asset_id="tok",
                in_symbol="TOK",
                out_symbol="TOK",
                in_contract="0xtok_b",
                out_contract="0xtok_a",
                estimated_seconds=120,
            ),
            PathLegSpec(
                step=3,
                kind="DEX_SWAP",
                venue="uniswap",
                chain_id="eip155:42161",
                pair_or_route="TOK->USDC",
                in_asset_id="tok",
                out_asset_id="usd-coin",
                in_symbol="TOK",
                out_symbol="USDC",
                in_contract="0xtok_a",
                out_contract="0xusdc_a",
                estimated_gas_usd=0.08,
                estimated_seconds=5,
            ),
        ],
    )
    edge_data = ResolvedEdgeData(
        dex_ladders={
            ("eip155:8453", "0xusdc_b", "0xtok_b"): DexQuoteLadder(
                chain_id="eip155:8453",
                token_address="0xtok_b",
                side="BUY",
                tiers=[DexQuoteTier(amount_in=500.0, amount_out=500.0, gas_cost_usd=0.03)],
            ),
            ("eip155:42161", "0xtok_a", "0xusdc_a"): DexQuoteLadder(
                chain_id="eip155:42161",
                token_address="0xtok_a",
                side="SELL",
                tiers=[DexQuoteTier(amount_in=495.0, amount_out=560.0, gas_cost_usd=0.08)],
            ),
        },
        bridge_ladders={
            ("eip155:8453", "eip155:42161", "0xtok_b", "0xtok_a"): BridgeQuoteLadder(
                from_chain_id="eip155:8453",
                to_chain_id="eip155:42161",
                tiers=[
                    BridgeQuoteTier(
                        amount_in_tokens=500.0,
                        to_amount_tokens=495.0,
                        bridge_fee_usd=0.0,
                        gas_cost_usd=0.50,
                        estimated_seconds=120,
                    )
                ],
            )
        },
        token_prices_usd={"tok": 1.0},
    )

    sim = simulate_multihop_path(500.0, path, edge_data)
    assert sim.simulation.feasible is True
    br_leg = sim.leg_results[1]
    # 5 TOK bridge haircut * $1 - $0.50 gas = $4.50 implied bridge fee (not double-counted in fixed cost)
    assert br_leg.trading_fee_usd == pytest.approx(4.50)
    assert br_leg.gas_fee_usd == pytest.approx(0.50)
    assert sim.simulation.total_fixed_cost_usd == pytest.approx(0.03 + 0.50 + 0.08)


def test_discover_multihop_paths_truncates_cleanly_on_search_timeout_and_returns_partial_best():
    now = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))

    quotes: list[CoarseQuote] = []
    mappings: list[VenueAssetMapping] = []
    for i in range(6):
        cid = f"tok-{i}"
        sym = f"TOK{i}"
        mint = f"Mint{i}1111111111111111111111111111111111111"
        quotes.extend(
            [
                CoarseQuote(
                    ts=now,
                    canonical_id=cid,
                    symbol=sym,
                    venue_type="CEX",
                    venue_name="binance",
                    venue_key="binance",
                    pool_or_pair=f"{sym}/USDT",
                    price_usd=1.0,
                    ask_usd=1.0,
                    bid_usd=0.999,
                    volume_24h_usd=500_000.0,
                    vol_15m_usd=20_000.0,
                ),
                CoarseQuote(
                    ts=now,
                    canonical_id=cid,
                    symbol=sym,
                    venue_type="DEX",
                    venue_name="raydium",
                    venue_key="raydium:solana:mainnet",
                    chain_id="solana:mainnet",
                    pool_or_pair=f"{sym}/USDC",
                    price_usd=1.20 + i * 0.01,
                    bid_usd=1.20 + i * 0.01,
                    ask_usd=1.21 + i * 0.01,
                    liquidity_usd=200_000.0,
                    volume_24h_usd=500_000.0,
                    vol_15m_usd=20_000.0,
                ),
            ]
        )
        mappings.extend(
            [
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"{sym}/USDT",
                    base_symbol=sym,
                    chain_id="solana:mainnet",
                    contract_address=mint,
                    decimals=9,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee_tokens=0.1,
                    wallet_status_verified=True,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="DEX",
                    venue_name="raydium",
                    venue_symbol=sym,
                    base_symbol=sym,
                    chain_id="solana:mainnet",
                    contract_address=mint,
                    decimals=9,
                    wallet_status_verified=True,
                ),
            ]
        )

    # Synthetic clock advances past the 1.0s budget after several expansions so at least 1 path
    # is discovered before truncation kicks in.
    ticks = iter([100.0, 100.1, 100.2, 100.3, 100.4, 100.5, 101.5, 102.0, 103.0])
    last_t = [100.0]

    def fake_clock() -> float:
        try:
            last_t[0] = next(ticks)
        except StopIteration:
            last_t[0] += 1.0
        return last_t[0]

    stats: dict = {}
    partial = discover_multihop_paths(
        quotes,
        mappings,
        reg,
        cex_taker_fees={"binance": 0.001},
        core_hub_symbols=("USDT", "USDC", "SOL"),
        min_coarse_net_spread_pct=0.05,
        max_paths=25,
        max_search_seconds=1.0,
        search_stats=stats,
        _clock=fake_clock,
        _deadline_check_interval=1,
    )
    assert stats["truncated"] is True
    assert stats["expansions"] > 0
    assert len(partial) >= 1
    assert len(partial) < 6
