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
