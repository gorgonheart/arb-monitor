from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from arb_monitor.engine import (
    ExecutionContext,
    compute_capacity_profile,
    compute_stability_metrics,
    normalize_cex_ticker_to_coarse_quote,
    normalize_orderbook_snapshot,
    scan_coarse_candidates,
    simulate_ladder,
    simulate_net_spread,
)
from arb_monitor.models import (
    BridgeQuoteLadder,
    BridgeQuoteTier,
    CoarseQuote,
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
    SecurityReport,
    SpreadSimulation,
    VenueAssetMapping,
)

NOW = datetime(2026, 11, 26, 12, 0, tzinfo=timezone.utc)


def test_normalizer_1000pepe_scales_price_down_and_book_qty_up():
    quote = normalize_cex_ticker_to_coarse_quote(
        ts=NOW,
        canonical_id="pepe",
        base_symbol="PEPE",
        venue_name="binance",
        pair_symbol="1000PEPE/USDT",
        quote_currency="usdt",
        last_price=0.010,
        bid_price=0.0099,
        ask_price=0.0101,
        quote_volume_24h=250_000.0,
        base_volume_24h=25_000_000.0,
        quote_usd_rates={"USDT": 1.0},
        unit_multiplier=Decimal("1000"),
        deposit_ok=True,
        withdraw_ok=True,
    )
    assert quote is not None
    assert quote.venue_type == "CEX"
    assert quote.venue_key == "binance"
    assert quote.chain_id is None
    assert quote.pool_or_pair == "1000PEPE/USDT"
    assert quote.price_usd == pytest.approx(0.000010)
    assert quote.bid_usd == pytest.approx(0.0000099)
    assert quote.ask_usd == pytest.approx(0.0000101)
    assert quote.volume_24h_usd == pytest.approx(250_000.0)

    # Fallback to base_volume_24h when quote_volume_24h is missing
    quote_base_vol = normalize_cex_ticker_to_coarse_quote(
        ts=NOW,
        canonical_id="pepe",
        base_symbol="PEPE",
        venue_name="okx",
        pair_symbol="1000PEPE/ETH",
        quote_currency="ETH",
        last_price=0.000005,
        bid_price=None,
        ask_price=None,
        quote_volume_24h=None,
        base_volume_24h=1_000_000.0,
        quote_usd_rates={"ETH": 2000.0},
        unit_multiplier=Decimal("1000"),
    )
    assert quote_base_vol is not None
    assert quote_base_vol.price_usd == pytest.approx(0.000010)
    assert quote_base_vol.volume_24h_usd == pytest.approx(10_000.0)

    # Missing/non-positive rate or last_price returns None
    assert (
        normalize_cex_ticker_to_coarse_quote(
            ts=NOW,
            canonical_id="pepe",
            base_symbol="PEPE",
            venue_name="binance",
            pair_symbol="1000PEPE/FOO",
            quote_currency="FOO",
            last_price=0.01,
            bid_price=None,
            ask_price=None,
            quote_volume_24h=100.0,
            base_volume_24h=None,
            quote_usd_rates={"USDT": 1.0},
            unit_multiplier=Decimal("1000"),
        )
        is None
    )
    assert (
        normalize_cex_ticker_to_coarse_quote(
            ts=NOW,
            canonical_id="pepe",
            base_symbol="PEPE",
            venue_name="binance",
            pair_symbol="1000PEPE/USDT",
            quote_currency="USDT",
            last_price=0.0,
            bid_price=None,
            ask_price=None,
            quote_volume_24h=100.0,
            base_volume_24h=None,
            quote_usd_rates={"USDT": 1.0},
            unit_multiplier=Decimal("1000"),
        )
        is None
    )

    book = normalize_orderbook_snapshot(
        ts=NOW,
        venue_name="binance",
        symbol="1000PEPE/USDT",
        raw_bids=[(0.0098, 20_000.0), (0.0099, 50_000.0), (0.0, 100.0)],
        raw_asks=[(0.0102, 10_000.0), (0.0100, 50_000.0), (0.0101, -5.0)],
        quote_usd_rate=1.0,
        unit_multiplier=Decimal("1000"),
    )
    assert len(book.bids) == 2
    assert book.bids[0].price_usd == pytest.approx(0.0000099)
    assert book.bids[0].qty == pytest.approx(50_000_000.0)
    assert book.bids[1].price_usd == pytest.approx(0.0000098)

    assert len(book.asks) == 2
    assert book.asks[0].price_usd == pytest.approx(0.0000100)
    assert book.asks[0].qty == pytest.approx(50_000_000.0)
    assert book.asks[1].price_usd == pytest.approx(0.0000102)


def test_coarse_scanner_enforces_wallet_flags_and_shared_chain_for_cex_dex():
    # CEX buy with withdraw_enabled=False must be skipped
    # Same-chain DEX-DEX must be skipped
    # Cross-chain DEX-DEX across Base and Solana with >=15% raw spread emits DEX_DEX_CROSSCHAIN
    # CEX_DEX with withdraw_enabled=True and matching chain+contract emits CEX_DEX
    mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address="0xAbCdEf0000000000000000000000000000000001",
            withdraw_enabled=False,
            deposit_enabled=True,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address="0xabcdef0000000000000000000000000000000001",
            withdraw_enabled=True,
            deposit_enabled=True,
            withdraw_fee_tokens=5.0,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="aerodrome",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address="0xabcdef0000000000000000000000000000000001",
        ),
    ]

    quotes = [
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="TOK/USDT",
            price_usd=1.00,
            ask_usd=1.00,
            bid_usd=0.99,
            volume_24h_usd=50_000.0,
            withdraw_ok=False,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="CEX",
            venue_name="okx",
            venue_key="okx",
            pool_or_pair="TOK/USDT",
            price_usd=1.00,
            ask_usd=1.00,
            bid_usd=0.99,
            volume_24h_usd=60_000.0,
            withdraw_ok=True,
        ),
        # Base DEX 1 (high liquidity, lower price)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="DEX",
            venue_name="aerodrome",
            venue_key="aerodrome:eip155:8453",
            chain_id="eip155:8453",
            pool_or_pair="0xpool1",
            price_usd=0.95,
            volume_24h_usd=30_000.0,
            liquidity_usd=40_000.0,
        ),
        # Same venue_key on Base with lower liquidity (should be collapsed away)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="DEX",
            venue_name="aerodrome",
            venue_key="aerodrome:eip155:8453",
            chain_id="eip155:8453",
            pool_or_pair="0xpool_tiny",
            price_usd=0.50,
            volume_24h_usd=30_000.0,
            liquidity_usd=6_000.0,
        ),
        # Another DEX on Base (same chain as aerodrome -> same-chain DEX-DEX must be skipped)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="DEX",
            venue_name="uniswap_v3",
            venue_key="uniswap_v3:eip155:8453",
            chain_id="eip155:8453",
            pool_or_pair="0xpool2",
            price_usd=1.30,
            volume_24h_usd=25_000.0,
            liquidity_usd=20_000.0,
        ),
        # Solana DEX (cross-chain from Base)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="raydium:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="SolPool111",
            price_usd=1.25,
            volume_24h_usd=35_000.0,
            liquidity_usd=25_000.0,
        ),
        # Low liquidity DEX (should be filtered out)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            venue_type="DEX",
            venue_name="pancakeswap",
            venue_key="pancakeswap:eip155:56",
            chain_id="eip155:56",
            pool_or_pair="0xpool_illiquid",
            price_usd=2.00,
            volume_24h_usd=50_000.0,
            liquidity_usd=1_000.0,
        ),
    ]

    candidates = scan_coarse_candidates(quotes, mappings, min_raw_spread_pct=0.15)
    routes = {(c.buy_quote.venue_key, c.sell_quote.venue_key): c for c in candidates}

    # binance buy is skipped (withdraw_enabled=False)
    assert ("binance", "uniswap_v3:eip155:8453") not in routes
    # same-chain DEX-DEX (aerodrome -> uniswap_v3 on eip155:8453) is skipped
    assert ("aerodrome:eip155:8453", "uniswap_v3:eip155:8453") not in routes
    # illiquid pancakeswap is skipped
    assert all(c.sell_quote.venue_key != "pancakeswap:eip155:56" for c in candidates)

    # okx -> uniswap_v3 on Base is valid CEX_DEX
    assert ("okx", "uniswap_v3:eip155:8453") in routes
    cex_dex = routes[("okx", "uniswap_v3:eip155:8453")]
    assert cex_dex.route_type == "CEX_DEX"
    assert cex_dex.transfer_chain_id == "eip155:8453"
    assert cex_dex.raw_spread_pct == pytest.approx(0.30)

    # aerodrome -> raydium is valid DEX_DEX_CROSSCHAIN
    assert ("aerodrome:eip155:8453", "raydium:solana:mainnet") in routes
    cross = routes[("aerodrome:eip155:8453", "raydium:solana:mainnet")]
    assert cross.route_type == "DEX_DEX_CROSSCHAIN"
    assert cross.transfer_chain_id == "eip155:8453"
    assert cross.dest_chain_id == "solana:mainnet"
    assert cross.raw_spread_pct == pytest.approx((1.25 - 0.95) / 0.95)

    # Sorted descending by raw_spread_pct
    spreads = [c.raw_spread_pct for c in candidates]
    assert spreads == sorted(spreads, reverse=True)


def test_coarse_scanner_cex_cex_picks_cheapest_shared_chain_and_dex_cex():
    mappings = [
        # binance has ETH (fee=50) and Base (fee=2), gate only accepts Base (and Arbitrum mismatch)
        VenueAssetMapping(
            canonical_id="alpha",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="ALPHA/USDT",
            base_symbol="ALPHA",
            chain_id="eip155:1",
            contract_address="0x1111111111111111111111111111111111111111",
            withdraw_enabled=True,
            deposit_enabled=True,
            withdraw_fee_tokens=50.0,
        ),
        VenueAssetMapping(
            canonical_id="alpha",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="ALPHA/USDT",
            base_symbol="ALPHA",
            chain_id="eip155:8453",
            contract_address="0x2222222222222222222222222222222222222222",
            withdraw_enabled=True,
            deposit_enabled=True,
            withdraw_fee_tokens=2.0,
        ),
        VenueAssetMapping(
            canonical_id="alpha",
            venue_type="CEX",
            venue_name="gate",
            venue_symbol="ALPHA/USDT",
            base_symbol="ALPHA",
            chain_id="eip155:1",
            contract_address="0x1111111111111111111111111111111111111111",
            withdraw_enabled=True,
            deposit_enabled=True,
        ),
        VenueAssetMapping(
            canonical_id="alpha",
            venue_type="CEX",
            venue_name="gate",
            venue_symbol="ALPHA/USDT",
            base_symbol="ALPHA",
            chain_id="eip155:8453",
            contract_address="0x2222222222222222222222222222222222222222",
            withdraw_enabled=True,
            deposit_enabled=True,
        ),
        VenueAssetMapping(
            canonical_id="alpha",
            venue_type="CEX",
            venue_name="mexc",
            venue_symbol="ALPHA/USDT",
            base_symbol="ALPHA",
            chain_id="eip155:8453",
            contract_address="0x2222222222222222222222222222222222222222",
            withdraw_enabled=True,
            deposit_enabled=False,
        ),
    ]
    quotes = [
        CoarseQuote(
            ts=NOW,
            canonical_id="alpha",
            symbol="ALPHA",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="ALPHA/USDT",
            price_usd=1.00,
            ask_usd=1.00,
            bid_usd=0.99,
            volume_24h_usd=50_000.0,
            withdraw_ok=True,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="alpha",
            symbol="ALPHA",
            venue_type="CEX",
            venue_name="gate",
            venue_key="gate",
            pool_or_pair="ALPHA/USDT",
            price_usd=1.25,
            ask_usd=1.26,
            bid_usd=1.25,
            volume_24h_usd=50_000.0,
            deposit_ok=True,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="alpha",
            symbol="ALPHA",
            venue_type="CEX",
            venue_name="mexc",
            venue_key="mexc",
            pool_or_pair="ALPHA/USDT",
            price_usd=1.35,
            ask_usd=1.36,
            bid_usd=1.35,
            volume_24h_usd=50_000.0,
            deposit_ok=False,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="alpha",
            symbol="ALPHA",
            venue_type="DEX",
            venue_name="aerodrome",
            venue_key="aerodrome:eip155:8453",
            chain_id="eip155:8453",
            pool_or_pair="0xpool",
            price_usd=0.90,
            volume_24h_usd=20_000.0,
            liquidity_usd=25_000.0,
        ),
    ]

    candidates = scan_coarse_candidates(quotes, mappings, min_raw_spread_pct=0.15)
    routes = {(c.buy_quote.venue_key, c.sell_quote.venue_key): c for c in candidates}

    assert ("binance", "gate") in routes
    cex_cex = routes[("binance", "gate")]
    assert cex_cex.route_type == "CEX_CEX"
    assert cex_cex.transfer_chain_id == "eip155:8453"
    assert cex_cex.dest_chain_id == "eip155:8453"

    assert ("aerodrome:eip155:8453", "gate") in routes
    dex_cex = routes[("aerodrome:eip155:8453", "gate")]
    assert dex_cex.route_type == "DEX_CEX"
    assert dex_cex.transfer_chain_id == "eip155:8453"

    # mexc has deposit_enabled=False and deposit_ok=False -> skipped
    assert ("binance", "mexc") not in routes
    assert ("aerodrome:eip155:8453", "mexc") not in routes


def test_spread_calc_fixed_withdraw_fee_kills_100_tier_while_1000_tier_profits():
    # Token $1.00 on CEX (taker_fee=0.001, withdraw_fee=25 tokens, min_withdraw=10 tokens)
    # -> $1.30 on DEX (sell_tax=0.02, sell_gas_usd=0.50)
    buy_book = OrderBookSnapshot(
        ts=NOW,
        venue_name="okx",
        symbol="TOK/USDT",
        bids=[],
        asks=[OrderBookLevel(price_usd=1.00, qty=10_000.0)],
    )
    sell_dex_ladder = DexQuoteLadder(
        chain_id="eip155:8453",
        token_address="0xabc",
        side="SELL",
        tiers=[
            DexQuoteTier(amount_in=50.0, amount_out=65.0, gas_cost_usd=0.50),
            DexQuoteTier(amount_in=1500.0, amount_out=1950.0, gas_cost_usd=0.50),
        ],
    )
    ctx = ExecutionContext(
        buy_book=buy_book,
        sell_dex_ladder=sell_dex_ladder,
        buy_fee_rate=0.001,
        withdraw_fee_tokens=25.0,
        min_withdraw_tokens=10.0,
        sell_gas_usd=0.50,
        security=SecurityReport(chain_id="eip155:8453", contract_address="0xabc", sell_tax=0.02),
        is_cex_buy=True,
        is_cex_sell=False,
        is_cross_chain=False,
    )

    sim_100 = simulate_net_spread(100.0, ctx)
    assert sim_100.feasible is True
    assert sim_100.q_bought == pytest.approx(99.9)
    assert sim_100.q_arrived == pytest.approx(74.9)
    assert sim_100.net_profit_usd < 0.0
    assert sim_100.net_profit_usd == pytest.approx(74.9 * 1.30 * 0.98 - 100.0 - 0.50)

    sim_1000 = simulate_net_spread(1000.0, ctx)
    assert sim_1000.feasible is True
    assert sim_1000.q_bought == pytest.approx(999.0)
    assert sim_1000.q_arrived == pytest.approx(974.0)
    assert sim_1000.net_spread_pct > 0.23
    assert sim_1000.net_profit_usd == pytest.approx(974.0 * 1.30 * 0.98 - 1000.0 - 0.50)


def test_spread_calc_below_min_withdraw_and_transfer_tax():
    buy_book = OrderBookSnapshot(
        ts=NOW,
        venue_name="okx",
        symbol="TOK/USDT",
        bids=[],
        asks=[OrderBookLevel(price_usd=1.00, qty=5_000.0)],
    )
    sell_dex_ladder = DexQuoteLadder(
        chain_id="eip155:8453",
        token_address="0xabc",
        side="SELL",
        tiers=[
            DexQuoteTier(amount_in=50.0, amount_out=70.0, gas_cost_usd=0.50),
            DexQuoteTier(amount_in=1500.0, amount_out=2100.0, gas_cost_usd=0.50),
        ],
    )
    ctx = ExecutionContext(
        buy_book=buy_book,
        sell_dex_ladder=sell_dex_ladder,
        buy_fee_rate=0.0,
        withdraw_fee_tokens=20.0,
        min_withdraw_tokens=150.0,
        security=SecurityReport(
            chain_id="eip155:8453",
            contract_address="0xabc",
            transfer_tax=0.05,
        ),
        is_cex_buy=True,
        is_cex_sell=False,
    )

    sim_100 = simulate_net_spread(100.0, ctx)
    assert sim_100.feasible is False
    assert sim_100.infeasible_reason == "below_min_withdraw"
    assert sim_100.q_bought == pytest.approx(100.0)

    sim_500 = simulate_net_spread(500.0, ctx)
    assert sim_500.feasible is True
    assert sim_500.q_arrived == pytest.approx((500.0 - 20.0) * 0.95)


def test_spread_calc_orderbook_exhaustion_marks_infeasible():
    # Ask book holds only $800 notional
    buy_book = OrderBookSnapshot(
        ts=NOW,
        venue_name="okx",
        symbol="TOK/USDT",
        bids=[],
        asks=[
            OrderBookLevel(price_usd=1.00, qty=500.0),
            OrderBookLevel(price_usd=1.20, qty=250.0),  # 500 + 300 = $800
        ],
    )
    sell_book = OrderBookSnapshot(
        ts=NOW,
        venue_name="gate",
        symbol="TOK/USDT",
        bids=[
            OrderBookLevel(price_usd=1.50, qty=400.0),
            OrderBookLevel(price_usd=1.40, qty=200.0),  # total 600 tokens
        ],
        asks=[],
    )
    ctx = ExecutionContext(
        buy_book=buy_book,
        sell_book=sell_book,
        is_cex_buy=True,
        is_cex_sell=True,
    )

    # $500 buys 500 tokens, sell book has 600 tokens -> feasible
    sim_500 = simulate_net_spread(500.0, ctx)
    assert sim_500.feasible is True
    assert sim_500.q_bought == pytest.approx(500.0)
    assert sim_500.v_out_usd == pytest.approx(400 * 1.50 + 100 * 1.40)

    # $750 buys 500 + 250/1.2 = 708.333 tokens -> exceeds 600 bid tokens -> insufficient_sell_liquidity
    sim_750 = simulate_net_spread(750.0, ctx)
    assert sim_750.feasible is False
    assert sim_750.infeasible_reason == "insufficient_sell_liquidity"

    # $1,000 exceeds $800 ask notional -> insufficient_buy_liquidity
    sim_1000 = simulate_net_spread(1000.0, ctx)
    assert sim_1000.feasible is False
    assert sim_1000.infeasible_reason == "insufficient_buy_liquidity"


def test_spread_calc_dex_crosschain_bridge_and_taxes():
    buy_dex = DexQuoteLadder(
        chain_id="eip155:8453",
        token_address="0xabc",
        side="BUY",
        tiers=[
            DexQuoteTier(amount_in=100.0, amount_out=100.0, gas_cost_usd=0.20),
            DexQuoteTier(amount_in=1000.0, amount_out=990.0, gas_cost_usd=0.20),
        ],
        quote_includes_dex_fee=True,
    )
    bridge = BridgeQuoteLadder(
        from_chain_id="eip155:8453",
        to_chain_id="solana:mainnet",
        tiers=[
            BridgeQuoteTier(
                amount_in_tokens=50.0,
                to_amount_tokens=49.0,
                bridge_fee_usd=1.0,
                gas_cost_usd=0.50,
            ),
            BridgeQuoteTier(
                amount_in_tokens=1000.0,
                to_amount_tokens=980.0,
                bridge_fee_usd=2.0,
                gas_cost_usd=0.50,
            ),
        ],
    )
    sell_dex = DexQuoteLadder(
        chain_id="solana:mainnet",
        token_address="SolMint",
        side="SELL",
        tiers=[
            DexQuoteTier(amount_in=50.0, amount_out=75.0, gas_cost_usd=0.10),
            DexQuoteTier(amount_in=1000.0, amount_out=1450.0, gas_cost_usd=0.10),
        ],
        quote_includes_dex_fee=False,
    )
    ctx = ExecutionContext(
        buy_dex_ladder=buy_dex,
        bridge_ladder=bridge,
        sell_dex_ladder=sell_dex,
        sell_fee_rate=0.003,
        security=SecurityReport(
            chain_id="eip155:8453",
            contract_address="0xabc",
            buy_tax=0.01,
            sell_tax=0.01,
            transfer_fee=0.02,
        ),
        is_cex_buy=False,
        is_cex_sell=False,
        is_cross_chain=True,
    )

    sims = simulate_ladder(ctx, ladder_usd=(100.0, 1000.0, 5000.0))
    assert sims[0].feasible is True
    assert sims[1].feasible is True
    assert sims[1].net_spread_pct > 0.20
    assert sims[2].feasible is False
    assert sims[2].infeasible_reason == "insufficient_buy_liquidity"


def test_capacity_profile_sweet_spot_and_stability_metrics():
    none_profile = compute_capacity_profile(
        [
            SpreadSimulation(capital_usd=100.0, feasible=True, net_profit_usd=2.0, net_spread_pct=0.02),
            SpreadSimulation(capital_usd=500.0, feasible=False, infeasible_reason="insufficient_buy_liquidity"),
        ]
    )
    assert none_profile.sweet_spot_label == "NONE"
    assert none_profile.optimal_size_usd == 0.0
    assert none_profile.max_viable_capital_usd == 0.0

    micro_profile = compute_capacity_profile(
        [
            SpreadSimulation(capital_usd=250.0, feasible=True, net_profit_usd=60.0, net_spread_pct=0.24),
            SpreadSimulation(capital_usd=500.0, feasible=True, net_profit_usd=110.0, net_spread_pct=0.22),
            SpreadSimulation(capital_usd=1000.0, feasible=True, net_profit_usd=40.0, net_spread_pct=0.04),
        ]
    )
    assert micro_profile.optimal_size_usd == 500.0
    assert micro_profile.max_viable_capital_usd == 500.0
    assert micro_profile.max_single_profit_usd == pytest.approx(110.0)
    assert micro_profile.sweet_spot_label == "MICRO"

    small_profile = compute_capacity_profile(
        [
            SpreadSimulation(capital_usd=500.0, feasible=True, net_profit_usd=100.0, net_spread_pct=0.20),
            SpreadSimulation(capital_usd=2500.0, feasible=True, net_profit_usd=300.0, net_spread_pct=0.12),
        ]
    )
    assert small_profile.optimal_size_usd == 2500.0
    assert small_profile.sweet_spot_label == "SMALL"

    medium_profile = compute_capacity_profile(
        [
            SpreadSimulation(capital_usd=2500.0, feasible=True, net_profit_usd=300.0, net_spread_pct=0.12),
            SpreadSimulation(capital_usd=5000.0, feasible=True, net_profit_usd=500.0, net_spread_pct=0.10),
        ]
    )
    assert medium_profile.optimal_size_usd == 5000.0
    assert medium_profile.sweet_spot_label == "MEDIUM"

    # Stability metrics: contiguous minutes from now_ts backward, OLS slope over [now-10m, now], low sell turnover
    # Series has a gap at now-4m, so contiguous streak from now is 4 minutes (now, now-1m, now-2m, now-3m)
    series = [
        (NOW - timedelta(minutes=10), 0.30),
        (NOW - timedelta(minutes=8), 0.28),
        (NOW - timedelta(minutes=6), 0.26),
        (NOW - timedelta(minutes=5), 0.25),
        # gap at -4m breaks streak
        (NOW - timedelta(minutes=3), 0.23),
        (NOW - timedelta(minutes=2), 0.22),
        (NOW - timedelta(minutes=1), 0.21),
        (NOW, 0.20),
    ]
    stability = compute_stability_metrics(
        spread_series=series,
        now_ts=NOW,
        buy_vol_15m_usd=10_000.0,
        sell_vol_15m_usd=1_500.0,
        optimal_size_usd=2_500.0,
        coarse_threshold_pct=0.15,
    )
    assert stability.consecutive_duration_min == 4
    # Exact linear trend y = 0.30 - 0.01 * t -> slope = -0.01
    assert stability.decay_slope_10m == pytest.approx(-0.01)
    assert stability.bilateral_turnover_15m_usd == (10_000.0, 1_500.0)
    assert stability.low_sell_turnover_warning is True
