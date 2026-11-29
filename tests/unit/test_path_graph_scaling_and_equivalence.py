from __future__ import annotations

import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from arb_monitor.engine.path_graph import discover_multihop_paths
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
NOW = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)


def test_branch_and_bound_matches_unpruned_across_triangular_samechain_and_crosschain() -> None:
    mappings: list[VenueAssetMapping] = [
        # Hub BNB on binance + BSC
        VenueAssetMapping(
            canonical_id="binancecoin",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="BNB/USDT",
            base_symbol="BNB",
            chain_id="eip155:56",
            contract_address="0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c",
            decimals=18,
            withdraw_fee_tokens=0.001,
            min_withdraw_tokens=0.01,
        ),
        VenueAssetMapping(
            canonical_id="binancecoin",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="BNB",
            base_symbol="BNB",
            chain_id="eip155:56",
            contract_address="0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c",
            decimals=18,
        ),
        # (a) Triangular target TOK1 on Binance (USDT -> TOK1 -> BNB -> USDT)
        VenueAssetMapping(
            canonical_id="tok1",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK1/USDT",
            base_symbol="TOK1",
            chain_id="eip155:56",
            contract_address="0x1111111111111111111111111111111111111111",
            decimals=18,
        ),
        # (b) Same-chain Raydium -> Orca DEX-DEX target TOK2 on Solana
        VenueAssetMapping(
            canonical_id="tok2",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK2",
            base_symbol="TOK2",
            chain_id="solana:mainnet",
            contract_address="SoTok21111111111111111111111111111111111112",
            decimals=6,
        ),
        # (c) 4-hop Binance -> SOL -> DEX -> Bridge -> Tron -> USDT target TOK3
        VenueAssetMapping(
            canonical_id="tok3",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK3/USDT",
            base_symbol="TOK3",
            chain_id="solana:mainnet",
            contract_address="SoTok31111111111111111111111111111111111112",
            decimals=6,
            withdraw_fee_tokens=0.1,
            min_withdraw_tokens=1.0,
        ),
        VenueAssetMapping(
            canonical_id="tok3",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK3",
            base_symbol="TOK3",
            chain_id="solana:mainnet",
            contract_address="SoTok31111111111111111111111111111111111112",
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="tok3",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK3",
            base_symbol="TOK3",
            chain_id="tron:mainnet",
            contract_address="TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7",
            decimals=6,
        ),
    ]

    quotes: list[CoarseQuote] = [
        CoarseQuote(
            ts=NOW,
            canonical_id="binancecoin",
            symbol="BNB",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="BNB/USDT",
            price_usd=600.0,
            bid_usd=600.0,
            ask_usd=600.0,
            volume_24h_usd=50_000_000.0,
        ),
        # (a) TOK1 triangular arb: buy at 1.0 USDT, sell at 0.0022 BNB (= $1.32)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok1",
            symbol="TOK1",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="TOK1/USDT",
            price_usd=1.0,
            bid_usd=1.0,
            ask_usd=1.0,
            volume_24h_usd=1_000_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="tok1",
            symbol="TOK1",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="TOK1/BNB",
            price_usd=1.32,
            bid_usd=1.32,
            ask_usd=1.32,
            volume_24h_usd=1_000_000.0,
        ),
        # (b) TOK2 same-chain Raydium (1.0) -> Orca (1.28)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok2",
            symbol="TOK2",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="raydium:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="ray_pool_tok2",
            price_usd=1.0,
            volume_24h_usd=500_000.0,
            liquidity_usd=200_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="tok2",
            symbol="TOK2",
            venue_type="DEX",
            venue_name="orca",
            venue_key="orca:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="orca_pool_tok2",
            price_usd=1.28,
            volume_24h_usd=500_000.0,
            liquidity_usd=200_000.0,
        ),
        # (c) TOK3 Binance (1.0) -> withdraw SOL -> bridge Tron -> SunSwap (1.30)
        CoarseQuote(
            ts=NOW,
            canonical_id="tok3",
            symbol="TOK3",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="TOK3/USDT",
            price_usd=1.0,
            bid_usd=1.0,
            ask_usd=1.0,
            volume_24h_usd=500_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="tok3",
            symbol="TOK3",
            venue_type="DEX",
            venue_name="sunswap",
            venue_key="sunswap:tron:mainnet",
            chain_id="tron:mainnet",
            pool_or_pair="sun_pool_tok3",
            price_usd=1.30,
            volume_24h_usd=500_000.0,
            liquidity_usd=200_000.0,
        ),
    ]

    # (d) 80 noisy unprofitable multi-chain tokens
    for i in range(80):
        cid = f"noise-{i}"
        addr_eth = f"0x{i + 1000:040x}"
        addr_arb = f"0x{i + 2000:040x}"
        mappings.extend(
            [
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"N{i}/USDT",
                    base_symbol=f"N{i}",
                    chain_id="eip155:1",
                    contract_address=addr_eth,
                    decimals=18,
                    withdraw_fee_tokens=0.5,
                    min_withdraw_tokens=1.0,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=f"N{i}",
                    base_symbol=f"N{i}",
                    chain_id="eip155:1",
                    contract_address=addr_eth,
                    decimals=18,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=f"N{i}",
                    base_symbol=f"N{i}",
                    chain_id="eip155:42161",
                    contract_address=addr_arb,
                    decimals=18,
                ),
            ]
        )
        quotes.extend(
            [
                CoarseQuote(
                    ts=NOW,
                    canonical_id=cid,
                    symbol=f"N{i}",
                    venue_type="CEX",
                    venue_name="binance",
                    venue_key="binance",
                    pool_or_pair=f"N{i}/USDT",
                    price_usd=10.0,
                    bid_usd=10.0,
                    ask_usd=10.0,
                    volume_24h_usd=100_000.0,
                ),
                CoarseQuote(
                    ts=NOW,
                    canonical_id=cid,
                    symbol=f"N{i}",
                    venue_type="DEX",
                    venue_name="uniswap_v3",
                    venue_key="uniswap_v3:eip155:1",
                    chain_id="eip155:1",
                    pool_or_pair=f"uni_eth_{i}",
                    price_usd=10.01,
                    volume_24h_usd=100_000.0,
                    liquidity_usd=50_000.0,
                ),
                CoarseQuote(
                    ts=NOW,
                    canonical_id=cid,
                    symbol=f"N{i}",
                    venue_type="DEX",
                    venue_name="uniswap_v3",
                    venue_key="uniswap_v3:eip155:42161",
                    chain_id="eip155:42161",
                    pool_or_pair=f"uni_arb_{i}",
                    price_usd=10.02,
                    volume_24h_usd=100_000.0,
                    liquidity_usd=50_000.0,
                ),
            ]
        )

    common_kwargs = dict(
        cex_taker_fees={"binance": 0.001},
        core_hub_symbols=["USDT", "USDC", "BNB", "TRX", "WTRX"],
        max_transform_hops=4,
        max_total_legs=6,
        min_coarse_net_spread_pct=0.12,
        max_paths=50,
    )
    pruned = discover_multihop_paths(
        quotes,
        mappings,
        CHAIN_REGISTRY,
        **common_kwargs,
        _enable_branch_and_bound=True,
    )
    unpruned = discover_multihop_paths(
        quotes,
        mappings,
        CHAIN_REGISTRY,
        **common_kwargs,
        _enable_branch_and_bound=False,
    )
    assert [p.path_signature for p in pruned] == [p.path_signature for p in unpruned]
    target_ids = {p.target_canonical_id for p in pruned}
    assert {"tok1", "tok2", "tok3"}.issubset(target_ids)


def test_7chain_3500_quotes_15000_mappings_completes_under_one_second() -> None:
    chains = [
        "eip155:1",
        "solana:mainnet",
        "eip155:56",
        "tron:mainnet",
        "eip155:42161",
        "eip155:8453",
        "eip155:999",
    ]
    mappings: list[VenueAssetMapping] = []
    quotes: list[CoarseQuote] = []

    # 3000 tokens * 5 mappings = 15,000 mappings; ~3,500 CoarseQuotes across 7 chains
    for i in range(3000):
        cid = f"asset-{i}"
        c_primary = chains[i % len(chains)]
        c_secondary = chains[(i + 1) % len(chains)]
        addr1 = f"0x{i + 1:040x}" if c_primary.startswith("eip155:") else f"Addr{i}_{c_primary}"
        addr2 = f"0x{i + 10001:040x}" if c_secondary.startswith("eip155:") else f"Addr{i}_{c_secondary}"
        mappings.extend(
            [
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"A{i}/USDT",
                    base_symbol=f"A{i}",
                    chain_id=c_primary,
                    contract_address=addr1,
                    decimals=18,
                    withdraw_fee_tokens=0.1,
                    min_withdraw_tokens=1.0,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="CEX",
                    venue_name="hyperliquid",
                    venue_symbol=f"A{i}/USDC",
                    base_symbol=f"A{i}",
                    chain_id=c_secondary,
                    contract_address=addr2,
                    decimals=18,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=f"A{i}",
                    base_symbol=f"A{i}",
                    chain_id=c_primary,
                    contract_address=addr1,
                    decimals=18,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=f"A{i}",
                    base_symbol=f"A{i}",
                    chain_id=c_secondary,
                    contract_address=addr2,
                    decimals=18,
                ),
                VenueAssetMapping(
                    canonical_id=cid,
                    venue_type="CEX",
                    venue_name="backpack",
                    venue_symbol=f"A{i}/USDC",
                    base_symbol=f"A{i}",
                    chain_id=c_primary,
                    contract_address=addr1,
                    decimals=18,
                ),
            ]
        )

    # 3,500 CoarseQuotes: first 1,100 assets get CEX + DEX quotes (with 3 profitable ones) + 1,300 single-channel noise
    for i in range(1100):
        cid = f"asset-{i}"
        c_primary = chains[i % len(chains)]
        cex_px = 10.0
        dex_px = 13.0 if i in (5, 250, 750) else 10.02
        quotes.append(
            CoarseQuote(
                ts=NOW,
                canonical_id=cid,
                symbol=f"A{i}",
                venue_type="CEX",
                venue_name="binance",
                venue_key="binance",
                pool_or_pair=f"A{i}/USDT",
                price_usd=cex_px,
                bid_usd=cex_px,
                ask_usd=cex_px,
                volume_24h_usd=500_000.0,
            )
        )
        quotes.append(
            CoarseQuote(
                ts=NOW,
                canonical_id=cid,
                symbol=f"A{i}",
                venue_type="DEX",
                venue_name="dex_a",
                venue_key=f"dex_a:{c_primary}",
                chain_id=c_primary,
                pool_or_pair=f"pool_a_{i}",
                price_usd=dex_px,
                volume_24h_usd=500_000.0,
                liquidity_usd=100_000.0,
            )
        )
    for i in range(1100, 2400):
        cid = f"asset-{i}"
        c_primary = chains[i % len(chains)]
        quotes.append(
            CoarseQuote(
                ts=NOW,
                canonical_id=cid,
                symbol=f"A{i}",
                venue_type="DEX",
                venue_name="dex_b",
                venue_key=f"dex_b:{c_primary}",
                chain_id=c_primary,
                pool_or_pair=f"pool_b_{i}",
                price_usd=5.0,
                volume_24h_usd=500_000.0,
                liquidity_usd=50_000.0,
            )
        )

    assert len(mappings) == 15_000
    assert len(quotes) == 3_500

    t0 = time.perf_counter()
    paths = discover_multihop_paths(
        quotes,
        mappings,
        CHAIN_REGISTRY,
        cex_taker_fees={"binance": 0.001, "hyperliquid": 0.0007, "backpack": 0.001},
        core_hub_symbols=["USDT", "USDC", "ETH", "WETH", "SOL", "WSOL", "BNB", "WBNB", "TRX", "WTRX"],
        max_transform_hops=4,
        max_total_legs=6,
        min_coarse_net_spread_pct=0.12,
        max_paths=25,
    )
    elapsed = time.perf_counter() - t0
    assert elapsed < 1.0
    assert len(paths) >= 1
