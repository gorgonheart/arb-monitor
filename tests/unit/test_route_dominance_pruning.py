"""Unit tests for same-chain direct-exit route dominance pruning."""

from __future__ import annotations

from datetime import datetime, timezone

from arb_monitor.engine.path_graph import prune_dominated_multihop_paths
from arb_monitor.models.path import CandidatePath, PathLegSpec


def _make_direct_exit_path(spread: float = 0.078, dur_s: int = 12) -> CandidatePath:
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    return CandidatePath(
        ts=now,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="CEX_DEX",
        path_signature="okx->jupiter:USDC",
        path_summary="okx -> jupiter(USDC)",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=dur_s,
        coarse_net_spread_pct=spread,
        raw_spread_pct=spread + 0.005,
        entry_venue="okx",
        exit_venue="jupiter",
        legs=[
            PathLegSpec(
                step=0,
                kind="CEX_SPOT_BUY",
                venue="okx",
                pair_or_route="XSTRC/USDT",
                in_asset_id="tether",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="USDT",
                out_symbol="XSTRC",
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=1,
                kind="ONCHAIN_WITHDRAW",
                venue="okx",
                chain_id="solana:mainnet",
                pair_or_route="okx->solana:mainnet",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="XSTRC",
                out_symbol="XSTRC",
                estimated_seconds=8,
            ),
            PathLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="jupiter",
                chain_id="solana:mainnet",
                pair_or_route="STRCx->USDC",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="usd-coin",
                in_symbol="STRCx",
                out_symbol="USDC",
                estimated_seconds=2,
            ),
        ],
    )


def _make_trailing_cex_multihop_path(spread: float = 0.080, dur_s: int = 84) -> CandidatePath:
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    return CandidatePath(
        ts=now,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="MULTI_HOP",
        path_signature="okx->raydium:CBBTC->backpack:BTC/USDC",
        path_summary="okx -> raydium(CBBTC) -> backpack",
        hop_count=3,
        leg_count=5,
        estimated_total_duration_s=dur_s,
        coarse_net_spread_pct=spread,
        raw_spread_pct=spread + 0.006,
        entry_venue="okx",
        exit_venue="backpack",
        legs=[
            PathLegSpec(
                step=0,
                kind="CEX_SPOT_BUY",
                venue="okx",
                pair_or_route="XSTRC/USDT",
                in_asset_id="tether",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="USDT",
                out_symbol="XSTRC",
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=1,
                kind="ONCHAIN_WITHDRAW",
                venue="okx",
                chain_id="solana:mainnet",
                pair_or_route="okx->solana:mainnet",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="XSTRC",
                out_symbol="XSTRC",
                estimated_seconds=10,
            ),
            PathLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="raydium",
                chain_id="solana:mainnet",
                pair_or_route="STRCx->CBBTC",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="coinbase-wrapped-btc",
                in_symbol="STRCx",
                out_symbol="CBBTC",
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=3,
                kind="ONCHAIN_DEPOSIT",
                venue="backpack",
                chain_id="solana:mainnet",
                pair_or_route="solana:mainnet->backpack",
                in_asset_id="coinbase-wrapped-btc",
                out_asset_id="bitcoin",
                in_symbol="CBBTC",
                out_symbol="BTC",
                estimated_seconds=68,
            ),
            PathLegSpec(
                step=4,
                kind="CEX_SPOT_SELL",
                venue="backpack",
                pair_or_route="BTC/USDC",
                in_asset_id="bitcoin",
                out_asset_id="usd-coin",
                in_symbol="BTC",
                out_symbol="USDC",
                estimated_seconds=2,
            ),
        ],
    )


def test_prunes_trailing_cex_multihop_dominated_by_same_chain_dex_exit() -> None:
    direct = _make_direct_exit_path(spread=0.078, dur_s=12)
    dominated = _make_trailing_cex_multihop_path(spread=0.080, dur_s=84)
    kept, pruned_count = prune_dominated_multihop_paths(
        [dominated, direct], latency_hurdle_bps_per_s=1.0
    )
    assert pruned_count == 1
    assert len(kept) == 1
    assert kept[0].path_signature == direct.path_signature


def test_keeps_multihop_when_edge_exceeds_latency_hurdle() -> None:
    direct = _make_direct_exit_path(spread=0.078, dur_s=12)
    strong_multihop = _make_trailing_cex_multihop_path(spread=0.105, dur_s=84)
    kept, pruned_count = prune_dominated_multihop_paths(
        [strong_multihop, direct], latency_hurdle_bps_per_s=1.0
    )
    assert pruned_count == 0
    assert len(kept) == 2
