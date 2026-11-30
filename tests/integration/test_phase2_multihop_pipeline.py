from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest

from arb_monitor.ai.prompts import build_analyst_user_payload
from arb_monitor.config import AppSettings
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.pipeline import FixturePipelineFactory
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.storage.sink import CANDIDATE_PACKETS_ARROW_SCHEMA, write_handoff_snapshot

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
MULTIHOP_BUNDLE_PATH = REPO_ROOT / "tests" / "fixtures" / "recorded_multihop_bundle.json"


@pytest.mark.asyncio
async def test_phase2_multihop_pipeline_edge_cache_ranking_and_handoff(tmp_path: Path) -> None:
    assert CANDIDATE_PACKETS_ARROW_SCHEMA is not None

    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.01

    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=MULTIHOP_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )

    # Spy on Binance fetch_order_book calls to verify Stage2EdgeCache deduplicates per cycle
    binance_col = next(c for c in pipeline.cex_collectors if c.cfg.id == "binance")
    orig_fetch_book = binance_col._exchange.fetch_order_book
    sol_book_calls = {"count": 0}

    async def spied_fetch_book(symbol: str, limit: int = 50):
        if symbol == "SOL/USDT":
            sol_book_calls["count"] += 1
        return await orig_fetch_book(symbol, limit=limit)

    binance_col._exchange.fetch_order_book = spied_fetch_book

    # Spy on AIAnalyst user payload to verify multi-hop legs + risk_profile are passed
    captured_payloads: list[dict] = []
    orig_analyze = pipeline.ai_analyst.analyze

    async def spied_analyze(candidate):
        captured_payloads.append(build_analyst_user_payload(candidate))
        return await orig_analyze(candidate)

    pipeline.ai_analyst.analyze = spied_analyze  # type: ignore[method-assign]

    summaries = await pipeline.run_loop(max_cycles=2)
    await pipeline.close()

    assert len(summaries) == 2
    assert sol_book_calls["count"] <= 2, f"Expected <=1 SOL/USDT book fetch per cycle, got {sol_book_calls['count']}"

    cycle2 = summaries[1]
    assert cycle2.top_candidates_count >= 1
    assert cycle2.quarantined_count >= 1
    assert cycle2.handoff_snapshot_path is not None
    assert Path(cycle2.handoff_snapshot_path).exists()

    snapshot = HandoffCycleSnapshot.model_validate_json(
        Path(cycle2.handoff_snapshot_path).read_text(encoding="utf-8")
    )
    assert snapshot.top_candidates[0].target_canonical_id == "popcat"
    assert snapshot.top_candidates[0].handoff_tier == "TIER_A_TRIAL_EXEC"
    assert snapshot.top_candidates[0].consecutive_duration_min == 2
    assert len(snapshot.top_candidates[0].legs) >= 3

    slow_pkts = [p for p in snapshot.all_candidates if p.target_canonical_id == "slowbridge-tok"]
    assert slow_pkts and slow_pkts[0].handoff_tier == "REJECTED"
    assert "bridge_latency_exceeded" in slow_pkts[0].risk_profile.hard_reject_reasons

    split_pkts = [
        p
        for p in snapshot.all_candidates
        if p.target_canonical_id == "netflix-ondo-tokenized-stock"
    ]
    assert split_pkts and split_pkts[0].handoff_tier == "QUARANTINED"
    assert "CORP_ACTION_SPLIT_SUSPECT" in split_pkts[0].risk_profile.dislocation_flags

    # AI was invoked on Cycle 2 and received multihop_legs + risk_profile
    assert cycle2.ai_calls_count >= 1
    assert any("multihop_legs" in p and "risk_profile" in p for p in captured_payloads)

    # Parquet candidate_packets flushed cleanly
    pkt_parquets = list((tmp_path / "timeseries" / "candidate_packets").rglob("*.parquet"))
    assert pkt_parquets
    repo = DuckDBRepository(tmp_path)
    df = repo.query_candidate_packets(limit=50)
    assert df.height >= 1


@pytest.mark.asyncio
async def test_incremental_wallet_sync_overlay(tmp_path: Path) -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.incremental_mapping_refresh_s = 60.0

    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=MULTIHOP_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )
    t0 = datetime(2026, 11, 27, 19, 20, 30, tzinfo=timezone.utc)
    await pipeline.refresh_mappings_if_due(now_ts=t0)

    # Simulate Gate turning off POPCAT deposit on Solana in fetch_currencies
    gate_col = next(c for c in pipeline.cex_collectors if c.cfg.id == "gate")

    async def updated_currencies():
        return {
            "POPCAT": {
                "code": "POPCAT",
                "deposit": True,
                "withdraw": True,
                "networks": {
                    "SOL": {
                        "network": "SOL",
                        "contractAddress": "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
                        "deposit": False,
                        "withdraw": True,
                        "fee": 2.0,
                        "limits": {"withdraw": {"min": 10.0}},
                    }
                },
            }
        }

    gate_col._exchange.fetch_currencies = updated_currencies
    gate_col._wallet_cache_ts = None

    did_refresh = await pipeline.refresh_incremental_if_due(t0 + timedelta(seconds=120))
    await pipeline.close()

    assert did_refresh is True
    popcat_gate = next(
        m
        for m in pipeline.mappings
        if m.venue_type == "CEX"
        and m.venue_name == "gate"
        and m.canonical_id == "popcat"
    )
    assert popcat_gate.deposit_enabled is False
    assert popcat_gate.withdraw_fee_tokens == pytest.approx(2.0)
    assert popcat_gate.min_withdraw_tokens == pytest.approx(10.0)


@pytest.mark.asyncio
async def test_prefetch_edge_cache_isolates_hub_multiplier_and_uses_min_buy_price(tmp_path: Path) -> None:
    from decimal import Decimal
    from arb_monitor.models.asset import VenueAssetMapping
    from arb_monitor.models.market import CoarseQuote
    from arb_monitor.models.path import CandidatePath, PathLegSpec

    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    # Test asserts full-ladder Wave 2 anchor scaling even when stubs return None.
    settings.scheduler.enable_two_stage_dex_probing = False
    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=MULTIHOP_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )
    now = datetime(2026, 11, 27, 19, 25, 0, tzinfo=timezone.utc)
    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="solana", venue_type="CEX", venue_name="binance",
            venue_symbol="SOL/USDT", base_symbol="SOL", unit_multiplier=Decimal("1"),
            chain_id="solana:mainnet", contract_address="So11111111111111111111111111111111111111112",
            decimals=9,
        ),
        VenueAssetMapping(
            canonical_id="pepe", venue_type="CEX", venue_name="binance",
            venue_symbol="1000PEPE/USDT", base_symbol="PEPE", unit_multiplier=Decimal("1000"),
            chain_id="solana:mainnet", contract_address="PepeMint11111111111111111111111111111111111",
            decimals=6,
        ),
    ]

    captured_mults: dict[str, Decimal] = {}
    captured_sell_anchors: list[float] = []

    async def fake_cex_depth(venue, pair, q_rate, mult, ts):
        captured_mults[pair] = mult
        return None, None, 0.0

    async def fake_dex_pair(c_info, *, from_token, from_decimals, to_token, to_decimals, anchor_inputs, side):
        if side == "SELL":
            captured_sell_anchors.extend(anchor_inputs)
        return None

    pipeline._safe_fetch_cex_raw_depth = fake_cex_depth  # type: ignore[method-assign]
    pipeline._safe_fetch_dex_pair = fake_dex_pair  # type: ignore[method-assign]

    # Put HIGH sell price ($2.00) BEFORE LOW buy price ($1.00) in coarse_quotes
    coarse_quotes = [
        CoarseQuote(
            ts=now, canonical_id="pepe", symbol="PEPE", venue_type="CEX",
            venue_name="binance", venue_key="binance", pool_or_pair="1000PEPE/USDT",
            price_usd=2.0, bid_usd=2.0, ask_usd=2.0, volume_24h_usd=500000.0,
        ),
        CoarseQuote(
            ts=now, canonical_id="pepe", symbol="PEPE", venue_type="DEX",
            venue_name="raydium", venue_key="raydium:solana:mainnet", chain_id="solana:mainnet",
            pool_or_pair="pool1", price_usd=1.0, bid_usd=1.0, ask_usd=1.0,
            volume_24h_usd=500000.0, liquidity_usd=100000.0,
        ),
    ]
    path = CandidatePath(
        ts=now, target_canonical_id="pepe", target_symbol="PEPE", route_type="MULTI_HOP",
        path_signature="sig_mult_test", path_summary="USDT->SOL->PEPE->USDC",
        legs=[
            PathLegSpec(
                step=1, kind="CEX_SPOT_BUY", venue="binance", pair_or_route="SOL/USDT",
                in_asset_id="usdt", out_asset_id="solana", in_symbol="USDT", out_symbol="SOL",
            ),
            PathLegSpec(
                step=2, kind="DEX_SWAP", venue="raydium", chain_id="solana:mainnet",
                pair_or_route="PEPE->USDC", in_asset_id="pepe", out_asset_id="usdc",
                in_symbol="PEPE", out_symbol="USDC",
                in_contract="PepeMint11111111111111111111111111111111111",
                out_contract="EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                in_decimals=6, out_decimals=6,
            ),
        ],
        hop_count=2, leg_count=2, estimated_total_duration_s=10,
        coarse_net_spread_pct=0.95, raw_spread_pct=1.0,
        entry_venue="binance", exit_venue="raydium:solana:mainnet",
    )

    await pipeline._prefetch_edge_cache([path], coarse_quotes, now)
    await pipeline.close()

    assert captured_mults["SOL/USDT"] == Decimal("1")
    # $5000 bought at min price $1.00 = 5000 tokens; max Wave 2 anchor must exceed 5000
    assert max(captured_sell_anchors) > 5000.0
