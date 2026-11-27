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
