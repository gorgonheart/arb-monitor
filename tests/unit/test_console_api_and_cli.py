from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest

from arb_monitor.main import async_main, build_arg_parser
from arb_monitor.mapping.builder import save_mapping_parquet
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    HandoffCycleSnapshot,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.storage.sink import write_handoff_snapshot
from arb_monitor.ui.server import create_console_app


def _make_packet(
    *,
    cid: str,
    rank: int,
    tier: str,
    score: float,
    symbol: str,
) -> ExecutionCandidatePacket:
    now = datetime(2026, 11, 27, 19, 22, 5, tzinfo=timezone.utc)
    leg = ExecutionLegSpec(
        step=1,
        kind="CEX_SPOT_BUY",
        venue="binance",
        pair_or_route="SOL/USDT",
        in_asset="USDT",
        out_asset="SOL",
        in_amount=100.0,
        expected_out_amount=0.666,
        min_out_amount=0.659,
        fee_usd=0.1,
        estimated_seconds=2,
    )
    return ExecutionCandidatePacket(
        candidate_id=cid,
        ts=now,
        rank=rank,
        handoff_tier=tier,  # type: ignore[arg-type]
        actionability_score=score,
        score_breakdown=ScoreBreakdown(
            profit_score=24.0,
            liquidity_score=22.0,
            stability_score=18.0,
            trust_score=14.0,
            timeliness_simplicity_score=8.0,
        ),
        target_canonical_id=symbol.lower(),
        target_symbol=symbol,
        route_type="MULTI_HOP",
        path_signature=f"sig_{cid}",
        path_summary=f"USDT->SOL->{symbol}->USDT",
        hop_count=3,
        leg_count=5,
        estimated_total_duration_s=95,
        recommended_trial_capital_usd=100.0,
        optimal_capital_usd=1000.0,
        max_viable_capital_usd=2500.0,
        raw_spread_pct=0.28,
        net_spread_500_pct=0.26,
        expected_net_spread_pct=0.25,
        expected_net_profit_usd=250.0,
        projected_arrival_spread_pct=0.24,
        consecutive_duration_min=2,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=(tier != "REJECTED")),
        legs=[leg],
        trial_legs=[leg],
    )


@pytest.mark.asyncio
async def test_console_api_cold_start_empty_data_dir(tmp_path: Path) -> None:
    app = create_console_app(data_dir=tmp_path)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r_html = await client.get("/")
        assert r_html.status_code == 200
        assert "http://" not in r_html.text and "https://" not in r_html.text

        r_status = await client.get("/api/v1/status")
        assert r_status.status_code == 200
        assert r_status.json()["total_candidates"] == 0

        r_top = await client.get("/api/v1/candidates/top")
        assert r_top.status_code == 200
        assert r_top.json()["candidates"] == []

        r_all = await client.get("/api/v1/candidates/all")
        assert r_all.status_code == 200
        assert r_all.json()["candidates"] == []

        r_anom = await client.get("/api/v1/anomalies/recent")
        assert r_anom.status_code == 200
        assert r_anom.json()["anomalies"] == []

        r_map = await client.get("/api/v1/mappings/summary")
        assert r_map.status_code == 200
        assert r_map.json()["total_mappings"] == 0


@pytest.mark.asyncio
async def test_console_api_populated_handoff_and_mappings(tmp_path: Path) -> None:
    now = datetime(2026, 11, 27, 19, 22, 5, tzinfo=timezone.utc)
    p_a = _make_packet(cid="c1", rank=1, tier="TIER_A_TRIAL_EXEC", score=86.0, symbol="POPCAT")
    p_b = _make_packet(cid="c2", rank=2, tier="TIER_B_AI_AUDIT_FIRST", score=68.0, symbol="MINT")
    p_r = _make_packet(cid="c3", rank=3, tier="REJECTED", score=10.0, symbol="SLOW")

    snapshot = HandoffCycleSnapshot(
        cycle_ts=now,
        cycle_duration_s=1.25,
        active_hub_count=12,
        total_candidates=3,
        tier_counts={
            "TIER_A_TRIAL_EXEC": 1,
            "TIER_B_AI_AUDIT_FIRST": 1,
            "REJECTED": 1,
        },
        top_candidates=[p_a, p_b],
        all_candidates=[p_a, p_b, p_r],
    )
    write_handoff_snapshot(tmp_path, snapshot)

    mappings = [
        VenueAssetMapping(
            canonical_id="popcat",
            venue_type="CEX",
            venue_name="gate",
            venue_symbol="POPCAT/USDT",
            base_symbol="POPCAT",
            chain_id="solana:mainnet",
            contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
            decimals=9,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="mint",
            venue_type="CEX",
            venue_name="gate",
            venue_symbol="MINT/USDT",
            base_symbol="MINT",
            chain_id="eip155:8453",
            contract_address="0x1111111111111111111111111111111111111111",
            decimals=18,
            wallet_status_verified=False,
        ),
    ]
    save_mapping_parquet(mappings, tmp_path / "mapping" / "asset_mapping.parquet")

    app = create_console_app(data_dir=tmp_path)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r_top = await client.get("/api/v1/candidates/top?tiers=TIER_A_TRIAL_EXEC&min_score=75")
        assert r_top.status_code == 200
        cands = r_top.json()["candidates"]
        assert len(cands) == 1
        assert cands[0]["target_symbol"] == "POPCAT"
        assert cands[0]["rank"] == 1

        r_all = await client.get("/api/v1/candidates/all")
        assert r_all.status_code == 200
        assert len(r_all.json()["candidates"]) == 3

        r_map = await client.get("/api/v1/mappings/summary")
        assert r_map.status_code == 200
        m_data = r_map.json()
        assert m_data["total_mappings"] == 2
        assert m_data["verified_wallet_mappings"] == 1
        assert m_data["by_venue"]["gate"]["total"] == 2
        assert m_data["by_venue"]["gate"]["verified"] == 1


@pytest.mark.asyncio
async def test_cli_flags_and_print_table_dry_run(tmp_path: Path, capsys) -> None:
    parser = build_arg_parser()
    parsed = parser.parse_args(
        ["--serve", "--ui-only", "--host", "0.0.0.0", "--port", "9090", "--print-table"]
    )
    assert parsed.serve is True
    assert parsed.ui_only is True
    assert parsed.host == "0.0.0.0"
    assert parsed.port == 9090
    assert parsed.print_table is True

    rc = await async_main(
        [
            "--once",
            "--dry-run",
            "--fixture-bundle",
            "tests/fixtures/recorded_multihop_bundle.json",
            "--print-table",
            "--data-dir",
            str(tmp_path),
        ]
    )
    assert rc == 0
    captured = capsys.readouterr()
    assert "POPCAT" in captured.out
    assert (tmp_path / "handoff" / "latest_candidates.json").exists()
