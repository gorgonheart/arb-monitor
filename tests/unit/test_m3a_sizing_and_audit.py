from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.paper.cli import build_arg_parser
from arb_monitor.paper.models import PaperTradeRecord
from arb_monitor.paper.report import generate_paper_drift_report, render_paper_report_markdown
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import (
    PAPER_TRADES_ARROW_SCHEMA,
    PaperTradeSink,
    query_paper_decisions,
    query_paper_trades,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
MEME_ADDR = "0x5555555555555555555555555555555555555555"


def _make_meme_packet(
    *,
    cid: str = "meme-1",
    sig: str = "CEX(binance)->WD(eth)->DEX(kyberswap):meme",
    canonical_id: str = "memecoin-2",
    symbol: str = "MEME",
    tier: str = "TIER_A_TRIAL_EXEC",
    score: float = 77.5,
    ai_verdict: str = "UNCERTAIN",
    optimal_capital_usd: float = 2500.0,
    trial_capital_usd: float = 500.0,
    ts: datetime | None = None,
) -> ExecutionCandidatePacket:
    now = ts or datetime(2026, 12, 2, 22, 25, tzinfo=timezone.utc)

    def _legs_for(cap: float) -> list[ExecutionLegSpec]:
        return [
            ExecutionLegSpec(
                step=0,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route=f"{symbol}/USDT",
                in_asset="USDT",
                out_asset=symbol,
                in_amount=cap,
                expected_out_amount=cap * 0.999,
                min_out_amount=cap * 0.99,
                fee_usd=cap * 0.001,
                estimated_seconds=2,
            ),
            ExecutionLegSpec(
                step=1,
                kind="ONCHAIN_WITHDRAW",
                venue="binance",
                chain_id="eip155:1",
                pair_or_route="binance->eip155:1",
                in_asset=symbol,
                out_asset=symbol,
                in_contract=MEME_ADDR,
                out_contract=MEME_ADDR,
                in_amount=cap * 0.999,
                expected_out_amount=cap * 0.995,
                min_out_amount=cap * 0.995,
                fee_usd=1.0,
                estimated_seconds=60,
            ),
            ExecutionLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="kyberswap",
                chain_id="eip155:1",
                pair_or_route=f"{symbol}->USDT",
                in_asset=symbol,
                out_asset="USDT",
                in_contract=MEME_ADDR,
                out_contract=ETH_USDT,
                in_amount=cap * 0.995,
                expected_out_amount=cap * 1.035,
                min_out_amount=cap * 1.02,
                fee_usd=0.5,
                estimated_seconds=12,
            ),
        ]

    opt_legs = _legs_for(optimal_capital_usd)
    tri_legs = _legs_for(trial_capital_usd)
    cap_profile = CapacityProfile(
        optimal_size_usd=optimal_capital_usd,
        max_viable_size_usd=optimal_capital_usd,
        max_single_profit_usd=optimal_capital_usd * 0.03,
        sweet_spot_label="MEDIUM",
        simulations=[
            SpreadSimulation(
                capital_usd=c,
                gross_spread_pct=0.04,
                net_spread_pct=0.03,
                net_profit_usd=c * 0.03,
                feasible=True,
            )
            for c in (100.0, 250.0, 500.0, 1000.0, 2500.0)
            if c <= optimal_capital_usd
        ],
    )
    return ExecutionCandidatePacket(
        candidate_id=cid,
        ts=now,
        rank=1,
        handoff_tier=tier,  # type: ignore[arg-type]
        actionability_score=score,
        score_breakdown=ScoreBreakdown(
            profit_score=22.0,
            liquidity_score=20.0,
            stability_score=14.0,
            trust_score=13.5,
            timeliness_simplicity_score=8.0,
        ),
        target_canonical_id=canonical_id,
        target_symbol=symbol,
        route_type="MULTI_HOP",
        path_signature=sig,
        path_summary=f"USDT->{symbol}->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=74,
        recommended_trial_capital_usd=trial_capital_usd,
        optimal_capital_usd=optimal_capital_usd,
        max_viable_capital_usd=optimal_capital_usd,
        raw_spread_pct=0.045,
        net_spread_500_pct=0.034,
        expected_net_spread_pct=0.034,
        expected_net_profit_usd=optimal_capital_usd * 0.034,
        projected_arrival_spread_pct=0.03,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        ai_verdict=ai_verdict,  # type: ignore[arg-type]
        capacity=cap_profile,
        legs=opt_legs,
        trial_legs=tri_legs,
    )


def _meme_mappings() -> list[VenueAssetMapping]:
    return [
        VenueAssetMapping(
            canonical_id="memecoin-2",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="MEME",
            base_symbol="MEME",
            chain_id="eip155:1",
            contract_address=MEME_ADDR,
            decimals=6,
        )
    ]


@pytest.mark.asyncio
async def test_optimal_mode_downsizes_on_thin_pool_exit_precheck_backlash(
    tmp_path: Path,
) -> None:
    """Ruling #2: MEME $2500 yields negative precheck spread, $1000 < marginal, $500 passes -> downsize to $500."""
    t0 = datetime(2026, 12, 2, 22, 25, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    # Simulate realistic AMM slippage curve:
    # >= 2000 tokens -> 0.98x (negative spread -2%)
    # >= 900 tokens  -> 1.002x (+0.2% < 0.5% marginal threshold)
    # <= 600 tokens  -> 1.025x (+2.5% >= 0.5% marginal threshold)
    def _slippage_dex(request: httpx.Request) -> httpx.Response:
        amt_in_raw = int(request.url.params["amountIn"])
        tokens = amt_in_raw / 1e6
        if tokens >= 2000.0:
            mult = 0.98
        elif tokens >= 900.0:
            mult = 1.002
        else:
            mult = 1.025
        out_raw = int(round(amt_in_raw * mult))
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(out_raw), "gasUsd": "0.5"}}},
        )

    settings = AppSettings()
    settings.thresholds.marginal_capacity_spread_pct = 0.005
    pkt = _make_meme_packet(optimal_capital_usd=2500.0, trial_capital_usd=500.0, ai_verdict="UNCERTAIN", ts=t0)

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        return [pkt]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_slippage_dex)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        capital_mode="optimal",
        mappings=_meme_mappings(),
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
        precheck_exit_before_entry=True,
        enable_optimal_downsizing=True,
    )
    try:
        records = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(records) == 1
    rec = records[0]
    assert rec.capital_usd == pytest.approx(500.0)
    assert rec.downsized_from_usd == pytest.approx(2500.0)
    assert rec.ai_verdict == "UNCERTAIN"
    assert rec.realized_net_profit_usd > 0.0
    assert sim.downsized_count == 1

    decisions = query_paper_decisions(tmp_path, hours=24.0, now_ts=t0 + timedelta(minutes=1))
    assert len(decisions) == 1
    assert decisions[0].outcome == "ADMITTED_DOWNSIZED"
    assert decisions[0].requested_capital_usd == pytest.approx(2500.0)
    assert decisions[0].admitted_capital_usd == pytest.approx(500.0)


@pytest.mark.asyncio
async def test_decision_audit_funnel_and_ai_verdict_report_attribution(
    tmp_path: Path,
) -> None:
    """Rulings #1 & #3: Mixed poll emits exact JSONL decisions and report aggregates funnel + by_ai_verdict."""
    t0 = datetime(2026, 12, 2, 22, 20, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _ok_dex(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(amt * 1.04)), "gasUsd": "0.5"}}},
        )

    pkts = [
        # Admitted TIER_A (UNCERTAIN)
        _make_meme_packet(
            cid="a-uncertain",
            sig="sig-a-1",
            canonical_id="memecoin-2",
            tier="TIER_A_TRIAL_EXEC",
            score=77.5,
            ai_verdict="UNCERTAIN",
            ts=t0,
        ),
        # Rejected by canonical dedup (same canonical_id, lower score)
        _make_meme_packet(
            cid="a-dup",
            sig="sig-a-2",
            canonical_id="memecoin-2",
            tier="TIER_A_TRIAL_EXEC",
            score=70.0,
            ai_verdict="SKIPPED",
            ts=t0,
        ),
        # Rejected by TIER_B AI gate (SKIPPED)
        _make_meme_packet(
            cid="b-skipped",
            sig="sig-b-1",
            canonical_id="spark",
            symbol="SPK",
            tier="TIER_B_AI_AUDIT_FIRST",
            score=66.0,
            ai_verdict="SKIPPED",
            ts=t0,
        ),
        # Admitted TIER_B (OPPORTUNITY)
        _make_meme_packet(
            cid="b-opp",
            sig="sig-b-2",
            canonical_id="brkbb",
            symbol="BRKBB",
            tier="TIER_B_AI_AUDIT_FIRST",
            score=72.0,
            ai_verdict="OPPORTUNITY",
            ts=t0,
        ),
    ]

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        return pkts

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_ok_dex)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        allowed_tiers=("TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST"),
        capital_mode="trial",
        mappings=_meme_mappings(),
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
        precheck_exit_before_entry=True,
        max_per_canonical_per_cycle=1,
        require_ai_verdict_for_tier_b=True,
    )
    try:
        records = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(records) == 2
    assert {r.candidate_id for r in records} == {"a-uncertain", "b-opp"}

    report = generate_paper_drift_report(
        tmp_path, hours=24.0, min_trades=1, now_ts=t0 + timedelta(hours=1)
    )
    assert report.decision_funnel == {
        "ADMITTED": 2,
        "REJECTED_AI_VERDICT": 1,
        "REJECTED_CANONICAL_DEDUP": 1,
    }
    assert set(report.by_ai_verdict.keys()) == {"UNCERTAIN", "OPPORTUNITY"}
    assert report.by_ai_verdict["UNCERTAIN"]["trades"] == 1
    assert report.by_ai_verdict["OPPORTUNITY"]["trades"] == 1

    md = render_paper_report_markdown(report)
    assert "Breakdown by AI Verdict" in md
    assert "Entry Decision Funnel" in md
    assert "REJECTED_AI_VERDICT" in md


def test_legacy_paper_parquet_without_ai_verdict_and_downsized_reads_as_unknown(
    tmp_path: Path,
) -> None:
    """Anti-Goal: Legacy Parquet files lacking ai_verdict & downsized_from_usd must still load cleanly."""
    t0 = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
    part_dir = tmp_path / "timeseries" / "paper_trades" / "dt=2026-12-02"
    part_dir.mkdir(parents=True, exist_ok=True)
    legacy_schema = pa.schema(
        [
            f
            for f in PAPER_TRADES_ARROW_SCHEMA
            if f.name not in {"ai_verdict", "downsized_from_usd"}
        ]
    )
    legacy_row = {
        "trade_id": "legacy-1",
        "candidate_id": "cand-1",
        "path_signature": "sig-1",
        "route_type": "CEX_DEX",
        "target_canonical_id": "spk",
        "target_symbol": "SPK",
        "handoff_tier": "TIER_B_AI_AUDIT_FIRST",
        "capital_mode": "trial",
        "t0_ts": t0,
        "t_exit_ts": t0 + timedelta(seconds=60),
        "simulated_transit_s": 60.0,
        "capital_usd": 500.0,
        "predicted_net_spread_pct": 0.02,
        "predicted_net_profit_usd": 10.0,
        "realized_v_out_usd": 508.0,
        "realized_net_spread_pct": 0.016,
        "realized_net_profit_usd": 8.0,
        "drift_usd": -2.0,
        "drift_bps": -40.0,
        "exit_quote_rtt_ms": 15.0,
        "exit_feasible": True,
        "exit_infeasible_reason": None,
        "win": True,
        "wallet_status_verified": True,
        "legs_json": "[]",
    }
    pq.write_table(
        pa.Table.from_pylist([legacy_row], schema=legacy_schema),
        part_dir / "part-legacy.parquet",
    )

    df = query_paper_trades(tmp_path, hours=168.0, now_ts=t0 + timedelta(hours=1))
    row = df.to_dicts()[0]
    assert row["ai_verdict"] is None
    assert row["downsized_from_usd"] is None

    report = generate_paper_drift_report(
        tmp_path, hours=168.0, min_trades=1, now_ts=t0 + timedelta(hours=1)
    )
    assert "UNKNOWN" in report.by_ai_verdict
    assert report.by_ai_verdict["UNKNOWN"]["trades"] == 1
    assert report.downsized_trades == 0


def test_paper_cli_exposes_downsize_and_precheck_spread_flags() -> None:
    args = build_arg_parser().parse_args(
        ["run", "--no-optimal-downsize", "--min-precheck-spread-pct", "0.01"]
    )
    assert args.no_optimal_downsize is True
    assert args.min_precheck_spread_pct == pytest.approx(0.01)


@pytest.mark.asyncio
async def test_paper_simulator_caps_hourly_admissions_per_symbol_with_audit_reason(
    tmp_path: Path,
) -> None:
    """Task D2: Rolling 1h per-symbol cap blocks > max_symbol_trades_per_hour with REJECTED_SYMBOL_CONCENTRATION."""
    base_t0 = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)
    current_t = [base_t0]

    async def fake_sleep(_sec: float) -> None:
        return None

    def _ok_dex(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(amt * 1.10)), "gasUsd": "0.2"}}},
        )

    poll_idx = [0]

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        idx = poll_idx[0]
        poll_idx[0] += 1
        return [
            _make_meme_packet(
                cid=f"xstrc-{idx}",
                sig=f"sig-xstrc-{idx}",
                canonical_id="memecoin-2",
                symbol="XSTRC",
                tier="TIER_A_TRIAL_EXEC",
                score=82.0,
                ai_verdict="OPPORTUNITY",
                ts=current_t[0],
            )
        ]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_ok_dex)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    settings = AppSettings()
    assert settings.thresholds.max_symbol_trades_per_hour == 4
    sim = PaperDriftSimulator(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        allowed_tiers=("TIER_A_TRIAL_EXEC",),
        capital_mode="trial",
        min_repeat_interval_s=0.0,
        mappings=_meme_mappings(),
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: current_t[0],
        precheck_exit_before_entry=True,
        max_symbol_trades_per_hour=2,
    )
    try:
        r1 = await sim.poll_and_simulate_once()
        current_t[0] = base_t0 + timedelta(minutes=10)
        r2 = await sim.poll_and_simulate_once()
        current_t[0] = base_t0 + timedelta(minutes=20)
        r3 = await sim.poll_and_simulate_once()
        # After 61 minutes from first trade, rolling 1h window frees a slot
        current_t[0] = base_t0 + timedelta(minutes=65)
        r4 = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(r1) == 1
    assert len(r2) == 1
    assert len(r3) == 0
    assert len(r4) == 1

    report = generate_paper_drift_report(
        tmp_path, hours=24.0, min_trades=1, now_ts=base_t0 + timedelta(hours=2)
    )
    assert report.decision_funnel.get("ADMITTED") == 3
    assert report.decision_funnel.get("REJECTED_SYMBOL_CONCENTRATION") == 1


def test_health_monitor_status_summary_reports_rss_and_swap_telemetry() -> None:
    from arb_monitor.config import OpsHealthConfig
    from arb_monitor.ops.health import HealthMonitor, collect_process_memory_snapshot

    snap = collect_process_memory_snapshot()
    assert "rss_mb" in snap and "swap_used_mb" in snap
    assert snap["rss_mb"] is None or snap["rss_mb"] > 0.0

    mon = HealthMonitor(
        OpsHealthConfig(),
        memory_snapshot_fn=lambda: {"rss_mb": 1227.5, "swap_used_mb": 3100.0},
    )
    summary = mon.status_summary()
    assert summary["healthy"] is True
    assert summary["rss_mb"] == pytest.approx(1227.5)
    assert summary["swap_used_mb"] == pytest.approx(3100.0)
