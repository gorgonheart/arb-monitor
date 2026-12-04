from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from arb_monitor.config import AppSettings
from arb_monitor.diagnostics.preflight import PreflightReport, _strict_passed, run_preflight
from arb_monitor.diagnostics.report import (
    ShadowRunReport,
    generate_shadow_run_report,
    render_shadow_report_markdown,
)
from arb_monitor.mapping.builder import save_mapping_parquet
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    CycleTelemetryRecord,
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.storage.sink import BufferedParquetSink

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"


def _make_packet(
    *,
    cid: str,
    ts: datetime,
    rank: int,
    tier: str,
    score: float,
    profit_usd: float,
    ai_verdict: str = "OPPORTUNITY",
    hard_reject_reasons: list[str] | None = None,
    dislocation_flags: list[str] | None = None,
) -> ExecutionCandidatePacket:
    leg = ExecutionLegSpec(
        step=1,
        kind="CEX_SPOT_BUY",
        venue="binance",
        pair_or_route="SOL/USDT",
        in_asset="USDT",
        out_asset="SOL",
        in_amount=100.0,
        expected_out_amount=0.7,
        min_out_amount=0.69,
        fee_usd=0.1,
        estimated_seconds=2,
    )
    reasons = hard_reject_reasons or []
    flags = dislocation_flags or []
    return ExecutionCandidatePacket(
        candidate_id=cid,
        ts=ts,
        rank=rank,
        handoff_tier=tier,  # type: ignore[arg-type]
        actionability_score=score,
        score_breakdown=ScoreBreakdown(
            profit_score=24.0,
            liquidity_score=20.0,
            stability_score=16.0,
            trust_score=12.0,
            timeliness_simplicity_score=8.0,
        ),
        target_canonical_id=f"tok-{cid}",
        target_symbol=f"TOK{cid.upper()}",
        route_type="MULTI_HOP",
        path_signature=f"sig_{cid}",
        path_summary=f"USDT->SOL->TOK{cid.upper()}->USDT",
        hop_count=3,
        leg_count=4,
        estimated_total_duration_s=95,
        recommended_trial_capital_usd=100.0,
        optimal_capital_usd=1000.0,
        max_viable_capital_usd=2500.0,
        raw_spread_pct=0.25,
        net_spread_500_pct=0.22,
        expected_net_spread_pct=0.20,
        expected_net_profit_usd=profit_usd,
        projected_arrival_spread_pct=0.18,
        wallet_status_verified=True,
        risk_profile=RiskProfile(
            hard_reject_passed=(len(reasons) == 0),
            hard_reject_reasons=reasons,
            dislocation_flags=flags,
        ),
        ai_verdict=ai_verdict,  # type: ignore[arg-type]
        legs=[leg],
        trial_legs=[leg],
    )


@pytest.mark.asyncio
async def test_preflight_offline_never_leaks_secrets(monkeypatch) -> None:
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "super-secret-xyz")
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_SECRET", "super-secret-abc")

    settings = AppSettings.from_yaml(CONFIG_PATH)
    report = await run_preflight(settings, config_path=CONFIG_PATH, offline=True)
    assert isinstance(report, PreflightReport)
    assert report.observation_only is True
    assert report.llm_ready is False

    by_id = {v.venue_id: v for v in report.venues}
    assert by_id["binance"].has_api_key is True
    assert by_id["binance"].has_api_secret is True
    assert by_id["gate"].has_api_key is False

    dumped = report.model_dump_json()
    assert "super-secret-xyz" not in dumped
    assert "super-secret-abc" not in dumped


@pytest.mark.asyncio
async def test_preflight_marks_webhook_ready_when_wecom_configured() -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.webhook.telegram_bot_token = None
    settings.webhook.telegram_chat_id = None
    settings.webhook.feishu_webhook_url = None
    settings.webhook.wecom_webhook_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test-wecom"

    report = await run_preflight(settings, config_path=CONFIG_PATH, offline=True)
    assert report.webhook_ready is True
    assert not any("webhook" in w.lower() for w in report.warnings)


def test_shadow_run_report_cold_start_empty_dir(tmp_path: Path) -> None:
    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert isinstance(report, ShadowRunReport)
    assert report.total_cycles == 0
    assert report.exit_gate.passed is False

    md = render_shadow_report_markdown(report)
    assert "Runtime & Latency Summary" in md
    assert "Wallet Verification Coverage" in md
    assert "Funnel, Tier & Trap Attribution" in md
    assert "Top Multi-Hop Candidates" in md
    assert "Calibration Recommendations & M1 Exit Gate Verdict" in md


@pytest.mark.asyncio
async def test_shadow_run_report_populated_26h_passes_exit_gate(tmp_path: Path) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    t0 = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc)

    for idx in range(27):
        ts = t0 + timedelta(hours=idx)
        is_disc = idx % 10 == 0
        duration = 18.0 if is_disc else (2.0 + (idx % 5))
        rec = CycleTelemetryRecord(
            ts=ts,
            cycle_number=idx + 1,
            cycle_duration_s=duration,
            is_discovery_cycle=is_disc,
            coarse_quotes_count=200,
            stage1_noise_pools_filtered=2,
            stage1_paths_count=10,
            stage2_evaluated_count=10,
            edge_cache_hits=6,
            edge_cache_misses=4,
            edge_cache_hit_rate=0.6,
            tier_a_count=1,
            tier_b_count=1,
            watchlist_count=1,
            quarantined_count=1,
            rejected_count=1,
            ai_calls_count=1,
            alerts_dispatched=1,
            collector_error_count=0,
            wallet_verified_json=json.dumps({}),
        )
        await sink.enqueue_cycle_telemetry(rec)

    t_last = t0 + timedelta(hours=26)
    packets = [
        _make_packet(
            cid="a1",
            ts=t_last,
            rank=1,
            tier="TIER_A_TRIAL_EXEC",
            score=84.0,
            profit_usd=120.0,
            ai_verdict="OPPORTUNITY",
        ),
        _make_packet(
            cid="q1",
            ts=t_last,
            rank=2,
            tier="QUARANTINED",
            score=52.0,
            profit_usd=45.0,
            ai_verdict="SKIPPED",
            dislocation_flags=["CORP_ACTION_SPLIT_SUSPECT"],
        ),
        _make_packet(
            cid="r1",
            ts=t_last,
            rank=3,
            tier="REJECTED",
            score=10.0,
            profit_usd=5.0,
            ai_verdict="TRAP",
            hard_reject_reasons=["bridge_latency_exceeded"],
        ),
    ]
    await sink.enqueue_candidate_packets(packets)
    await sink.flush_all()

    mappings: list[VenueAssetMapping] = []
    for venue in ("binance", "okx", "gate"):
        for i in range(10):
            mappings.append(
                VenueAssetMapping(
                    canonical_id=f"asset-{i}",
                    venue_type="CEX",
                    venue_name=venue,
                    venue_symbol=f"A{i}/USDT",
                    base_symbol=f"A{i}",
                    chain_id="solana:mainnet",
                    contract_address=f"Addr{i}",
                    decimals=9,
                    wallet_status_verified=(i < 9),
                )
            )
    save_mapping_parquet(mappings, tmp_path / "mapping" / "asset_mapping.parquet")

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.total_cycles == 27
    assert report.observed_span_hours == pytest.approx(26.0)
    assert report.regular_cycle_p95_s < 15.0
    assert report.discovery_cycle_max_s == pytest.approx(18.0)
    assert report.total_noise_pools_filtered == 54
    assert report.exit_gate.span_hours_ok is True
    assert report.exit_gate.regular_cycle_p95_ok is True
    assert report.exit_gate.wallet_coverage_ok is True
    assert report.exit_gate.zero_fatal_errors_ok is True
    assert report.exit_gate.passed is True
    assert report.top_hard_reject_reasons["bridge_latency_exceeded"] == 1
    assert report.top_dislocation_flags["CORP_ACTION_SPLIT_SUSPECT"] == 1
    assert "p50" in report.score_quantiles
    assert len(report.calibration_recommendations) >= 1

    # The p95 gate limit is overridable so a staged rollout can be graded at a looser bound.
    assert report.regular_p95_limit_s == pytest.approx(120.0)
    strict = generate_shadow_run_report(tmp_path, hours=72.0, max_regular_p95_s=0.001)
    assert strict.exit_gate.regular_cycle_p95_ok is False
    assert strict.regular_p95_limit_s == pytest.approx(0.001)
    relaxed = generate_shadow_run_report(tmp_path, hours=72.0, max_regular_p95_s=180.0)
    assert relaxed.exit_gate.regular_cycle_p95_ok is True


async def _seed_telemetry_cycles(
    base_dir: Path,
    *,
    num_cycles: int,
    error_cycle_indices: set[int] = frozenset(),  # type: ignore[assignment]
    regular_duration_s: float = 38.0,
    span_hours: float = 26.0,
) -> None:
    sink = BufferedParquetSink(base_dir=base_dir, max_rows=5000, flush_interval_s=300.0)
    t0 = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc)
    step = timedelta(hours=span_hours) / max(1, num_cycles - 1) if num_cycles > 1 else timedelta(0)
    for idx in range(num_cycles):
        ts = t0 + step * idx
        rec = CycleTelemetryRecord(
            ts=ts,
            cycle_number=idx + 1,
            cycle_duration_s=regular_duration_s,
            is_discovery_cycle=False,
            coarse_quotes_count=100,
            stage1_noise_pools_filtered=1,
            stage1_paths_count=5,
            stage2_evaluated_count=5,
            edge_cache_hits=3,
            edge_cache_misses=2,
            edge_cache_hit_rate=0.6,
            tier_a_count=0,
            tier_b_count=1,
            watchlist_count=1,
            quarantined_count=0,
            rejected_count=0,
            ai_calls_count=0,
            alerts_dispatched=0,
            collector_error_count=1 if idx in error_cycle_indices else 0,
            wallet_verified_json=json.dumps({}),
        )
        await sink.enqueue_cycle_telemetry(rec)
    await sink.flush_all()


def _seed_venue_mapping(
    base_dir: Path,
    venues_verified: dict[str, tuple[int, int]],
) -> None:
    mappings: list[VenueAssetMapping] = []
    for venue, (verified_n, total_n) in venues_verified.items():
        for i in range(total_n):
            mappings.append(
                VenueAssetMapping(
                    canonical_id=f"asset-{i}",
                    venue_type="CEX",
                    venue_name=venue,
                    venue_symbol=f"A{i}/USDT",
                    base_symbol=f"A{i}",
                    chain_id="solana:mainnet",
                    contract_address=f"Addr{i}",
                    decimals=9,
                    wallet_status_verified=(i < verified_n),
                )
            )
    save_mapping_parquet(mappings, base_dir / "mapping" / "asset_mapping.parquet")


@pytest.mark.asyncio
async def test_report_calibration_quantiles_exclude_quarantined_traps(tmp_path: Path) -> None:
    """QUARANTINED packets are trap evidence, never calibration input.

    Regression guard for the 60min preflight run: SNDK.US/SNDKB unit-mismatch traps
    (score 97.6, net profit $6832) dominated the score/profit quantiles and produced a
    bogus "tune tier_a_min_score" recommendation for the 26h report.
    """
    await _seed_telemetry_cycles(tmp_path, num_cycles=3)
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    t_last = datetime(2026, 11, 27, 2, 0, tzinfo=timezone.utc)
    await sink.enqueue_candidate_packets(
        [
            _make_packet(
                cid="w1",
                ts=t_last,
                rank=1,
                tier="WATCHLIST",
                score=70.0,
                profit_usd=30.0,
            ),
            _make_packet(
                cid="q1",
                ts=t_last,
                rank=2,
                tier="QUARANTINED",
                score=97.6,
                profit_usd=6832.71,
                ai_verdict="SKIPPED",
                dislocation_flags=["CORP_ACTION_SPLIT_SUSPECT", "TOKENIZED_STOCK_UNIT_MISMATCH"],
            ),
            _make_packet(
                cid="r1",
                ts=t_last,
                rank=3,
                tier="REJECTED",
                score=10.0,
                profit_usd=5.0,
                ai_verdict="TRAP",
                hard_reject_reasons=["insufficient_liquidity"],
            ),
        ]
    )
    await sink.flush_all()

    report = generate_shadow_run_report(tmp_path, hours=72.0)

    assert report.actionable_packet_count == 1
    assert report.quarantined_packet_count == 1
    assert report.score_quantiles["p50"] == pytest.approx(70.0)
    assert report.profit_quantiles_usd["p50"] == pytest.approx(30.0)
    assert max(report.profit_quantiles_usd.values()) < 6832.71
    assert report.top_candidates[0]["handoff_tier"] == "WATCHLIST"

    md = render_shadow_report_markdown(report)
    assert "actionable" in md.lower()
    assert "quarantined" in md.lower()


@pytest.mark.asyncio
async def test_report_withholds_tier_tuning_when_every_candidate_is_quarantined(
    tmp_path: Path,
) -> None:
    """With zero actionable candidates the report must refuse to tune tier gates on traps."""
    await _seed_telemetry_cycles(tmp_path, num_cycles=3)
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    t_last = datetime(2026, 11, 27, 2, 0, tzinfo=timezone.utc)
    await sink.enqueue_candidate_packets(
        [
            _make_packet(
                cid="q1",
                ts=t_last,
                rank=1,
                tier="QUARANTINED",
                score=97.61,
                profit_usd=6832.71,
                ai_verdict="SKIPPED",
                dislocation_flags=["CORP_ACTION_SPLIT_SUSPECT"],
            ),
            _make_packet(
                cid="q2",
                ts=t_last,
                rank=2,
                tier="QUARANTINED",
                score=88.25,
                profit_usd=33694.17,
                ai_verdict="SKIPPED",
                dislocation_flags=["TOKENIZED_STOCK_UNIT_MISMATCH"],
            ),
        ]
    )
    await sink.flush_all()

    report = generate_shadow_run_report(tmp_path, hours=72.0)

    assert report.actionable_packet_count == 0
    assert report.quarantined_packet_count == 2
    assert report.score_quantiles == {}
    assert report.profit_quantiles_usd == {}

    joined = " ".join(report.calibration_recommendations)
    # No recommendation may *propose* tuning the gates; only an explicit withholding notice.
    assert "consider tuning" not in joined
    assert "Calibrate tier_a_min_score" not in joined
    assert "withheld" in joined.lower()
    assert "quarantined" in joined.lower()


@pytest.mark.asyncio
async def test_binance_first_m1_gate_passes_at_38s_p95_without_3_cexs_or_80pct(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _seed_telemetry_cycles(tmp_path, num_cycles=27, regular_duration_s=38.0)
    _seed_venue_mapping(tmp_path, {"binance": (5, 20)})

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.exit_gate.regular_cycle_p95_ok is True
    assert report.exit_gate.wallet_coverage_ok is True
    assert report.exit_gate.passed is True
    assert report.required_cex_venues == ["binance"]

    strict_multi = generate_shadow_run_report(
        tmp_path,
        hours=72.0,
        required_cex_venues=("binance", "okx", "gate"),
        min_cex_verified_ratio=0.80,
    )
    assert strict_multi.exit_gate.wallet_coverage_ok is False
    assert strict_multi.exit_gate.passed is False

    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "ro-binance-key")
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_SECRET", "ro-binance-sec")
    settings = AppSettings.from_yaml(CONFIG_PATH)
    preflight_report = await run_preflight(settings, config_path=CONFIG_PATH, offline=True)
    assert _strict_passed(preflight_report, offline=True, required_venues=("binance",)) is True
    assert _strict_passed(preflight_report, offline=True) is True

    settings_with_unkeyed_okx = settings.model_copy(
        update={
            "cexs": [
                c.model_copy(update={"enabled": True}) if c.id == "okx" else c
                for c in settings.cexs
            ]
        }
    )
    okx_report = await run_preflight(settings_with_unkeyed_okx, config_path=CONFIG_PATH, offline=True)
    assert _strict_passed(okx_report, offline=True, required_venues=("binance",)) is True
    assert _strict_passed(okx_report, offline=True) is False


@pytest.mark.asyncio
async def test_error_budget_tolerates_a_few_degraded_cycles(tmp_path: Path) -> None:
    await _seed_telemetry_cycles(tmp_path, num_cycles=100, error_cycle_indices={10, 50})
    _seed_venue_mapping(tmp_path, {"binance": (5, 20)})

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.error_cycles == 2
    assert report.error_cycle_ratio == pytest.approx(0.02)
    assert report.exit_gate.zero_fatal_errors_ok is True
    assert report.exit_gate.passed is True


@pytest.mark.asyncio
async def test_error_budget_rejects_a_sustained_outage(tmp_path: Path) -> None:
    await _seed_telemetry_cycles(tmp_path, num_cycles=100, error_cycle_indices={10, 50, 90})
    _seed_venue_mapping(tmp_path, {"binance": (5, 20)})

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.error_cycles == 3
    assert report.error_cycle_ratio == pytest.approx(0.03)
    assert report.exit_gate.zero_fatal_errors_ok is False
    assert report.exit_gate.passed is False
    assert any("budget" in r for r in report.exit_gate.reasons)


def test_error_budget_zero_cycles_always_fails(tmp_path: Path) -> None:
    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.total_cycles == 0
    assert report.error_cycle_ratio == 0.0
    assert report.exit_gate.zero_fatal_errors_ok is False
    assert report.exit_gate.passed is False


@pytest.mark.asyncio
async def test_error_budget_cli_override_tightens_the_gate(tmp_path: Path) -> None:
    await _seed_telemetry_cycles(tmp_path, num_cycles=100, error_cycle_indices={10, 50})
    _seed_venue_mapping(tmp_path, {"binance": (5, 20)})

    report = generate_shadow_run_report(tmp_path, hours=72.0, max_error_cycle_ratio=0.001)
    assert report.exit_gate.zero_fatal_errors_ok is False
    assert report.exit_gate.passed is False


@pytest.mark.asyncio
async def test_stale_required_venue_rejects_even_with_full_ratio(tmp_path: Path) -> None:
    await _seed_telemetry_cycles(tmp_path, num_cycles=27)
    _seed_venue_mapping(tmp_path, {"binance": (10, 10), "okx": (10, 10)})
    freshness_path = tmp_path / "mapping" / "mapping_freshness.json"
    freshness_path.write_text(
        json.dumps({"stale_venues": ["okx"], "ts": "2026-11-28T00:00:00Z"}),
        encoding="utf-8",
    )

    report = generate_shadow_run_report(
        tmp_path, hours=72.0, required_cex_venues=("binance", "okx")
    )
    assert report.exit_gate.wallet_coverage_ok is False
    assert report.stale_required_venues == ["okx"]
    md = render_shadow_report_markdown(report)
    assert "okx (stale)" in md


@pytest.mark.asyncio
async def test_malformed_freshness_sidecar_is_ignored(tmp_path: Path) -> None:
    await _seed_telemetry_cycles(tmp_path, num_cycles=27)
    _seed_venue_mapping(tmp_path, {"binance": (10, 10)})
    freshness_path = tmp_path / "mapping" / "mapping_freshness.json"
    freshness_path.write_text("not json", encoding="utf-8")

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.stale_required_venues == []
    assert report.exit_gate.wallet_coverage_ok is True
    assert report.exit_gate.passed is True


async def test_wallet_coverage_grades_quoted_assets_not_full_universe(tmp_path: Path) -> None:
    """The gate must measure executability of quoted assets, not the CoinGecko fallback universe."""
    from arb_monitor.diagnostics.report import _compute_wallet_coverage
    from arb_monitor.models.market import CoarseQuote

    now = datetime.now(timezone.utc)
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    quotes = [
        CoarseQuote(
            ts=now,
            canonical_id=cid,
            symbol=f"{cid.upper()}",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair=f"{cid.upper()}/USDT",
            price_usd=1.0,
        )
        for cid in ("asset-0", "asset-1")
    ]
    await sink.enqueue_coarse_quotes(quotes)
    await sink.flush_all()

    mappings = [
        VenueAssetMapping(
            canonical_id=f"asset-{i}",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol=f"A{i}/USDT",
            base_symbol=f"A{i}",
            chain_id="solana:mainnet",
            contract_address=f"Addr{i}",
            decimals=9,
            wallet_status_verified=(i < 2),
        )
        for i in range(10)
    ]
    save_mapping_parquet(mappings, tmp_path / "mapping" / "asset_mapping.parquet")

    coverage = _compute_wallet_coverage(tmp_path, [], hours=72.0)
    binance = coverage["binance"]
    assert binance["quoted_total"] == 2
    assert binance["quoted_verified"] == 2
    assert binance["ratio"] == pytest.approx(1.0)
    assert binance["legacy_ratio"] == pytest.approx(0.2)


@pytest.mark.asyncio
async def test_shadow_run_report_handles_restarted_duplicate_cycle_numbers_in_same_partition(
    tmp_path: Path,
) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    t0 = datetime(2026, 11, 30, 10, 0, tzinfo=timezone.utc)
    # 2 restarts on the same day, each starting at cycle_number=1..5
    offsets_and_cycles = [
        (0, 1, 10.0),
        (1, 2, 12.0),
        (2, 3, 14.0),
        (3, 4, 16.0),
        (4, 5, 18.0),
        (10, 1, 20.0),
        (11, 2, 22.0),
        (12, 3, 24.0),
        (13, 4, 26.0),
        (14, 5, 28.0),
    ]
    for offset_min, cyc, dur in offsets_and_cycles:
        await sink.enqueue_cycle_telemetry(
            CycleTelemetryRecord(
                ts=t0 + timedelta(minutes=offset_min),
                cycle_number=cyc,
                cycle_duration_s=dur,
                is_discovery_cycle=False,
                coarse_quotes_count=100,
                stage1_noise_pools_filtered=1,
                stage1_paths_count=5,
                stage2_evaluated_count=5,
                edge_cache_hits=3,
                edge_cache_misses=2,
                edge_cache_hit_rate=0.6,
                tier_a_count=0,
                tier_b_count=0,
                watchlist_count=0,
                quarantined_count=0,
                rejected_count=0,
                ai_calls_count=0,
                alerts_dispatched=0,
                collector_error_count=0,
                wallet_verified_json="{}",
            )
        )
    await sink.flush_all()

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.total_cycles == 10
    assert report.observed_span_hours == pytest.approx(14.0 / 60.0, abs=1e-4)
    assert report.regular_cycle_p50_s == pytest.approx(19.0)
    assert report.regular_cycle_p95_s == pytest.approx(27.1)


async def _seed_fixed_step_telemetry(
    base_dir: Path,
    timestamps: list[datetime],
) -> None:
    sink = BufferedParquetSink(base_dir=base_dir, max_rows=5000, flush_interval_s=300.0)
    for idx, ts in enumerate(timestamps):
        await sink.enqueue_cycle_telemetry(
            CycleTelemetryRecord(
                ts=ts,
                cycle_number=idx + 1,
                cycle_duration_s=10.0,
                is_discovery_cycle=False,
                coarse_quotes_count=100,
                stage1_noise_pools_filtered=1,
                stage1_paths_count=5,
                stage2_evaluated_count=5,
                edge_cache_hits=3,
                edge_cache_misses=2,
                edge_cache_hit_rate=0.6,
                tier_a_count=0,
                tier_b_count=0,
                watchlist_count=0,
                quarantined_count=0,
                rejected_count=0,
                ai_calls_count=0,
                alerts_dispatched=0,
                collector_error_count=0,
                wallet_verified_json="{}",
            )
        )
    await sink.flush_all()


@pytest.mark.asyncio
async def test_hours_24_window_uses_continuous_pre_boundary_anchor(tmp_path: Path) -> None:
    """24.1h continuous 60s cadence with an anchor at cutoff-30s must pass span_hours_ok under --hours 24."""
    t_end = datetime(2026, 12, 1, 0, 30, 0, tzinfo=timezone.utc)
    # cutoff for 24h is 2026-11-30 00:30:00; step 60s back from t_end+0s to -24.1h, shifted by 30s so cutoff-30s and cutoff+30s exist
    # Let's make exact 60s cadence ending at t_end, starting at t_end - 24h - 90s (so points at cutoff-90s, cutoff-30s, cutoff+30s, ..., t_end)
    # Wait: if t_end - k*60s hits cutoff - 30s, then t_end - 24h is cutoff; offset by 30s:
    # Let t_start = t_end - timedelta(hours=24, seconds=30) with 60s steps? No, then t_start + 1440*60s = t_end - 30s.
    # Let's step backwards from t_end by 60s? If we step by 60s from t_end, we hit cutoff exactly!
    # To reproduce D1 (60s cadence straddling cutoff at -30s and +30s), place points at:
    # t_0 = t_end - 24h - 30s, and every 60s after that up to t_end - 30s, plus t_end itself (30s later).
    cutoff = t_end - timedelta(hours=24)
    timestamps = [cutoff - timedelta(seconds=30) + timedelta(minutes=i) for i in range(24 * 60 + 1)]
    # Last point in range is cutoff - 30s + 1440m = t_end - 30s; append t_end so max_ts=t_end and cutoff+30s is min in-window
    timestamps.append(t_end)
    await _seed_fixed_step_telemetry(tmp_path, timestamps)
    _seed_venue_mapping(tmp_path, {"binance": (5, 10)})

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.total_cycles == 24 * 60 + 1  # in-window rows only (excludes the pre-cutoff anchor)
    assert report.observed_span_hours == pytest.approx(24.0)
    assert report.exit_gate.span_hours_ok is True


@pytest.mark.asyncio
async def test_hours_24_window_fails_when_total_runtime_under_24h(tmp_path: Path) -> None:
    """23.5h continuous 60s cycles under --hours 24 must fail span_hours_ok."""
    t_start = datetime(2026, 11, 30, 1, 0, 0, tzinfo=timezone.utc)
    timestamps = [t_start + timedelta(minutes=i) for i in range(23 * 60 + 31)]  # 23.5h
    await _seed_fixed_step_telemetry(tmp_path, timestamps)
    _seed_venue_mapping(tmp_path, {"binance": (5, 10)})

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.observed_span_hours < 24.0
    assert report.exit_gate.span_hours_ok is False


@pytest.mark.asyncio
async def test_hours_24_window_does_not_bridge_large_pre_boundary_gap(tmp_path: Path) -> None:
    """A 600s (>300s) gap before the 24h cutoff with 23.9h in-window must NOT trigger anchor bridging."""
    t_end = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    cutoff = t_end - timedelta(hours=24)
    # In-window starts at cutoff + 6 minutes (23.9h span)
    in_window_start = cutoff + timedelta(minutes=6)
    in_window_ts = [
        in_window_start + timedelta(minutes=i)
        for i in range(23 * 60 + 55)  # up to t_end
    ]
    # Anchor is 600s before in_window_start (which is cutoff - 240s, inside 300s padding, but 600s gap to min_in_window)
    anchor_ts = in_window_start - timedelta(seconds=600)
    await _seed_fixed_step_telemetry(tmp_path, [anchor_ts, *in_window_ts])
    _seed_venue_mapping(tmp_path, {"binance": (5, 10)})

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.observed_span_hours < 24.0
    assert report.exit_gate.span_hours_ok is False


@pytest.mark.asyncio
async def test_m1_report_passes_exit_gate_when_p95_exceeded_in_advisory_mode(
    tmp_path: Path,
) -> None:
    """In default advisory mode, p95 > limit is recorded as an observability warning without failing exit_gate."""
    await _seed_telemetry_cycles(tmp_path, num_cycles=27, regular_duration_s=210.0)
    _seed_venue_mapping(tmp_path, {"binance": (10, 10)})

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.p95_advisory is True
    assert report.exit_gate.p95_advisory is True
    assert report.exit_gate.regular_cycle_p95_ok is False
    assert report.exit_gate.span_hours_ok is True
    assert report.exit_gate.wallet_coverage_ok is True
    assert report.exit_gate.zero_fatal_errors_ok is True
    assert report.exit_gate.passed is True
    assert any("p95" in w.lower() and "advisory" in w.lower() for w in report.observability_warnings)

    md = render_shadow_report_markdown(report)
    assert "advisory" in md.lower()
    assert "Observability Warnings" in md


@pytest.mark.asyncio
async def test_m1_report_fails_exit_gate_when_strict_p95_enabled(
    tmp_path: Path,
) -> None:
    """With p95_advisory=False (--strict-p95), p95 >= limit remains a blocking exit gate."""
    from arb_monitor.diagnostics.report import build_arg_parser

    await _seed_telemetry_cycles(tmp_path, num_cycles=27, regular_duration_s=210.0)
    _seed_venue_mapping(tmp_path, {"binance": (10, 10)})

    report = generate_shadow_run_report(tmp_path, hours=72.0, p95_advisory=False)
    assert report.p95_advisory is False
    assert report.exit_gate.p95_advisory is False
    assert report.exit_gate.regular_cycle_p95_ok is False
    assert report.exit_gate.passed is False
    assert any("p95" in r.lower() for r in report.exit_gate.reasons)
    assert report.observability_warnings == []

    parser = build_arg_parser()
    assert parser.parse_args([]).p95_advisory is True
    assert parser.parse_args(["--p95-advisory"]).p95_advisory is True
    assert parser.parse_args(["--strict-p95"]).p95_advisory is False
