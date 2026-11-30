from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from arb_monitor.paper.cli import main as paper_cli_main
from arb_monitor.paper.models import PaperTradeRecord
from arb_monitor.paper.report import (
    PaperDriftReport,
    generate_paper_drift_report,
    render_paper_report_markdown,
)
from arb_monitor.paper.storage import PaperTradeSink


def _seed_paper_trades(
    base_dir: Path,
    *,
    wins: int,
    losses: int,
    win_profit: float = 10.0,
    loss_profit: float = -8.0,
) -> list[PaperTradeRecord]:
    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    records: list[PaperTradeRecord] = []
    total = wins + losses
    for idx in range(total):
        is_win = idx < wins
        profit = win_profit if is_win else loss_profit
        pred_profit = 12.0
        capital = 100.0
        pred_spread = pred_profit / capital
        realized_spread = profit / capital
        drift_bps = (realized_spread - pred_spread) * 10_000.0
        route_type = "MULTI_HOP" if idx % 2 == 0 else "CEX_DEX"
        records.append(
            PaperTradeRecord(
                trade_id=f"paper-{idx}",
                candidate_id=f"cand-{idx}",
                path_signature=f"sig-{idx % 5}",
                route_type=route_type,  # type: ignore[arg-type]
                target_canonical_id=f"tok-{idx % 4}",
                target_symbol=f"TOK{idx % 4}",
                handoff_tier="TIER_A_TRIAL_EXEC",
                capital_mode="trial",
                t0_ts=t0 + timedelta(minutes=idx * 5),
                t_exit_ts=t0 + timedelta(minutes=idx * 5, seconds=60),
                simulated_transit_s=60.0,
                capital_usd=capital,
                predicted_net_spread_pct=pred_spread,
                predicted_net_profit_usd=pred_profit,
                realized_v_out_usd=capital + profit,
                realized_net_spread_pct=realized_spread,
                realized_net_profit_usd=profit,
                drift_usd=profit - pred_profit,
                drift_bps=drift_bps,
                exit_feasible=True if is_win or idx % 3 != 0 else False,
                exit_infeasible_reason=None if is_win or idx % 3 != 0 else "quote_rate_limited",
                win=is_win,
                legs_json="[]",
            )
        )
    PaperTradeSink(base_dir).write_records(records)
    return records


def test_paper_drift_report_passing_m3_exit_gate(tmp_path: Path) -> None:
    records = _seed_paper_trades(tmp_path, wins=24, losses=6, win_profit=10.0, loss_profit=-8.0)
    report = generate_paper_drift_report(tmp_path, hours=168.0, min_trades=30)

    assert isinstance(report, PaperDriftReport)
    assert report.total_trades == 30
    assert report.multihop_trades == 15
    assert report.win_count == 24
    assert report.win_rate == pytest.approx(0.8)
    assert report.mean_realized_profit_usd == pytest.approx((24 * 10.0 + 6 * -8.0) / 30.0)
    assert report.exit_gate.min_trades_ok is True
    assert report.exit_gate.positive_expectancy_ok is True
    assert report.exit_gate.passed is True

    expected_drifts = sorted(r.drift_bps for r in records)
    expected_mean_drift = sum(expected_drifts) / len(expected_drifts)
    pos = (len(expected_drifts) - 1) * 0.10
    lo, hi = int(pos), min(len(expected_drifts) - 1, int(pos) + 1)
    frac = pos - lo
    expected_p10 = expected_drifts[lo] + frac * (expected_drifts[hi] - expected_drifts[lo])
    pos90 = (len(expected_drifts) - 1) * 0.90
    lo90, hi90 = int(pos90), min(len(expected_drifts) - 1, int(pos90) + 1)
    frac90 = pos90 - lo90
    expected_p90 = expected_drifts[lo90] + frac90 * (expected_drifts[hi90] - expected_drifts[lo90])

    assert report.mean_drift_bps == pytest.approx(expected_mean_drift, abs=1e-3)
    assert report.p10_drift_bps == pytest.approx(expected_p10, abs=1e-3)
    assert report.p90_drift_bps == pytest.approx(expected_p90, abs=1e-3)
    assert "MULTI_HOP" in report.by_route_type
    assert "CEX_DEX" in report.by_route_type

    md = render_paper_report_markdown(report)
    assert "M3 Paper-Execution Drift Report" in md
    assert "p90 Drift (bps)" in md
    assert "MULTI_HOP" in md
    assert "Exit Gate Passed" in md


def test_paper_cli_run_defaults_min_repeat_interval_s_to_90() -> None:
    from arb_monitor.paper.cli import build_arg_parser

    args = build_arg_parser().parse_args(["run"])
    assert args.min_repeat_interval_s == pytest.approx(90.0)
    assert args.capital_mode == "trial"
    assert args.tiers == "TIER_A_TRIAL_EXEC"


def test_paper_collectors_use_resolved_route_map_proxy() -> None:
    """Regression: the resolver returns a plan object; site proxies must come from ``plan.routes``."""
    from arb_monitor.config import AppSettings, CEXVenueConfig
    from arb_monitor.paper.cli import _build_cex_collectors

    settings = AppSettings(
        cexs=[
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, requires_auth=True),
            CEXVenueConfig(id="okx", ccxt_id="okx", enabled=False),
        ]
    )
    collectors = _build_cex_collectors(
        settings,
        resolved_proxies={"binance": "http://127.0.0.1:7897", "okx": None},
    )

    assert set(collectors) == {"binance"}
    assert collectors["binance"].cfg.proxy == "http://127.0.0.1:7897"


def test_paper_drift_report_fails_negative_expectancy(tmp_path: Path) -> None:
    _seed_paper_trades(tmp_path, wins=6, losses=24, win_profit=5.0, loss_profit=-12.0)
    report = generate_paper_drift_report(tmp_path, hours=168.0, min_trades=30)

    assert report.total_trades == 30
    assert report.exit_gate.min_trades_ok is True
    assert report.exit_gate.positive_expectancy_ok is False
    assert report.exit_gate.passed is False


def test_paper_cli_report_json_emits_valid_json(tmp_path: Path, capsys) -> None:
    _seed_paper_trades(tmp_path, wins=24, losses=6)
    rc = paper_cli_main(["report", "--data-dir", str(tmp_path), "--json"])
    assert rc == 0
    captured = capsys.readouterr()
    parsed = json.loads(captured.out)
    assert parsed["total_trades"] == 30
    assert parsed["exit_gate"]["passed"] is True
