"""M3 paper-execution drift report generator and M3 exit-gate evaluator."""

from __future__ import annotations

import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from arb_monitor.paper.storage import query_paper_decisions, query_paper_trades

MIN_M3_TRADES = 30


class M3ExitGateVerdict(BaseModel):
    """Mandatory Milestone 3 exit criteria evaluation."""

    min_trades_ok: bool
    positive_expectancy_ok: bool
    passed: bool


class PaperDriftReport(BaseModel):
    """Aggregated M3 empirical drift, win rate, and route-type attribution summary."""

    generated_at: datetime
    data_dir: str
    window_hours: float
    total_trades: int
    multihop_trades: int
    feasible_exits: int
    infeasible_exits: int = 0
    verified_wallet_trades: int = 0
    unverified_wallet_trades: int = 0
    win_count: int
    win_rate: float
    mean_predicted_profit_usd: float
    mean_realized_profit_usd: float
    cumulative_realized_profit_usd: float
    mean_drift_bps: float
    median_drift_bps: float
    p10_drift_bps: float
    p90_drift_bps: float = 0.0
    by_route_type: dict[str, dict[str, float | int]] = Field(default_factory=dict)
    by_ai_verdict: dict[str, dict[str, float | int]] = Field(default_factory=dict)
    downsized_trades: int = 0
    decision_funnel: dict[str, int] = Field(default_factory=dict)
    exit_failure_counts: dict[str, int] = Field(default_factory=dict)
    exit_gate: M3ExitGateVerdict


def _quantile(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return round(float(sorted_vals[0]), 4)
    pos = (len(sorted_vals) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return round(float(sorted_vals[lo]), 4)
    frac = pos - lo
    val = sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo])
    return round(float(val), 4)


def generate_paper_drift_report(
    data_dir: Path,
    *,
    hours: float = 168.0,
    min_trades: int = MIN_M3_TRADES,
) -> PaperDriftReport:
    """Read Hive-partitioned paper_trades via DuckDB and evaluate the M3 Exit Gate."""
    base_dir = Path(data_dir)
    df = query_paper_trades(base_dir, hours=hours)
    rows = df.to_dicts()
    decision_events = query_paper_decisions(base_dir, hours=hours)
    decision_funnel = dict(sorted(Counter(ev.outcome for ev in decision_events).items()))

    total_trades = len(rows)
    if total_trades == 0:
        return PaperDriftReport(
            generated_at=datetime.now(timezone.utc),
            data_dir=str(base_dir),
            window_hours=hours,
            total_trades=0,
            multihop_trades=0,
            feasible_exits=0,
            infeasible_exits=0,
            win_count=0,
            win_rate=0.0,
            mean_predicted_profit_usd=0.0,
            mean_realized_profit_usd=0.0,
            cumulative_realized_profit_usd=0.0,
            mean_drift_bps=0.0,
            median_drift_bps=0.0,
            p10_drift_bps=0.0,
            p90_drift_bps=0.0,
            by_route_type={},
            by_ai_verdict={},
            downsized_trades=0,
            decision_funnel=decision_funnel,
            exit_failure_counts={},
            exit_gate=M3ExitGateVerdict(
                min_trades_ok=False,
                positive_expectancy_ok=False,
                passed=False,
            ),
        )

    multihop_trades = sum(1 for r in rows if str(r.get("route_type")) == "MULTI_HOP")
    feasible_rows = [r for r in rows if bool(r.get("exit_feasible"))]
    feasible_exits = len(feasible_rows)
    infeasible_exits = total_trades - feasible_exits
    verified_wallet_trades = sum(1 for r in rows if r.get("wallet_status_verified") is True)
    unverified_wallet_trades = sum(1 for r in rows if r.get("wallet_status_verified") is False)
    win_count = sum(1 for r in feasible_rows if bool(r.get("win")))
    win_rate = round(win_count / feasible_exits, 4) if feasible_exits > 0 else 0.0

    pred_profits = [float(r.get("predicted_net_profit_usd") or 0.0) for r in feasible_rows]
    real_profits = [float(r.get("realized_net_profit_usd") or 0.0) for r in feasible_rows]
    drifts = sorted(float(r.get("drift_bps") or 0.0) for r in feasible_rows)

    mean_predicted_profit_usd = (
        round(sum(pred_profits) / feasible_exits, 4) if feasible_exits > 0 else 0.0
    )
    cumulative_realized_profit_usd = round(sum(real_profits), 4)
    mean_realized_profit_usd = (
        round(cumulative_realized_profit_usd / feasible_exits, 4) if feasible_exits > 0 else 0.0
    )
    mean_drift_bps = round(sum(drifts) / feasible_exits, 4) if feasible_exits > 0 else 0.0
    median_drift_bps = _quantile(drifts, 0.50)
    p10_drift_bps = _quantile(drifts, 0.10)
    p90_drift_bps = _quantile(drifts, 0.90)

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    failure_counter: Counter[str] = Counter()
    for r in rows:
        if bool(r.get("exit_feasible")):
            grouped[str(r.get("route_type") or "UNKNOWN")].append(r)
        else:
            reason = str(r.get("exit_infeasible_reason") or "unknown")
            failure_counter[reason] += 1

    by_route_type: dict[str, dict[str, float | int]] = {}
    for route_type, items in sorted(grouped.items()):
        cnt = len(items)
        wins = sum(1 for x in items if bool(x.get("win")))
        r_prof = sum(float(x.get("realized_net_profit_usd") or 0.0) for x in items)
        r_drift = sum(float(x.get("drift_bps") or 0.0) for x in items)
        by_route_type[route_type] = {
            "trades": cnt,
            "wins": wins,
            "win_rate": round(wins / cnt, 4),
            "mean_realized_profit_usd": round(r_prof / cnt, 4),
            "mean_drift_bps": round(r_drift / cnt, 4),
        }

    grouped_ai: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in feasible_rows:
        verdict = str(r.get("ai_verdict") or "UNKNOWN")
        grouped_ai[verdict].append(r)

    by_ai_verdict: dict[str, dict[str, float | int]] = {}
    for verdict, items in sorted(grouped_ai.items()):
        cnt = len(items)
        wins = sum(1 for x in items if bool(x.get("win")))
        r_prof = sum(float(x.get("realized_net_profit_usd") or 0.0) for x in items)
        r_drift = sum(float(x.get("drift_bps") or 0.0) for x in items)
        by_ai_verdict[verdict] = {
            "trades": cnt,
            "wins": wins,
            "win_rate": round(wins / cnt, 4),
            "cumulative_realized_profit_usd": round(r_prof, 4),
            "mean_realized_profit_usd": round(r_prof / cnt, 4),
            "mean_drift_bps": round(r_drift / cnt, 4),
        }

    downsized_trades = sum(1 for r in feasible_rows if r.get("downsized_from_usd") is not None)
    min_trades_ok = feasible_exits >= max(1, int(min_trades))
    positive_expectancy_ok = feasible_exits > 0 and mean_realized_profit_usd > 0.0
    passed = min_trades_ok and positive_expectancy_ok

    return PaperDriftReport(
        generated_at=datetime.now(timezone.utc),
        data_dir=str(base_dir),
        window_hours=hours,
        total_trades=total_trades,
        multihop_trades=multihop_trades,
        feasible_exits=feasible_exits,
        infeasible_exits=infeasible_exits,
        verified_wallet_trades=verified_wallet_trades,
        unverified_wallet_trades=unverified_wallet_trades,
        win_count=win_count,
        win_rate=win_rate,
        mean_predicted_profit_usd=mean_predicted_profit_usd,
        mean_realized_profit_usd=mean_realized_profit_usd,
        cumulative_realized_profit_usd=cumulative_realized_profit_usd,
        mean_drift_bps=mean_drift_bps,
        median_drift_bps=median_drift_bps,
        p10_drift_bps=p10_drift_bps,
        p90_drift_bps=p90_drift_bps,
        by_route_type=by_route_type,
        by_ai_verdict=by_ai_verdict,
        downsized_trades=downsized_trades,
        decision_funnel=decision_funnel,
        exit_failure_counts=dict(failure_counter),
        exit_gate=M3ExitGateVerdict(
            min_trades_ok=min_trades_ok,
            positive_expectancy_ok=positive_expectancy_ok,
            passed=passed,
        ),
    )


def render_paper_report_markdown(report: PaperDriftReport) -> str:
    """Render a PaperDriftReport into a GFM Markdown summary."""
    lines: list[str] = [
        "# M3 Paper-Execution Drift Report",
        "",
        f"- **Generated At (UTC)**: `{report.generated_at.isoformat()}`",
        f"- **Data Directory**: `{report.data_dir}`",
        f"- **Window**: `{report.window_hours:.1f}h`",
        "",
        "## 1. Execution Drift & Win-Rate Summary",
        "",
        "| Metric | Value |",
        "| :--- | ---: |",
        f"| Total Paper Trades | {report.total_trades} |",
        f"| Multi-Hop Trades | {report.multihop_trades} |",
        f"| Feasible Exits | {report.feasible_exits} |",
        f"| Infeasible Exits (Excluded from PnL/Drift) | {report.infeasible_exits} |",
        f"| Downsized Optimal Trades | {report.downsized_trades} |",
        f"| Verified Wallet Trades | {report.verified_wallet_trades} |",
        f"| Unverified Wallet Trades | {report.unverified_wallet_trades} |",
        f"| Win Count / Rate | {report.win_count} ({report.win_rate * 100:.2f}%) |",
        f"| Mean Predicted Profit (USD) | ${report.mean_predicted_profit_usd:.4f} |",
        f"| Mean Realized Profit (USD) | ${report.mean_realized_profit_usd:.4f} |",
        f"| Cumulative Realized Profit (USD) | ${report.cumulative_realized_profit_usd:.4f} |",
        f"| Mean Drift (bps) | {report.mean_drift_bps:.2f} |",
        f"| Median Drift (bps) | {report.median_drift_bps:.2f} |",
        f"| p10 Drift (bps) | {report.p10_drift_bps:.2f} |",
        f"| p90 Drift (bps) | {report.p90_drift_bps:.2f} |",
        "",
        "## 2. Breakdown by Route Type",
        "",
    ]
    if report.by_route_type:
        lines.extend(
            [
                "| Route Type | Trades | Wins | Win Rate | Mean Realized Profit (USD) | Mean Drift (bps) |",
                "| :--- | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for route_type, stats in sorted(report.by_route_type.items()):
            lines.append(
                f"| {route_type} | {int(stats['trades'])} | {int(stats['wins'])} | "
                f"{float(stats['win_rate']) * 100:.2f}% | "
                f"${float(stats['mean_realized_profit_usd']):.4f} | "
                f"{float(stats['mean_drift_bps']):.2f} |"
            )
    else:
        lines.append("_No paper trades recorded yet._")

    if report.by_ai_verdict:
        lines.extend(
            [
                "",
                "## 2b. Breakdown by AI Verdict",
                "",
                "| AI Verdict | Trades | Wins | Win Rate | Cumulative Profit (USD) | Mean Drift (bps) |",
                "| :--- | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for verdict, stats in sorted(report.by_ai_verdict.items()):
            lines.append(
                f"| {verdict} | {int(stats['trades'])} | {int(stats['wins'])} | "
                f"{float(stats['win_rate']) * 100:.2f}% | "
                f"${float(stats['cumulative_realized_profit_usd']):.4f} | "
                f"{float(stats['mean_drift_bps']):.2f} |"
            )

    lines.extend(["", "## 3. Exit Failure Attribution & M3 Exit Gate", ""])
    lines.append(
        f"- **Exit Failure Counts**: `{json.dumps(report.exit_failure_counts, sort_keys=True)}`"
    )
    lines.append(f"- **Min Trades OK**: `{report.exit_gate.min_trades_ok}`")
    lines.append(f"- **Positive Expectancy OK**: `{report.exit_gate.positive_expectancy_ok}`")
    lines.append(f"- **Exit Gate Passed**: `{report.exit_gate.passed}`")
    if report.decision_funnel:
        lines.extend(
            [
                "",
                "## 4. Entry Decision Funnel",
                "",
                "| Decision Outcome | Count |",
                "| :--- | ---: |",
            ]
        )
        for outcome, cnt in sorted(report.decision_funnel.items()):
            lines.append(f"| {outcome} | {int(cnt)} |")
    lines.append("")
    return "\n".join(lines)
