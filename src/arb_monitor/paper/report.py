"""M3 paper-execution drift report generator and M3 exit-gate evaluator."""

from __future__ import annotations

import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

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
    anchor_mode: Literal["now", "latest_trade"] = "now"
    window_start_ts: datetime | None = None
    window_end_ts: datetime | None = None
    last_trade_ts: datetime | None = None
    idle_since_last_trade_hours: float | None = None
    active_supply_hours: int = 0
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
    total_trading_fee_usd: float = 0.0
    total_gas_fee_usd: float = 0.0
    total_slippage_usd: float = 0.0
    mean_total_cost_usd: float = 0.0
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


def _ensure_utc_dt(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def generate_paper_drift_report(
    data_dir: Path,
    *,
    hours: float = 168.0,
    min_trades: int = MIN_M3_TRADES,
    now_ts: datetime | None = None,
    since_ts: datetime | None = None,
    anchor_mode: Literal["now", "latest_trade"] = "now",
) -> PaperDriftReport:
    """Read Hive-partitioned paper_trades via DuckDB and evaluate the M3 Exit Gate."""
    base_dir = Path(data_dir)
    anchor_now = _ensure_utc_dt(now_ts) if now_ts is not None else datetime.now(timezone.utc)
    norm_since = _ensure_utc_dt(since_ts) if since_ts is not None else None

    df = query_paper_trades(
        base_dir,
        hours=None if norm_since is not None else hours,
        now_ts=anchor_now,
        since_ts=norm_since,
        anchor_mode=anchor_mode,
    )
    rows = df.to_dicts()
    decision_events = query_paper_decisions(
        base_dir,
        hours=hours,
        now_ts=anchor_now,
        since_ts=norm_since,
    )
    decision_funnel = dict(sorted(Counter(ev.outcome for ev in decision_events).items()))

    window_end_ts = anchor_now
    window_start_ts = (
        norm_since
        if norm_since is not None
        else (anchor_now - timedelta(hours=hours) if hours > 0.0 else None)
    )
    effective_window_hours = (
        round((window_end_ts - window_start_ts).total_seconds() / 3600.0, 2)
        if window_start_ts is not None
        else hours
    )

    active_hour_buckets: set[str] = set()
    trade_timestamps: list[datetime] = []
    for r in rows:
        t0_val = r.get("t0_ts")
        if isinstance(t0_val, datetime):
            dt_utc = _ensure_utc_dt(t0_val)
            trade_timestamps.append(dt_utc)
            active_hour_buckets.add(dt_utc.strftime("%Y-%m-%dT%H"))
    for ev in decision_events:
        active_hour_buckets.add(_ensure_utc_dt(ev.ts).strftime("%Y-%m-%dT%H"))

    last_trade_ts = max(trade_timestamps) if trade_timestamps else None
    idle_since_last_trade_hours = (
        round(max(0.0, (anchor_now - last_trade_ts).total_seconds() / 3600.0), 2)
        if last_trade_ts is not None
        else None
    )
    active_supply_hours = len(active_hour_buckets)

    total_trades = len(rows)
    if total_trades == 0:
        return PaperDriftReport(
            generated_at=anchor_now,
            data_dir=str(base_dir),
            window_hours=effective_window_hours,
            anchor_mode=anchor_mode,
            window_start_ts=window_start_ts,
            window_end_ts=window_end_ts,
            last_trade_ts=None,
            idle_since_last_trade_hours=None,
            active_supply_hours=active_supply_hours,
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

    total_trading_fee_usd = round(
        sum(float(r.get("total_trading_fee_usd") or 0.0) for r in feasible_rows), 4
    )
    total_gas_fee_usd = round(
        sum(float(r.get("total_gas_fee_usd") or 0.0) for r in feasible_rows), 4
    )
    total_slippage_usd = round(
        sum(float(r.get("total_slippage_usd") or 0.0) for r in feasible_rows), 4
    )
    mean_total_cost_usd = (
        round((total_trading_fee_usd + total_gas_fee_usd + total_slippage_usd) / feasible_exits, 4)
        if feasible_exits > 0
        else 0.0
    )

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
        generated_at=anchor_now,
        data_dir=str(base_dir),
        window_hours=effective_window_hours,
        anchor_mode=anchor_mode,
        window_start_ts=window_start_ts,
        window_end_ts=window_end_ts,
        last_trade_ts=last_trade_ts,
        idle_since_last_trade_hours=idle_since_last_trade_hours,
        active_supply_hours=active_supply_hours,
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
        total_trading_fee_usd=total_trading_fee_usd,
        total_gas_fee_usd=total_gas_fee_usd,
        total_slippage_usd=total_slippage_usd,
        mean_total_cost_usd=mean_total_cost_usd,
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
        f"- **Window**: `{report.window_hours:.1f}h` (anchor=`{report.anchor_mode}`)",
        f"- **Window Bounds (UTC)**: `{report.window_start_ts.isoformat() if report.window_start_ts else 'N/A'}` -> `{report.window_end_ts.isoformat() if report.window_end_ts else 'N/A'}`",
        f"- **Idle Since Last Trade**: `{f'{report.idle_since_last_trade_hours:.2f}h' if report.idle_since_last_trade_hours is not None else 'N/A'}` | **Active Supply Hours**: `{report.active_supply_hours}`",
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
        f"| Total Trading Fees (USD) | ${report.total_trading_fee_usd:.4f} |",
        f"| Total Gas & Withdraw Fees (USD) | ${report.total_gas_fee_usd:.4f} |",
        f"| Total Slippage Cost (USD) | ${report.total_slippage_usd:.4f} |",
        f"| Mean Total Execution Cost (USD) | ${report.mean_total_cost_usd:.4f} |",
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
