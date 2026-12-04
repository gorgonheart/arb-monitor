"""Automated 24-72h DuckDB + Polars shadow-run calibration report and M1 exit gate."""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import structlog
from pydantic import BaseModel, Field

from arb_monitor.mapping.builder import load_mapping_parquet
from arb_monitor.models.handoff import ExecutionCandidatePacket
from arb_monitor.storage.repository import DuckDBRepository

MIN_SHADOW_HOURS = 24.0
MAX_REGULAR_CYCLE_P95_S = 120.0
DEFAULT_REQUIRED_CEX_VENUES: tuple[str, ...] = ("binance",)
MIN_CEX_VERIFIED_RATIO = 0.0
MIN_VERIFIED_CEXS = 1
MAX_ERROR_CYCLE_RATIO = 0.02
# Calibration basis: only tiers that could ever be handed off are eligible to steer
# tier_a_min_score / tier_a_min_profit_usd. QUARANTINED packets are trap evidence
# (unit-mismatch / split-suspect pairs quoting absurd spreads) and REJECTED packets are
# already filtered; letting either into the quantiles silently inflates the "expected"
# profit and produces a recommendation to loosen the very gates that quarantined them.
ACTIONABLE_HANDOFF_TIERS: frozenset[str] = frozenset(
    {"TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST", "WATCHLIST"}
)


class M1ExitGateStatus(BaseModel):
    """Mandatory Milestone 1 exit criteria evaluation."""

    passed: bool
    span_hours_ok: bool
    regular_cycle_p95_ok: bool
    p95_advisory: bool = True
    wallet_coverage_ok: bool
    zero_fatal_errors_ok: bool
    reasons: list[str] = Field(default_factory=list)


class ShadowRunReport(BaseModel):
    """Structured 24-72h shadow-run telemetry, funnel, and calibration summary."""

    generated_at: datetime
    data_dir: str
    window_hours: float
    total_cycles: int
    observed_span_hours: float
    regular_cycle_p50_s: float
    regular_cycle_p95_s: float
    regular_p95_limit_s: float = MAX_REGULAR_CYCLE_P95_S
    p95_advisory: bool = True
    observability_warnings: list[str] = Field(default_factory=list)
    required_cex_venues: list[str] = Field(
        default_factory=lambda: list(DEFAULT_REQUIRED_CEX_VENUES)
    )
    min_cex_verified_ratio: float = MIN_CEX_VERIFIED_RATIO
    max_error_cycle_ratio: float = MAX_ERROR_CYCLE_RATIO
    error_cycle_ratio: float = 0.0
    error_cycles: int = 0
    total_collector_429_count: int = 0
    total_collector_cooldown_count: int = 0
    total_collector_call_failed_count: int = 0
    call_failed_cycles: int = 0
    rate_limited_cycles: int = 0
    rate_limited_cycle_ratio: float = 0.0
    stale_required_venues: list[str] = Field(default_factory=list)
    discovery_cycle_max_s: float
    avg_edge_cache_hit_rate: float
    total_noise_pools_filtered: int
    total_collector_errors: int
    wallet_verified_by_venue: dict[str, dict[str, float | int | str]] = Field(default_factory=dict)
    tier_counts: dict[str, int] = Field(default_factory=dict)
    top_hard_reject_reasons: dict[str, int] = Field(default_factory=dict)
    top_dislocation_flags: dict[str, int] = Field(default_factory=dict)
    ai_verdict_counts: dict[str, int] = Field(default_factory=dict)
    score_quantiles: dict[str, float] = Field(default_factory=dict)
    profit_quantiles_usd: dict[str, float] = Field(default_factory=dict)
    actionable_packet_count: int = 0
    quarantined_packet_count: int = 0
    top_candidates: list[dict[str, Any]] = Field(default_factory=list)
    calibration_recommendations: list[str] = Field(default_factory=list)
    exit_gate: M1ExitGateStatus


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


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


def _compute_quantiles(values: list[float]) -> dict[str, float]:
    if not values:
        return {}
    s = sorted(values)
    return {
        "p25": _quantile(s, 0.25),
        "p50": _quantile(s, 0.50),
        "p75": _quantile(s, 0.75),
        "p90": _quantile(s, 0.90),
    }


def _compute_wallet_coverage(
    base_dir: Path,
    telemetry_rows: list[dict[str, Any]],
    *,
    hours: float = 72.0,
    repo: DuckDBRepository | None = None,
) -> dict[str, dict[str, float | int | str]]:
    """Per-venue wallet coverage.

    ``ratio`` grades *executability*: of the assets the venue actually quoted in the window,
    how many have a CEX mapping with a verified deposit/withdraw route. ``legacy_ratio`` keeps
    the old verified/all-mapping-rows number, which is dominated by CoinGecko fallback rows for
    assets that never enter a candidate path (binance 479/797 = 60% vs 100% of quoted assets).
    """
    telemetry_stats: dict[str, dict[str, float | int | str]] = {}
    telemetry_classes: dict[str, str] = {}
    if telemetry_rows:
        latest = max(telemetry_rows, key=lambda r: _ensure_utc(r["ts"]))
        raw_json = latest.get("wallet_verified_json") or "{}"
        try:
            parsed = json.loads(raw_json)
            if isinstance(parsed, dict):
                for k, v in parsed.items():
                    if not isinstance(v, dict):
                        continue
                    venue_class = str(v.get("venue_class") or "CEX")
                    telemetry_classes[str(k)] = venue_class
                    telemetry_stats[str(k)] = {
                        "verified": int(v.get("verified", 0)),
                        "total": int(v.get("total", 0)),
                        "ratio": round(float(v.get("ratio", 0.0)), 4),
                        "venue_class": venue_class,
                    }
        except Exception:
            pass

    mapping_path = base_dir / "mapping" / "asset_mapping.parquet"
    if mapping_path.exists():
        mappings = load_mapping_parquet(mapping_path)
        stats: dict[str, dict[str, float | int | str]] = {}
        verified_keys: set[tuple[str, str]] = set()
        for m in mappings:
            if m.venue_type != "CEX":
                continue
            entry = stats.setdefault(
                m.venue_name,
                {
                    "verified": 0,
                    "total": 0,
                    "ratio": 0.0,
                    "venue_class": telemetry_classes.get(m.venue_name, "CEX"),
                },
            )
            entry["total"] = int(entry["total"]) + 1
            if m.wallet_status_verified:
                entry["verified"] = int(entry["verified"]) + 1
                verified_keys.add((m.venue_name, m.canonical_id))

        quoted: dict[str, dict[str, int]] = {}
        try:
            quote_repo = repo if repo is not None else DuckDBRepository(base_dir=base_dir)
            quoted_df = quote_repo.query_cex_quoted_assets(hours=hours)
            for row in quoted_df.iter_rows(named=True):
                venue = str(row["venue_name"])
                canonical_id = str(row["canonical_id"])
                bucket = quoted.setdefault(venue, {"total": 0, "verified": 0})
                bucket["total"] += 1
                if (venue, canonical_id) in verified_keys:
                    bucket["verified"] += 1
        except Exception:
            quoted = {}

        for venue, entry in stats.items():
            total = int(entry["total"])
            legacy_ratio = round(int(entry["verified"]) / total, 4) if total > 0 else 0.0
            entry["legacy_ratio"] = legacy_ratio
            bucket = quoted.get(venue)
            quoted_total = int(bucket["total"]) if bucket else 0
            if quoted_total > 0:
                quoted_verified = int(bucket["verified"])
                entry["quoted_total"] = quoted_total
                entry["quoted_verified"] = quoted_verified
                entry["ratio"] = round(quoted_verified / quoted_total, 4)
            else:
                entry["quoted_total"] = 0
                entry["quoted_verified"] = 0
                entry["ratio"] = legacy_ratio
        if stats:
            return stats

    return telemetry_stats


def _load_stale_venues(base_dir: Path) -> set[str]:
    """Read preserved-stale venue names from mapping_freshness.json without raising."""
    freshness_path = Path(base_dir) / "mapping" / "mapping_freshness.json"
    if not freshness_path.exists():
        return set()
    try:
        payload = json.loads(freshness_path.read_text(encoding="utf-8"))
    except Exception as exc:
        structlog.get_logger().warning(
            "mapping_freshness_read_failed", path=str(freshness_path), error=str(exc)
        )
        return set()
    if not isinstance(payload, dict):
        return set()
    raw_venues = payload.get("stale_venues", [])
    if not isinstance(raw_venues, list):
        return set()
    return {str(v).strip().lower() for v in raw_venues if v and str(v).strip()}


def generate_shadow_run_report(
    data_dir: Path,
    *,
    hours: float = 72.0,
    max_regular_p95_s: float = MAX_REGULAR_CYCLE_P95_S,
    p95_advisory: bool = True,
    required_cex_venues: Sequence[str] = DEFAULT_REQUIRED_CEX_VENUES,
    min_cex_verified_ratio: float = MIN_CEX_VERIFIED_RATIO,
    max_error_cycle_ratio: float = MAX_ERROR_CYCLE_RATIO,
) -> ShadowRunReport:
    """Analyze cycle_telemetry, candidate_packets, anomalies, and mappings via DuckDB."""
    base_dir = Path(data_dir)
    repo = DuckDBRepository(base_dir=base_dir)

    telemetry_df = repo.query_cycle_telemetry(
        hours=hours, limit=100000, boundary_padding_s=300.0
    )
    telemetry_rows = telemetry_df.to_dicts()
    telemetry_rows.sort(
        key=lambda r: (
            _ensure_utc(r["ts"])
            if r.get("ts") is not None
            else datetime.min.replace(tzinfo=timezone.utc)
        )
    )

    window_cutoff: datetime | None = None
    all_ts = [_ensure_utc(r["ts"]) for r in telemetry_rows if r.get("ts") is not None]
    if all_ts and hours > 0.0:
        window_cutoff = max(all_ts) - timedelta(hours=hours)
        in_window_rows = [
            r
            for r in telemetry_rows
            if r.get("ts") is None or _ensure_utc(r["ts"]) >= window_cutoff
        ]
        anchor_rows = [
            r
            for r in telemetry_rows
            if r.get("ts") is not None and _ensure_utc(r["ts"]) < window_cutoff
        ]
    else:
        in_window_rows = telemetry_rows
        anchor_rows = []

    total_cycles = len(in_window_rows)
    if in_window_rows:
        ts_list = [_ensure_utc(r["ts"]) for r in in_window_rows if r.get("ts") is not None]
        if len(ts_list) >= 2:
            max_ts = max(ts_list)
            min_in_window_ts = min(ts_list)
            raw_span_hours = (max_ts - min_in_window_ts).total_seconds() / 3600.0
            if hours > 0.0 and raw_span_hours < hours and anchor_rows:
                prev_ts = max(_ensure_utc(r["ts"]) for r in anchor_rows)
                if (min_in_window_ts - prev_ts).total_seconds() <= 300.0:
                    observed_span_hours = round(
                        min(hours, (max_ts - prev_ts).total_seconds() / 3600.0), 4
                    )
                else:
                    observed_span_hours = round(raw_span_hours, 4)
            else:
                observed_span_hours = round(raw_span_hours, 4)
        else:
            observed_span_hours = 0.0

        regular_durations = sorted(
            float(r["cycle_duration_s"])
            for r in in_window_rows
            if not bool(r.get("is_discovery_cycle"))
        )
        discovery_durations = [
            float(r["cycle_duration_s"])
            for r in in_window_rows
            if bool(r.get("is_discovery_cycle"))
        ]
        regular_cycle_p50_s = _quantile(regular_durations, 0.50)
        regular_cycle_p95_s = _quantile(regular_durations, 0.95)
        discovery_cycle_max_s = round(max(discovery_durations), 4) if discovery_durations else 0.0
        avg_edge_cache_hit_rate = round(
            sum(float(r.get("edge_cache_hit_rate", 0.0)) for r in in_window_rows) / total_cycles,
            4,
        )
        total_noise_pools_filtered = sum(
            int(r.get("stage1_noise_pools_filtered", 0)) for r in in_window_rows
        )
        total_collector_errors = sum(
            int(r.get("collector_error_count", 0)) for r in in_window_rows
        )
        error_cycles = sum(
            1 for r in in_window_rows if int(r.get("collector_error_count", 0)) > 0
        )
        error_cycle_ratio = round(error_cycles / total_cycles, 4) if total_cycles > 0 else 0.0
        total_collector_429_count = sum(
            int(r.get("collector_429_count") or 0) for r in in_window_rows
        )
        total_collector_cooldown_count = sum(
            int(r.get("collector_cooldown_count") or 0) for r in in_window_rows
        )
        total_collector_call_failed_count = sum(
            int(r.get("collector_call_failed_count") or 0) for r in in_window_rows
        )
        call_failed_cycles = sum(
            1 for r in in_window_rows if int(r.get("collector_call_failed_count") or 0) > 0
        )
        rate_limited_cycles = sum(
            1
            for r in in_window_rows
            if int(r.get("collector_429_count") or 0) > 0
            or int(r.get("collector_cooldown_count") or 0) > 0
            or int(r.get("rate_limited_edge_count") or 0) > 0
        )
        rate_limited_cycle_ratio = (
            round(rate_limited_cycles / total_cycles, 4) if total_cycles > 0 else 0.0
        )
    else:
        observed_span_hours = 0.0
        regular_cycle_p50_s = 0.0
        regular_cycle_p95_s = 0.0
        discovery_cycle_max_s = 0.0
        avg_edge_cache_hit_rate = 0.0
        total_noise_pools_filtered = 0
        total_collector_errors = 0
        error_cycles = 0
        error_cycle_ratio = 0.0
        total_collector_429_count = 0
        total_collector_cooldown_count = 0
        total_collector_call_failed_count = 0
        call_failed_cycles = 0
        rate_limited_cycles = 0
        rate_limited_cycle_ratio = 0.0

    wallet_verified_by_venue = _compute_wallet_coverage(
        base_dir, in_window_rows, hours=hours, repo=repo
    )

    packets_df = repo.query_candidate_packets(limit=100000)
    packet_rows = packets_df.to_dicts()
    if window_cutoff is not None:
        packet_rows = [
            r for r in packet_rows if r.get("ts") is not None and _ensure_utc(r["ts"]) >= window_cutoff
        ]
    elif hours > 0.0 and packet_rows:
        pkt_ts = [_ensure_utc(r["ts"]) for r in packet_rows if r.get("ts") is not None]
        if pkt_ts:
            pkt_cutoff = max(pkt_ts) - timedelta(hours=hours)
            packet_rows = [
                r for r in packet_rows if r.get("ts") is not None and _ensure_utc(r["ts"]) >= pkt_cutoff
            ]

    tier_counter: Counter[str] = Counter()
    hard_reject_counter: Counter[str] = Counter()
    dislocation_counter: Counter[str] = Counter()
    ai_verdict_counter: Counter[str] = Counter()
    actionable_scores: list[float] = []
    actionable_profits: list[float] = []
    parsed_packets: list[ExecutionCandidatePacket] = []

    for row in packet_rows:
        raw_pkt = row.get("packet_json")
        if not raw_pkt:
            continue
        try:
            pkt = ExecutionCandidatePacket.model_validate_json(raw_pkt)
        except Exception:
            continue
        parsed_packets.append(pkt)
        tier_counter[pkt.handoff_tier] += 1
        ai_verdict_counter[pkt.ai_verdict] += 1
        for reason in pkt.risk_profile.hard_reject_reasons:
            hard_reject_counter[reason] += 1
        for flag in pkt.risk_profile.dislocation_flags:
            dislocation_counter[flag] += 1
        if pkt.handoff_tier in ACTIONABLE_HANDOFF_TIERS:
            actionable_scores.append(float(pkt.actionability_score))
            actionable_profits.append(float(pkt.expected_net_profit_usd))

    if not parsed_packets:
        anom_df = repo.query_verified_anomalies(limit=100000)
        for row in anom_df.to_dicts():
            verdict = str(row.get("ai_verdict") or "SKIPPED")
            ai_verdict_counter[verdict] += 1

    actionable_packet_count = len(actionable_scores)
    quarantined_packet_count = int(tier_counter.get("QUARANTINED", 0))
    ranked_candidates = sorted(
        (p for p in parsed_packets if p.handoff_tier != "REJECTED"),
        # Actionable tiers rank first so a quarantined trap can never crowd the table
        # that reviewers read as "the candidates this run actually produced".
        key=lambda p: (
            0 if p.handoff_tier in ACTIONABLE_HANDOFF_TIERS else 1,
            -p.actionability_score,
            -p.expected_net_profit_usd,
        ),
    )[:10]
    top_candidates = [
        {
            "candidate_id": p.candidate_id,
            "target_symbol": p.target_symbol,
            "handoff_tier": p.handoff_tier,
            "route_type": p.route_type,
            "actionability_score": round(p.actionability_score, 2),
            "expected_net_spread_pct": round(p.expected_net_spread_pct, 4),
            "expected_net_profit_usd": round(p.expected_net_profit_usd, 2),
            "hop_count": p.hop_count,
            "leg_count": p.leg_count,
            "estimated_total_duration_s": p.estimated_total_duration_s,
            "ai_verdict": p.ai_verdict,
            "path_summary": p.path_summary,
        }
        for p in ranked_candidates
    ]

    score_quantiles = _compute_quantiles(actionable_scores)
    profit_quantiles_usd = _compute_quantiles(actionable_profits)

    span_hours_ok = total_cycles > 0 and observed_span_hours >= MIN_SHADOW_HOURS
    regular_cycle_p95_ok = total_cycles > 0 and regular_cycle_p95_s < max_regular_p95_s
    req_venues = [v.strip().lower() for v in required_cex_venues if v and v.strip()]
    coverage_by_venue = {k.lower(): v for k, v in wallet_verified_by_venue.items()}
    stale_set = _load_stale_venues(base_dir)
    stale_required_venues: list[str] = []
    missing_or_unverified_required: list[str] = []
    stale_reasons: list[str] = []

    for venue in req_venues:
        if venue in stale_set:
            stale_required_venues.append(venue)
            missing_or_unverified_required.append(venue)
            stale_reasons.append(
                f"{venue} mapping is stale (preserved from previous rebuild); rerun Stage 0 before grading"
            )
            continue
        stats = coverage_by_venue.get(venue)
        if stats is None or str(stats.get("venue_class", "CEX")) != "CEX":
            missing_or_unverified_required.append(venue)
            continue
        quoted_total = int(stats.get("quoted_total", 0))
        eff_verified = (
            int(stats.get("quoted_verified", 0))
            if quoted_total > 0
            else int(stats.get("verified", 0))
        )
        if eff_verified <= 0 or float(stats.get("ratio", 0.0)) < min_cex_verified_ratio:
            missing_or_unverified_required.append(venue)

    wallet_coverage_ok = bool(req_venues) and len(missing_or_unverified_required) == 0
    zero_fatal_errors_ok = total_cycles > 0 and error_cycle_ratio <= max_error_cycle_ratio
    p95_gate_ok = True if p95_advisory else regular_cycle_p95_ok
    exit_passed = (
        span_hours_ok
        and p95_gate_ok
        and wallet_coverage_ok
        and zero_fatal_errors_ok
    )

    reasons: list[str] = []
    observability_warnings: list[str] = []
    if not span_hours_ok:
        reasons.append(
            f"Observed span {observed_span_hours:.2f}h < required {MIN_SHADOW_HOURS:.1f}h."
        )
    if not regular_cycle_p95_ok:
        if p95_advisory:
            observability_warnings.append(
                f"Advisory (non-blocking): Regular cycle p95 {regular_cycle_p95_s:.2f}s >= limit "
                f"{max_regular_p95_s:.1f}s (downgraded to observability metric)."
            )
        else:
            reasons.append(
                f"Regular cycle p95 {regular_cycle_p95_s:.2f}s >= limit {max_regular_p95_s:.1f}s "
                f"(or 0 cycles)."
            )
    if not wallet_coverage_ok:
        reasons.extend(stale_reasons)
        non_stale_failed = [v for v in missing_or_unverified_required if v not in stale_required_venues]
        if non_stale_failed or not req_venues:
            reasons.append(
                f"Required CEX coverage unsatisfied for {non_stale_failed or req_venues} "
                f"(need >0 verified quoted assets and ratio >= {min_cex_verified_ratio * 100:.0f}%)."
            )
    if not zero_fatal_errors_ok:
        if total_cycles == 0:
            reasons.append(
                f"Collector errors={total_collector_errors}, total_cycles=0 (no telemetry cycles recorded)."
            )
        else:
            reasons.append(
                f"{error_cycles}/{total_cycles} cycles ({error_cycle_ratio:.1%}) carried collector errors, "
                f"budget {max_error_cycle_ratio:.1%}."
            )
    if exit_passed:
        if p95_advisory and not regular_cycle_p95_ok:
            reasons.append(
                "All mandatory Milestone 1 Exit Criteria satisfied "
                "(regular_cycle_p95 accepted as advisory observability metric)."
            )
        else:
            reasons.append("All Milestone 1 Exit Criteria satisfied.")

    recommendations: list[str] = []
    if total_cycles == 0:
        recommendations.append(
            "No cycle_telemetry rows found; run the shadow monitor before calibrating thresholds."
        )
    else:
        if not regular_cycle_p95_ok:
            recommendations.append(
                "Lower thresholds.max_stage2_candidates_per_cycle or raise "
                f"thresholds.multihop_coarse_spread_pct to bring regular cycle p95 below {max_regular_p95_s:.0f}s."
            )
        if avg_edge_cache_hit_rate < 0.20:
            recommendations.append(
                "Stage2EdgeCache hit rate is low (<20%); verify hub-constrained path sharing."
            )
        if not wallet_coverage_ok:
            recommendations.append(
                f"Configure read-only ARB_MONITOR_CEX_{{VENUE}}_API_KEY/API_SECRET env vars for "
                f"{', '.join(req_venues)} and verify via preflight CLI."
            )
        if actionable_packet_count == 0 and quarantined_packet_count > 0:
            recommendations.append(
                f"Zero actionable candidates: all {quarantined_packet_count} non-rejected packets were "
                "QUARANTINED (inspect CORP_ACTION_SPLIT_SUSPECT / TOKENIZED_STOCK_UNIT_MISMATCH flags and "
                "the quarantined symbols before anything else) — tier_a_min_score / tier_a_min_profit_usd "
                "calibration is withheld so tier gates are not fitted to trap spreads."
            )
        elif score_quantiles:
            p75_score = score_quantiles.get("p75", 0.0)
            p75_profit = profit_quantiles_usd.get("p75", 0.0)
            if tier_counter.get("TIER_A_TRIAL_EXEC", 0) == 0:
                recommendations.append(
                    f"Zero TIER_A candidates observed; actionable p75 score={p75_score:.1f} "
                    f"and p75 profit=${p75_profit:.2f} — consider tuning tier_a_min_score / tier_a_min_profit_usd."
                )
            else:
                recommendations.append(
                    f"Calibrate tier_a_min_score (actionable p50={score_quantiles.get('p50', 0.0):.1f}, "
                    f"p75={p75_score:.1f}) and tier_a_min_profit_usd (p75=${p75_profit:.2f}) "
                    "against M3 paper-execution drift."
                )
        if not recommendations:
            recommendations.append(
                "Telemetry and latency distributions are within M1 targets; ready for M3 paper simulation."
            )

    return ShadowRunReport(
        generated_at=datetime.now(timezone.utc),
        data_dir=str(base_dir),
        window_hours=hours,
        total_cycles=total_cycles,
        observed_span_hours=observed_span_hours,
        regular_cycle_p50_s=regular_cycle_p50_s,
        regular_cycle_p95_s=regular_cycle_p95_s,
        regular_p95_limit_s=max_regular_p95_s,
        p95_advisory=p95_advisory,
        observability_warnings=observability_warnings,
        required_cex_venues=req_venues,
        min_cex_verified_ratio=min_cex_verified_ratio,
        max_error_cycle_ratio=max_error_cycle_ratio,
        error_cycle_ratio=error_cycle_ratio,
        error_cycles=error_cycles,
        total_collector_429_count=total_collector_429_count,
        total_collector_cooldown_count=total_collector_cooldown_count,
        total_collector_call_failed_count=total_collector_call_failed_count,
        call_failed_cycles=call_failed_cycles,
        rate_limited_cycles=rate_limited_cycles,
        rate_limited_cycle_ratio=rate_limited_cycle_ratio,
        stale_required_venues=stale_required_venues,
        discovery_cycle_max_s=discovery_cycle_max_s,
        avg_edge_cache_hit_rate=avg_edge_cache_hit_rate,
        total_noise_pools_filtered=total_noise_pools_filtered,
        total_collector_errors=total_collector_errors,
        wallet_verified_by_venue=wallet_verified_by_venue,
        tier_counts=dict(tier_counter),
        top_hard_reject_reasons=dict(hard_reject_counter.most_common(10)),
        top_dislocation_flags=dict(dislocation_counter.most_common(10)),
        ai_verdict_counts=dict(ai_verdict_counter),
        score_quantiles=score_quantiles,
        profit_quantiles_usd=profit_quantiles_usd,
        actionable_packet_count=actionable_packet_count,
        quarantined_packet_count=quarantined_packet_count,
        top_candidates=top_candidates,
        calibration_recommendations=recommendations,
        exit_gate=M1ExitGateStatus(
            passed=exit_passed,
            span_hours_ok=span_hours_ok,
            regular_cycle_p95_ok=regular_cycle_p95_ok,
            p95_advisory=p95_advisory,
            wallet_coverage_ok=wallet_coverage_ok,
            zero_fatal_errors_ok=zero_fatal_errors_ok,
            reasons=reasons,
        ),
    )


def render_shadow_report_markdown(report: ShadowRunReport) -> str:
    """Render a ShadowRunReport into a 5-section GFM Markdown calibration report."""
    lines: list[str] = [
        "# Milestone 1 Shadow-Run Calibration Report",
        "",
        f"- **Generated At (UTC)**: `{report.generated_at.isoformat()}`",
        f"- **Data Directory**: `{report.data_dir}`",
        f"- **Window**: `{report.window_hours:.1f}h`",
        "",
        "## 1. Runtime & Latency Summary",
        "",
        "| Metric | Value |",
        "| :--- | ---: |",
        f"| Total Cycles | {report.total_cycles} |",
        f"| Observed Span (hours) | {report.observed_span_hours:.2f} |",
        f"| Regular Cycle p50 (s) | {report.regular_cycle_p50_s:.4f} |",
        f"| Regular Cycle p95 (s) | {report.regular_cycle_p95_s:.4f} |",
        f"| Regular Cycle p95 Limit (s) | {report.regular_p95_limit_s:.1f} |",
        f"| Regular Cycle p95 Mode | {'advisory (non-blocking)' if report.p95_advisory else 'strict (blocking)'} |",
        f"| Discovery Cycle Max (s) | {report.discovery_cycle_max_s:.4f} |",
        f"| Avg Stage2EdgeCache Hit Rate | {report.avg_edge_cache_hit_rate * 100:.2f}% |",
        f"| Stage 1 Noise Pools Filtered | {report.total_noise_pools_filtered} |",
        f"| Total Collector Errors | {report.total_collector_errors} |",
        f"| Error Cycles (collector_error_count > 0) | {report.error_cycles} / {report.total_cycles} ({report.error_cycle_ratio:.1%}) |",
        f"| Total Collector 429s / Cooldowns | {report.total_collector_429_count} / {report.total_collector_cooldown_count} |",
        f"| Total Collector Call Failures | {report.total_collector_call_failed_count} ({report.call_failed_cycles} / {report.total_cycles} cycles) |",
        f"| Rate-Limited Cycles | {report.rate_limited_cycles} / {report.total_cycles} ({report.rate_limited_cycle_ratio:.1%}) |",
        "",
        "## 2. Wallet Verification Coverage",
        "",
    ]

    if report.wallet_verified_by_venue:
        stale_req_set = {v.lower() for v in report.stale_required_venues}
        lines.extend(
            [
                "| Venue | Class | Quoted | Quoted Verified | Executability | All Mapped | Verified | Map Coverage |",
                "| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for venue, stats in sorted(report.wallet_verified_by_venue.items()):
            venue_class = str(stats.get("venue_class", "CEX"))
            legacy_ratio = float(stats.get("legacy_ratio", stats.get("ratio", 0.0)))
            venue_label = f"{venue} (stale)" if venue.lower() in stale_req_set else venue
            lines.append(
                f"| {venue_label} | {venue_class} | {int(stats.get('quoted_total', 0))} | "
                f"{int(stats.get('quoted_verified', 0))} | "
                f"{float(stats.get('ratio', 0.0)) * 100:.2f}% | "
                f"{int(stats.get('total', 0))} | {int(stats.get('verified', 0))} | "
                f"{legacy_ratio * 100:.2f}% |"
            )
        lines.extend(
            [
                "",
                "_`Executability` = verified CEX mappings / assets the venue actually quoted in the "
                "window (the M1 gate basis). `Map Coverage` = verified / all mapped rows, which is "
                "diluted by CoinGecko fallback rows that never enter a candidate path._",
            ]
        )
    else:
        lines.append("_No CEX wallet mapping telemetry available yet._")

    lines.extend(["", "## 3. Funnel, Tier & Trap Attribution", ""])
    lines.append(f"- **Tier Counts**: `{json.dumps(report.tier_counts, sort_keys=True)}`")
    lines.append(
        f"- **Top Hard Reject Reasons**: `{json.dumps(report.top_hard_reject_reasons, sort_keys=True)}`"
    )
    lines.append(
        f"- **Top Dislocation Flags**: `{json.dumps(report.top_dislocation_flags, sort_keys=True)}`"
    )
    lines.append(
        f"- **AI Verdict Distribution**: `{json.dumps(report.ai_verdict_counts, sort_keys=True)}`"
    )

    lines.extend(["", "## 4. Top Multi-Hop Candidates & Score/Profit Quantiles", ""])
    lines.append(
        f"- **Calibration Basis**: `{report.actionable_packet_count}` actionable packet(s)"
        f" (TIER_A / TIER_B / WATCHLIST); `{report.quarantined_packet_count}` quarantined trap packet(s)"
        " excluded from all quantiles below."
    )
    lines.append(f"- **Score Quantiles (actionable)**: `{json.dumps(report.score_quantiles)}`")
    lines.append(
        f"- **Expected Net Profit Quantiles USD (actionable)**: `{json.dumps(report.profit_quantiles_usd)}`"
    )
    lines.append("")
    if report.top_candidates:
        lines.extend(
            [
                "| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |",
                "| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |",
            ]
        )
        for idx, cand in enumerate(report.top_candidates, start=1):
            lines.append(
                f"| {idx} | {cand['target_symbol']} | {cand['handoff_tier']} | "
                f"{cand['route_type']} | {cand['actionability_score']:.2f} | "
                f"{cand['expected_net_spread_pct'] * 100:.2f}% | "
                f"${cand['expected_net_profit_usd']:.2f} | "
                f"{cand['estimated_total_duration_s']} | {cand['ai_verdict']} |"
            )
    else:
        lines.append("_No actionable candidates recorded in window._")

    p95_label = (
        f"Regular Cycle p95 < {report.regular_p95_limit_s:.0f}s (advisory)"
        if report.p95_advisory
        else f"Regular Cycle p95 < {report.regular_p95_limit_s:.0f}s"
    )
    lines.extend(
        [
            "",
            "## 5. Calibration Recommendations & M1 Exit Gate Verdict",
            "",
            f"- **Exit Gate Passed**: `{report.exit_gate.passed}`",
            f"- **Span >= 24h**: `{report.exit_gate.span_hours_ok}`",
            f"- **{p95_label}**: `{report.exit_gate.regular_cycle_p95_ok}`",
            f"- **Required CEX Coverage ({', '.join(report.required_cex_venues)})**: `{report.exit_gate.wallet_coverage_ok}`",
            f"- **Error Cycle Budget <= {report.max_error_cycle_ratio:.1%}**: `{report.exit_gate.zero_fatal_errors_ok}`",
            "",
            "### Gate Reasons",
            *[f"- {r}" for r in report.exit_gate.reasons],
        ]
    )
    if report.observability_warnings:
        lines.extend(
            [
                "",
                "### Observability Warnings (Non-Blocking)",
                *[f"- {w}" for w in report.observability_warnings],
            ]
        )
    lines.extend(
        [
            "",
            "### Calibration Recommendations",
            *[f"- {rec}" for rec in report.calibration_recommendations],
            "",
        ]
    )
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-monitor-report",
        description="Generate a read-only DuckDB shadow-run calibration report.",
    )
    parser.add_argument("--data-dir", default="data", help="Base data directory (default: data).")
    parser.add_argument("--hours", type=float, default=72.0, help="Trailing window in hours.")
    parser.add_argument(
        "--max-regular-p95-s",
        type=float,
        default=MAX_REGULAR_CYCLE_P95_S,
        help=(
            "Gate threshold for regular-cycle p95 latency in seconds "
            f"(default: {MAX_REGULAR_CYCLE_P95_S:.0f})."
        ),
    )
    p95_mode_group = parser.add_mutually_exclusive_group()
    p95_mode_group.add_argument(
        "--p95-advisory",
        dest="p95_advisory",
        action="store_true",
        default=True,
        help="Treat regular-cycle p95 as a non-blocking observability metric (default).",
    )
    p95_mode_group.add_argument(
        "--strict-p95",
        dest="p95_advisory",
        action="store_false",
        help="Enforce regular-cycle p95 as a blocking M1 exit gate.",
    )
    parser.add_argument(
        "--required-cex-venues",
        default=",".join(DEFAULT_REQUIRED_CEX_VENUES),
        help=(
            "Comma-separated traditional CEX venues required for the M1 exit gate "
            f"(default: {','.join(DEFAULT_REQUIRED_CEX_VENUES)})."
        ),
    )
    parser.add_argument(
        "--min-cex-verified-ratio",
        type=float,
        default=MIN_CEX_VERIFIED_RATIO,
        help=(
            "Minimum quoted-asset wallet verification ratio for required CEX venues "
            f"(default: {MIN_CEX_VERIFIED_RATIO})."
        ),
    )
    parser.add_argument(
        "--max-error-cycle-ratio",
        type=float,
        default=MAX_ERROR_CYCLE_RATIO,
        help=(
            "Maximum fraction of cycles permitted to carry collector_error_count > 0 "
            f"(default: {MAX_ERROR_CYCLE_RATIO})."
        ),
    )
    parser.add_argument("--output", default=None, help="Optional Markdown report output path.")
    parser.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON output.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    required_venues = [
        v.strip() for v in str(args.required_cex_venues).split(",") if v.strip()
    ]
    report = generate_shadow_run_report(
        Path(args.data_dir),
        hours=args.hours,
        max_regular_p95_s=args.max_regular_p95_s,
        p95_advisory=args.p95_advisory,
        required_cex_venues=required_venues,
        min_cex_verified_ratio=args.min_cex_verified_ratio,
        max_error_cycle_ratio=args.max_error_cycle_ratio,
    )
    md = render_shadow_report_markdown(report)

    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")

    if args.as_json:
        print(report.model_dump_json(indent=2))
    elif args.output:
        print(
            f"Shadow-run report written to {args.output} "
            f"(cycles={report.total_cycles}, exit_gate_passed={report.exit_gate.passed})"
        )
    else:
        print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
