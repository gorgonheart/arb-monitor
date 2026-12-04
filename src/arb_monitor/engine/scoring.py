"""Multi-factor 0-100 actionability scoring, two-layer risk profiling, and handoff packet builder."""

import hashlib
import math
from collections.abc import Sequence
from datetime import datetime

from arb_monitor.config import ThresholdsConfig
from arb_monitor.engine.sanity_guard import estimate_mev_exposure
from arb_monitor.models.alert import AIDiligenceResult, SecurityReport
from arb_monitor.models.analysis import AIVerdictLabel, CapacityProfile, StabilityMetrics
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    HandoffTier,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.models.path import CandidatePath, MultiHopSimulation, SimulatedLegResult

_HARD_SECURITY_FLAGS = frozenset({"HONEYPOT", "TRANSFER_PAUSABLE", "HIGH_COMBINED_TAX"})
_SOFT_SECURITY_FLAGS = frozenset({"MINTABLE", "OWNERSHIP_RECLAIMABLE", "BLACKLIST_ENABLED"})


def _to_execution_legs(leg_results: Sequence[SimulatedLegResult]) -> list[ExecutionLegSpec]:
    return [
        ExecutionLegSpec(
            step=leg.step,
            kind=leg.kind,
            venue=leg.venue,
            chain_id=leg.chain_id,
            pair_or_route=leg.pair_or_route,
            in_asset=leg.in_asset,
            out_asset=leg.out_asset,
            in_contract=leg.in_contract,
            out_contract=leg.out_contract,
            in_decimals=leg.in_decimals,
            out_decimals=leg.out_decimals,
            in_amount=leg.in_amount,
            expected_out_amount=leg.out_amount,
            min_out_amount=leg.min_out_amount,
            fee_usd=leg.fee_usd,
            trading_fee_usd=leg.trading_fee_usd,
            gas_fee_usd=leg.gas_fee_usd,
            estimated_slippage_usd=leg.estimated_slippage_usd,
            estimated_seconds=leg.estimated_seconds,
            price_impact_pct=leg.price_impact_pct,
            guard_note=leg.guard_note,
        )
        for leg in leg_results
    ]


def score_and_classify_candidate(
    *,
    path: CandidatePath,
    capacity: CapacityProfile,
    stability: StabilityMetrics,
    security: SecurityReport | None,
    trigger_net_spread_pct: float,
    wallet_status_verified: bool,
    estimated_total_duration_s: int,
    max_leg_price_impact_pct: float,
    dex_pool_liquidity_usd: float | None,
    chain_public_mempool: bool,
    dislocation_flags: Sequence[str],
    thresholds: ThresholdsConfig,
    latency_rejected_reason: str | None = None,
    infeasible_reasons: Sequence[str] = (),
    used_amm_fallback: bool = False,
    unit_parity_verified: bool = True,
) -> tuple[float, ScoreBreakdown, HandoffTier, RiskProfile, float]:
    """Compute 0-100 Actionability Score, RiskProfile, projected spread, and HandoffTier."""
    hard_reject_reasons: list[str] = []
    soft_security_flags: list[str] = []

    if security is not None:
        for flag in security.risk_flags:
            if flag in _HARD_SECURITY_FLAGS:
                hard_reject_reasons.append(flag)
            elif flag in _SOFT_SECURITY_FLAGS:
                soft_security_flags.append(flag)

    if latency_rejected_reason:
        hard_reject_reasons.append(latency_rejected_reason)

    has_feasible_positive = any(
        sim.feasible and sim.net_spread_pct > 0.0 for sim in capacity.simulations
    )
    if capacity.optimal_size_usd <= 0.0 and not has_feasible_positive:
        unique_infeasible: list[str] = []
        for reason in infeasible_reasons:
            cleaned = reason.strip() if isinstance(reason, str) else ""
            if cleaned and cleaned not in hard_reject_reasons and cleaned not in unique_infeasible:
                unique_infeasible.append(cleaned)
        if unique_infeasible:
            hard_reject_reasons.extend(unique_infeasible)
        elif not latency_rejected_reason:
            hard_reject_reasons.append("insufficient_liquidity")

    hard_reject_passed = len(hard_reject_reasons) == 0

    projected_arrival_spread_pct = trigger_net_spread_pct + min(
        0.0, stability.decay_slope_10m
    ) * (estimated_total_duration_s / 60.0)

    buy_15m_turnover = max(0.0, float(stability.bilateral_turnover_15m_usd[0]))
    sell_15m_turnover = max(0.0, float(stability.bilateral_turnover_15m_usd[1]))
    min_side_turnover = min(buy_15m_turnover, sell_15m_turnover)

    execution_risk_flags: list[str] = []
    if projected_arrival_spread_pct < thresholds.min_projected_arrival_spread_pct:
        execution_risk_flags.append("LATENCY_DECAY_RISK")
    if stability.low_sell_turnover_warning:
        execution_risk_flags.append("LOW_SELL_TURNOVER")
    if buy_15m_turnover < thresholds.min_bilateral_turnover_15m_usd:
        execution_risk_flags.append("LOW_BUY_TURNOVER")
    if (
        capacity.optimal_size_usd > 0.0
        and capacity.optimal_size_usd
        > thresholds.max_clip_to_15m_turnover_ratio * max(min_side_turnover, 1.0)
    ):
        execution_risk_flags.append("CLIP_EXCEEDS_TURNOVER")
    if not wallet_status_verified:
        execution_risk_flags.append("UNVERIFIED_WALLET_STATUS")
    if used_amm_fallback:
        execution_risk_flags.append("AMM_RESERVE_ESTIMATE")
    if (
        stability.consecutive_duration_min >= thresholds.persistent_dislocation_min_minutes
        and abs(stability.decay_slope_10m) <= thresholds.persistent_dislocation_max_abs_decay_slope
        and trigger_net_spread_pct >= thresholds.persistent_dislocation_min_spread_pct
    ):
        execution_risk_flags.append("PERSISTENT_STATIC_DISLOCATION")

    has_dex_leg = any(leg.kind == "DEX_SWAP" for leg in path.legs)
    mev_capital = max(thresholds.trial_capital_usd, capacity.optimal_size_usd)
    mev_level, mev_notes = estimate_mev_exposure(
        capital_usd=mev_capital,
        dex_pool_liquidity_usd=dex_pool_liquidity_usd,
        price_impact_pct=max_leg_price_impact_pct,
        chain_public_mempool=chain_public_mempool,
        has_dex_leg=has_dex_leg,
    )
    requires_mev_protection = mev_level in ("MEDIUM", "HIGH")

    downstream_checks: list[str] = []
    if "MINTABLE" in soft_security_flags:
        downstream_checks.append("verify_mint_authority_and_recent_supply_changes")
    if "OWNERSHIP_RECLAIMABLE" in soft_security_flags:
        downstream_checks.append("verify_contract_owner_multisig_or_timelock")
    if "BLACKLIST_ENABLED" in soft_security_flags:
        downstream_checks.append("verify_router_and_wallet_not_blacklisted")
    if not wallet_status_verified:
        downstream_checks.append("verify_cex_deposit_withdraw_status_before_trial")
    if "LATENCY_DECAY_RISK" in execution_risk_flags:
        downstream_checks.append("recheck_live_spread_immediately_before_trial")
    if "AMM_RESERVE_ESTIMATE" in execution_risk_flags:
        downstream_checks.append("verify_live_dex_quote_before_execution")
    if "PERSISTENT_STATIC_DISLOCATION" in execution_risk_flags:
        downstream_checks.append(
            "verify_token_contract_and_cross_venue_bridgeability_for_persistent_gap"
        )
    if requires_mev_protection:
        downstream_checks.append("route_dex_legs_via_private_rpc_or_jito_bundle")
    if has_dex_leg:
        downstream_checks.append("run_eth_call_or_simulate_transaction_on_trial_capital")
    for note in mev_notes:
        if note not in downstream_checks and mev_level in ("MEDIUM", "HIGH"):
            downstream_checks.append(f"mev_note:{note}")

    dislocation_list = list(dislocation_flags)
    if (
        "PERSISTENT_STATIC_DISLOCATION" in execution_risk_flags
        and not unit_parity_verified
        and "PHANTOM_PERSISTENT_SPREAD" not in dislocation_list
    ):
        dislocation_list.append("PHANTOM_PERSISTENT_SPREAD")
    if (
        "PERSISTENT_STATIC_DISLOCATION" in execution_risk_flags
        and not wallet_status_verified
        and "UNVERIFIED_PERSISTENT_CHANNEL" not in dislocation_list
    ):
        dislocation_list.append("UNVERIFIED_PERSISTENT_CHANNEL")
    risk_profile = RiskProfile(
        hard_reject_passed=hard_reject_passed,
        hard_reject_reasons=hard_reject_reasons,
        soft_security_flags=soft_security_flags,
        dislocation_flags=dislocation_list,
        execution_risk_flags=execution_risk_flags,
        mev_exposure_level=mev_level,
        requires_mev_protection=requires_mev_protection,
        downstream_checks=downstream_checks,
    )

    # 5 Sub-Scores (0..100)
    if not hard_reject_passed or capacity.optimal_size_usd <= 0.0:
        profit_score = 0.0
        liquidity_score = 0.0
        trust_score = 0.0
    else:
        profit_score = 18.0 * min(1.0, max(0.0, trigger_net_spread_pct) / 0.40) + 12.0 * min(
            1.0,
            math.log1p(max(0.0, capacity.max_single_profit_usd)) / math.log1p(500.0),
        )
        turnover_coverage_ratio = min_side_turnover / capacity.optimal_size_usd
        liquidity_score = 10.0 * min(1.0, capacity.optimal_size_usd / 1000.0) + 15.0 * min(
            1.0, turnover_coverage_ratio / 5.0
        )
        trust_score = (10.0 if wallet_status_verified else 3.0) + max(
            0.0, 5.0 - 2.5 * len(soft_security_flags)
        )

    stability_score = 14.0 * min(1.0, stability.consecutive_duration_min / 3.0) + 6.0 * (
        1.0 if -0.02 <= stability.decay_slope_10m <= 0.05 else 0.4
    )
    if "PERSISTENT_STATIC_DISLOCATION" in execution_risk_flags:
        stability_score = min(stability_score, 6.0)
    timeliness_simplicity_score = max(
        0.0,
        10.0
        - 1.5 * max(0, path.hop_count - 2)
        - 5.0
        * min(
            1.0,
            estimated_total_duration_s / max(1, thresholds.max_total_path_duration_s),
        ),
    )

    breakdown = ScoreBreakdown(
        profit_score=round(profit_score, 4),
        liquidity_score=round(liquidity_score, 4),
        stability_score=round(stability_score, 4),
        trust_score=round(trust_score, 4),
        timeliness_simplicity_score=round(timeliness_simplicity_score, 4),
    )
    total_score = round(
        profit_score
        + liquidity_score
        + stability_score
        + trust_score
        + timeliness_simplicity_score,
        4,
    )

    # HandoffTier Classification
    if not hard_reject_passed:
        tier: HandoffTier = "REJECTED"
    elif dislocation_list:
        tier = "QUARANTINED"
    elif trigger_net_spread_pct <= 0.0:
        tier = "REJECTED"
    elif (
        trigger_net_spread_pct < thresholds.min_handoff_net_spread_pct
        or capacity.max_single_profit_usd < thresholds.min_net_profit_usd
    ):
        tier = "WATCHLIST"
    elif (
        stability.consecutive_duration_min >= thresholds.min_duration_minutes
        and wallet_status_verified
        and not stability.low_sell_turnover_warning
        and "LOW_BUY_TURNOVER" not in execution_risk_flags
        and "LATENCY_DECAY_RISK" not in execution_risk_flags
        and "AMM_RESERVE_ESTIMATE" not in execution_risk_flags
        and "PERSISTENT_STATIC_DISLOCATION" not in execution_risk_flags
        and not soft_security_flags
        and trigger_net_spread_pct >= thresholds.net_spread_pct
        and capacity.max_single_profit_usd >= thresholds.tier_a_min_profit_usd
        and total_score >= thresholds.tier_a_min_score
    ):
        tier = "TIER_A_TRIAL_EXEC"
    elif (
        stability.consecutive_duration_min >= thresholds.min_duration_minutes
        and trigger_net_spread_pct >= thresholds.min_handoff_net_spread_pct
        and min_side_turnover >= thresholds.min_bilateral_turnover_15m_usd
        and total_score >= thresholds.tier_b_min_score
    ):
        tier = "TIER_B_AI_AUDIT_FIRST"
    else:
        tier = "WATCHLIST"

    return total_score, breakdown, tier, risk_profile, projected_arrival_spread_pct


def build_execution_candidate_packet(
    *,
    ts: datetime,
    rank: int,
    path: CandidatePath,
    capacity: CapacityProfile,
    optimal_sim: MultiHopSimulation | None,
    trial_sim: MultiHopSimulation | None,
    stability: StabilityMetrics,
    score: float,
    score_breakdown: ScoreBreakdown,
    handoff_tier: HandoffTier,
    risk_profile: RiskProfile,
    trigger_net_spread_pct: float,
    projected_arrival_spread_pct: float,
    wallet_status_verified: bool,
    ai_verdict: AIVerdictLabel = "SKIPPED",
    ai_diligence: AIDiligenceResult | None = None,
    thresholds: ThresholdsConfig,
) -> ExecutionCandidatePacket:
    """Assemble standardized ExecutionCandidatePacket for AI diligence and trial execution."""
    sig_hash = hashlib.sha1(path.path_signature.encode("utf-8")).hexdigest()[:12]
    candidate_id = f"{path.target_canonical_id}-{sig_hash}-{int(ts.timestamp())}"

    net_500 = next(
        (
            sim.net_spread_pct
            for sim in capacity.simulations
            if abs(sim.capital_usd - 500.0) < 1e-6 and sim.feasible
        ),
        None,
    )
    optimal_cap = (
        capacity.optimal_size_usd
        if capacity.optimal_size_usd > 0.0
        else (
            optimal_sim.simulation.capital_usd
            if (optimal_sim is not None and optimal_sim.simulation.feasible)
            else 0.0
        )
    )
    trial_cap = (
        min(thresholds.trial_capital_usd, optimal_cap) if optimal_cap > 0.0 else 0.0
    )
    est_profit_usd = (
        capacity.max_single_profit_usd
        if capacity.optimal_size_usd > 0.0
        else (
            optimal_sim.simulation.net_profit_usd
            if (optimal_sim is not None and optimal_sim.simulation.feasible)
            else 0.0
        )
    )
    est_duration = (
        optimal_sim.estimated_total_duration_s
        if optimal_sim is not None and optimal_sim.estimated_total_duration_s > 0
        else path.estimated_total_duration_s
    )

    legs = (
        _to_execution_legs(optimal_sim.leg_results)
        if (optimal_sim is not None and optimal_sim.simulation.feasible)
        else []
    )
    trial_legs = (
        _to_execution_legs(trial_sim.leg_results)
        if (trial_sim is not None and trial_sim.simulation.feasible)
        else []
    )

    preconditions = [
        f"bridge_latency_<=_{thresholds.max_single_bridge_seconds}s",
        f"total_path_duration_<=_{thresholds.max_total_path_duration_s}s",
        f"leg_slippage_guard_bps={thresholds.leg_slippage_guard_bps}",
    ]
    if wallet_status_verified:
        preconditions.append("wallet_deposit_withdraw_verified")
    if risk_profile.requires_mev_protection:
        preconditions.append(f"mev_protection_required:{risk_profile.mev_exposure_level}")

    abort_guards = [
        f"abort_if_projected_arrival_spread_below_{thresholds.min_projected_arrival_spread_pct:.4f}",
        "abort_if_any_leg_out_below_min_out_amount",
        "abort_if_security_hard_reject_triggered",
    ]

    return ExecutionCandidatePacket(
        candidate_id=candidate_id,
        ts=ts,
        rank=rank,
        handoff_tier=handoff_tier,
        actionability_score=score,
        score_breakdown=score_breakdown,
        target_canonical_id=path.target_canonical_id,
        target_symbol=path.target_symbol,
        route_type=path.route_type,
        path_signature=path.path_signature,
        path_summary=path.path_summary,
        hop_count=path.hop_count,
        leg_count=path.leg_count,
        estimated_total_duration_s=est_duration,
        recommended_trial_capital_usd=trial_cap,
        optimal_capital_usd=optimal_cap,
        max_viable_capital_usd=capacity.max_viable_capital_usd,
        raw_spread_pct=path.raw_spread_pct,
        net_spread_500_pct=net_500,
        expected_net_spread_pct=trigger_net_spread_pct,
        expected_net_profit_usd=est_profit_usd,
        projected_arrival_spread_pct=projected_arrival_spread_pct,
        consecutive_duration_min=stability.consecutive_duration_min,
        decay_slope_10m=stability.decay_slope_10m,
        wallet_status_verified=wallet_status_verified,
        risk_profile=risk_profile,
        ai_verdict=ai_verdict,
        ai_diligence=ai_diligence,
        capacity=capacity,
        legs=legs,
        trial_legs=trial_legs,
        preconditions=preconditions,
        abort_guards=abort_guards,
    )
