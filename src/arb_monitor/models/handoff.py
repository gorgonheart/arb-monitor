"""Downstream AI trial-execution handoff packet and risk profile models."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from arb_monitor.models.alert import AIDiligenceResult
from arb_monitor.models.analysis import AIVerdictLabel, CapacityProfile, RouteType
from arb_monitor.models.path import LegKind

HandoffTier = Literal[
    "TIER_A_TRIAL_EXEC",
    "TIER_B_AI_AUDIT_FIRST",
    "WATCHLIST",
    "QUARANTINED",
    "REJECTED",
]
MEVExposureLevel = Literal["NONE", "LOW", "MEDIUM", "HIGH"]


class RiskProfile(BaseModel):
    """Two-layer risk boundary: deterministic hard rejects plus soft/MEV audit tags."""

    hard_reject_passed: bool
    hard_reject_reasons: list[str] = Field(default_factory=list)
    soft_security_flags: list[str] = Field(default_factory=list)
    dislocation_flags: list[str] = Field(default_factory=list)
    execution_risk_flags: list[str] = Field(default_factory=list)
    mev_exposure_level: MEVExposureLevel = "NONE"
    requires_mev_protection: bool = False
    downstream_checks: list[str] = Field(default_factory=list)
    # Observation-only: the numbers behind QUOTE_CONSISTENCY_MISMATCH so a validation
    # window can tell a hub-priced false positive from a genuinely thin/stale pool.
    quote_consistency: dict[str, float] | None = None


class ScoreBreakdown(BaseModel):
    """Decomposed 0-100 actionability score components."""

    profit_score: float
    liquidity_score: float
    stability_score: float
    trust_score: float
    timeliness_simplicity_score: float


class ExecutionLegSpec(BaseModel):
    """Exact leg-by-leg execution contract for trial and optimal capital tiers."""

    step: int
    kind: LegKind
    venue: str
    chain_id: str | None = None
    pair_or_route: str
    in_asset: str
    out_asset: str
    in_contract: str | None = None
    out_contract: str | None = None
    in_decimals: int | None = None
    out_decimals: int | None = None
    in_amount: float
    expected_out_amount: float
    min_out_amount: float
    fee_usd: float = 0.0
    trading_fee_usd: float = 0.0
    gas_fee_usd: float = 0.0
    estimated_slippage_usd: float = 0.0
    estimated_seconds: int = 0
    price_impact_pct: float = 0.0
    guard_note: str = ""


class ExecutionCandidatePacket(BaseModel):
    """Standardized Phase 2 handoff packet consumed by AI diligence and trial-execution."""

    packet_version: str = "2.0"
    candidate_id: str
    ts: datetime
    rank: int
    handoff_tier: HandoffTier
    actionability_score: float
    score_breakdown: ScoreBreakdown
    target_canonical_id: str
    target_symbol: str
    route_type: RouteType
    path_signature: str
    path_summary: str
    hop_count: int
    leg_count: int
    estimated_total_duration_s: int
    recommended_trial_capital_usd: float
    optimal_capital_usd: float
    max_viable_capital_usd: float
    raw_spread_pct: float
    net_spread_500_pct: float | None = None
    expected_net_spread_pct: float
    expected_net_profit_usd: float
    projected_arrival_spread_pct: float
    consecutive_duration_min: int = 0
    decay_slope_10m: float = 0.0
    wallet_status_verified: bool = True
    risk_profile: RiskProfile
    ai_verdict: AIVerdictLabel = "SKIPPED"
    ai_diligence: AIDiligenceResult | None = None
    capacity: CapacityProfile | None = None
    legs: list[ExecutionLegSpec] = Field(default_factory=list)
    trial_legs: list[ExecutionLegSpec] = Field(default_factory=list)
    preconditions: list[str] = Field(default_factory=list)
    abort_guards: list[str] = Field(default_factory=list)


class CycleTelemetryRecord(BaseModel):
    """Per-cycle runtime, cache, noise-filter, and wallet coverage telemetry."""

    ts: datetime
    cycle_number: int
    cycle_duration_s: float
    is_discovery_cycle: bool
    coarse_quotes_count: int
    stage1_noise_pools_filtered: int
    stage1_paths_count: int
    stage2_evaluated_count: int
    edge_cache_hits: int
    edge_cache_misses: int
    edge_cache_hit_rate: float
    tier_a_count: int
    tier_b_count: int
    watchlist_count: int
    quarantined_count: int
    rejected_count: int
    ai_calls_count: int
    alerts_dispatched: int
    collector_error_count: int
    collector_429_count: int = 0
    collector_cooldown_count: int = 0
    collector_call_failed_count: int = 0
    rate_limited_edge_count: int = 0
    wallet_verified_json: str


class HandoffCycleSnapshot(BaseModel):
    """Atomic per-cycle handoff snapshot written to latest_candidates.json."""

    packet_version: str = "2.0"
    cycle_ts: datetime
    cycle_duration_s: float = 0.0
    active_hub_count: int = 0
    total_candidates: int = 0
    tier_counts: dict[str, int] = Field(default_factory=dict)
    is_discovery_cycle: bool = False
    stage1_noise_pools_filtered: int = 0
    edge_cache_hit_rate: float = 0.0
    collector_error_count: int = 0
    wallet_verified_by_venue: dict[str, float] = Field(default_factory=dict)
    stage_timings_s: dict[str, float] = Field(default_factory=dict)
    health_status: dict[str, Any] = Field(default_factory=dict)
    top_candidates: list[ExecutionCandidatePacket] = Field(default_factory=list)
    all_candidates: list[ExecutionCandidatePacket] = Field(default_factory=list)
