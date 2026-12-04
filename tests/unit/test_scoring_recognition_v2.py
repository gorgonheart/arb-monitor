"""Unit tests for Opportunity Recognition V2 scoring gates (bilateral turnover & phantom spread)."""

from __future__ import annotations

from datetime import datetime, timezone

from arb_monitor.config import ThresholdsConfig
from arb_monitor.engine.scoring import score_and_classify_candidate
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.path import CandidatePath, PathLegSpec


def _sample_path(cid: str = "strcx-tokenized-stock", symbol: str = "XSTRC") -> CandidatePath:
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    return CandidatePath(
        ts=now,
        target_canonical_id=cid,
        target_symbol=symbol,
        route_type="MULTI_HOP",
        path_signature=f"sig:{cid}",
        path_summary="okx -> raydium",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=84,
        coarse_net_spread_pct=0.11,
        raw_spread_pct=0.1128,
        entry_venue="okx",
        exit_venue="raydium",
        legs=[
            PathLegSpec(
                step=0,
                kind="DEX_SWAP",
                venue="raydium",
                chain_id="solana:mainnet",
                pair_or_route="STRCx->USDC",
                in_asset_id=cid,
                out_asset_id="usd-coin",
                in_symbol=symbol,
                out_symbol="USDC",
                estimated_seconds=12,
            )
        ],
    )


def _sample_cap(size: float = 5000.0, spread: float = 0.1066) -> CapacityProfile:
    return CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=size,
                feasible=True,
                net_profit_usd=size * spread,
                net_spread_pct=spread,
            )
        ],
        optimal_size_usd=size,
        max_viable_capital_usd=size,
        max_single_profit_usd=size * spread,
        sweet_spot_label="MEDIUM",
    )


def test_persistent_static_dislocation_caps_stability_score_and_quarantines_unverified() -> None:
    thresholds = ThresholdsConfig(
        min_handoff_net_spread_pct=0.07,
        net_spread_pct=0.07,
        min_projected_arrival_spread_pct=0.07,
        tier_b_min_score=60.0,
    )
    stability = StabilityMetrics(
        consecutive_duration_min=32.0,
        decay_slope_10m=-0.0001,
        bilateral_turnover_15m_usd=(5000.0, 5000.0),
        low_sell_turnover_warning=False,
    )
    _, breakdown, tier, risk_profile, _ = score_and_classify_candidate(
        path=_sample_path(),
        capacity=_sample_cap(5000.0, 0.1066),
        stability=stability,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="Xs78"),
        trigger_net_spread_pct=0.1066,
        wallet_status_verified=True,
        estimated_total_duration_s=84,
        max_leg_price_impact_pct=0.01,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
        unit_parity_verified=False,
    )
    assert "PERSISTENT_STATIC_DISLOCATION" in risk_profile.execution_risk_flags
    assert breakdown.stability_score <= 6.0
    assert tier == "QUARANTINED"
    assert "PHANTOM_PERSISTENT_SPREAD" in risk_profile.dislocation_flags


def test_asymmetric_thin_buy_turnover_blocks_tier_b_and_flags_clip_ratio() -> None:
    thresholds = ThresholdsConfig(
        min_handoff_net_spread_pct=0.07,
        net_spread_pct=0.07,
        min_projected_arrival_spread_pct=0.07,
        tier_b_min_score=60.0,
    )
    stability = StabilityMetrics(
        consecutive_duration_min=5.0,
        decay_slope_10m=-0.005,
        bilateral_turnover_15m_usd=(109.0, 1458.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier, risk_profile, _ = score_and_classify_candidate(
        path=_sample_path(cid="normal-token", symbol="NRM"),
        capacity=_sample_cap(5000.0, 0.1066),
        stability=stability,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="Norm111"),
        trigger_net_spread_pct=0.1066,
        wallet_status_verified=True,
        estimated_total_duration_s=60,
        max_leg_price_impact_pct=0.01,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert "LOW_BUY_TURNOVER" in risk_profile.execution_risk_flags
    assert "CLIP_EXCEEDS_TURNOVER" in risk_profile.execution_risk_flags
    assert tier == "WATCHLIST"


def test_zero_buy_turnover_does_not_raise_zero_division() -> None:
    thresholds = ThresholdsConfig(
        min_handoff_net_spread_pct=0.07,
        net_spread_pct=0.07,
        min_projected_arrival_spread_pct=0.07,
    )
    stability = StabilityMetrics(
        consecutive_duration_min=5.0,
        decay_slope_10m=-0.005,
        bilateral_turnover_15m_usd=(0.0, 2000.0),
        low_sell_turnover_warning=False,
    )
    score, breakdown, tier, risk_profile, _ = score_and_classify_candidate(
        path=_sample_path(cid="normal-token", symbol="NRM"),
        capacity=_sample_cap(1000.0, 0.10),
        stability=stability,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="Norm111"),
        trigger_net_spread_pct=0.10,
        wallet_status_verified=True,
        estimated_total_duration_s=60,
        max_leg_price_impact_pct=0.01,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert score >= 0.0
    assert breakdown.liquidity_score >= 0.0
    assert "LOW_BUY_TURNOVER" in risk_profile.execution_risk_flags
    assert tier == "WATCHLIST"


def test_risk_profile_carries_quote_consistency_telemetry_roundtrip() -> None:
    """Observation-only numbers must survive packet serialization so a validation
    window can separate a hub-priced false positive from a genuinely stale pool."""
    from arb_monitor.models.handoff import RiskProfile

    profile = RiskProfile(
        hard_reject_passed=True,
        quote_consistency={
            "ref_gross_pct": 0.0123,
            "sim_gross_pct": 0.2276,
            "diff_pct": 0.2153,
            "threshold_pct": 0.03,
        },
    )
    dumped = profile.model_dump()
    assert dumped["quote_consistency"]["sim_gross_pct"] == 0.2276
    assert RiskProfile(**dumped).quote_consistency == profile.quote_consistency

    legacy = RiskProfile(hard_reject_passed=True)
    assert legacy.quote_consistency is None
