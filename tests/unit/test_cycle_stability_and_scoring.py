from datetime import datetime, timezone

import pytest

from arb_monitor.config import ThresholdsConfig
from arb_monitor.engine.capacity_calc import compute_capacity_profile
from arb_monitor.engine.scoring import (
    build_execution_candidate_packet,
    score_and_classify_candidate,
)
from arb_monitor.engine.stability_calc import compute_stability_metrics
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.path import (
    CandidatePath,
    MultiHopSimulation,
    PathLegSpec,
    SimulatedLegResult,
)


def _sample_path(canonical_id: str = "popcat", symbol: str = "POPCAT") -> CandidatePath:
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    return CandidatePath(
        ts=now,
        target_canonical_id=canonical_id,
        target_symbol=symbol,
        route_type="MULTI_HOP",
        path_signature=f"sig_{canonical_id}",
        path_summary=f"USDT->SOL->{symbol}->USDT",
        hop_count=3,
        leg_count=4,
        estimated_total_duration_s=95,
        coarse_net_spread_pct=0.25,
        raw_spread_pct=0.26,
        entry_venue="binance",
        exit_venue="gate",
        legs=[
            PathLegSpec(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="SOL/USDT",
                in_asset_id="tether",
                out_asset_id="solana",
                in_symbol="USDT",
                out_symbol="SOL",
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="raydium",
                chain_id="solana:mainnet",
                pair_or_route=f"SOL->{symbol}",
                in_asset_id="solana",
                out_asset_id=canonical_id,
                in_symbol="SOL",
                out_symbol=symbol,
                in_contract="So11111111111111111111111111111111111111112",
                out_contract="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
                estimated_seconds=5,
            ),
        ],
    )


def _sample_capacity(
    capital_usd: float = 1000.0,
    net_spread_pct: float = 0.24,
    feasible: bool = True,
) -> CapacityProfile:
    if not feasible:
        return CapacityProfile(
            simulations=[
                SpreadSimulation(
                    capital_usd=capital_usd,
                    feasible=False,
                    infeasible_reason="insufficient_dex_liquidity",
                )
            ],
            optimal_size_usd=0.0,
            max_viable_capital_usd=0.0,
            max_single_profit_usd=0.0,
            sweet_spot_label="NONE",
        )
    profit = capital_usd * net_spread_pct
    return CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=capital_usd,
                feasible=True,
                net_profit_usd=profit,
                net_spread_pct=net_spread_pct,
            )
        ],
        optimal_size_usd=capital_usd,
        max_viable_capital_usd=capital_usd * 2.0,
        max_single_profit_usd=profit,
        sweet_spot_label="SMALL",
    )


def test_cycle_aware_stability_bridges_discovery_scan_gap_and_resets_on_missing_route():
    t1 = datetime(2026, 11, 27, 19, 20, 30, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 27, 19, 22, 23, tzinfo=timezone.utc)
    m_bridged = compute_stability_metrics(
        spread_series=[(t1, 0.22), (t2, 0.24)],
        now_ts=t2,
        buy_vol_15m_usd=20_000.0,
        sell_vol_15m_usd=15_000.0,
        optimal_size_usd=1000.0,
        coarse_threshold_pct=0.15,
        observed_buckets=[
            datetime(2026, 11, 27, 19, 20, tzinfo=timezone.utc),
            datetime(2026, 11, 27, 19, 22, tzinfo=timezone.utc),
        ],
        max_cycle_gap_s=180.0,
    )
    assert m_bridged.consecutive_duration_min == 2

    # When 19:21 WAS observed with spread 0.05 < 0.15, consecutive duration resets to 1
    t_mid = datetime(2026, 11, 27, 19, 21, 10, tzinfo=timezone.utc)
    m_reset = compute_stability_metrics(
        spread_series=[(t1, 0.22), (t_mid, 0.05), (t2, 0.24)],
        now_ts=t2,
        buy_vol_15m_usd=20_000.0,
        sell_vol_15m_usd=15_000.0,
        optimal_size_usd=1000.0,
        coarse_threshold_pct=0.15,
        observed_buckets=[
            datetime(2026, 11, 27, 19, 20, tzinfo=timezone.utc),
            datetime(2026, 11, 27, 19, 21, tzinfo=timezone.utc),
            datetime(2026, 11, 27, 19, 22, tzinfo=timezone.utc),
        ],
        max_cycle_gap_s=180.0,
    )
    assert m_reset.consecutive_duration_min == 1


def test_soft_risk_mintable_vs_hard_reject_honeypot():
    thresholds = ThresholdsConfig()
    path = _sample_path()
    cap = _sample_capacity(1000.0, 0.24)
    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(20_000.0, 15_000.0),
        low_sell_turnover_warning=False,
    )

    mintable_sec = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
        is_mintable=True,
    )
    score_m, _, tier_m, risk_m, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=mintable_sec,
        trigger_net_spread_pct=0.24,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.003,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert risk_m.hard_reject_passed is True
    assert "MINTABLE" in risk_m.soft_security_flags
    assert tier_m == "TIER_B_AI_AUDIT_FIRST"
    assert len(risk_m.downstream_checks) >= 1
    assert score_m >= 60.0

    honeypot_sec = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
        is_honeypot=True,
    )
    _, _, tier_h, risk_h, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=honeypot_sec,
        trigger_net_spread_pct=0.24,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.003,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert risk_h.hard_reject_passed is False
    assert "HONEYPOT" in risk_h.hard_reject_reasons
    assert tier_h == "REJECTED"


def test_decay_vs_latency_downgrades_fast_closing_slow_route():
    thresholds = ThresholdsConfig()
    path = _sample_path()
    cap = _sample_capacity(1000.0, 0.22)
    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=-0.04,  # -4%/min
        bilateral_turnover_15m_usd=(20_000.0, 15_000.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier, risk, projected = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="mint"),
        trigger_net_spread_pct=0.22,
        wallet_status_verified=True,
        estimated_total_duration_s=300,  # 5m -> 0.22 - 0.20 = 0.02 < 0.05
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=300_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert projected == pytest.approx(0.02)
    assert "LATENCY_DECAY_RISK" in risk.execution_risk_flags
    assert tier == "TIER_B_AI_AUDIT_FIRST"


def test_broken_pool_and_split_suspect_outranked_by_clean_tier_a():
    thresholds = ThresholdsConfig()
    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(30_000.0, 20_000.0),
        low_sell_turnover_warning=False,
    )

    clean_path = _sample_path("popcat", "POPCAT")
    clean_cap = _sample_capacity(1000.0, 0.24)
    clean_score, clean_bd, clean_tier, clean_risk, clean_proj = score_and_classify_candidate(
        path=clean_path,
        capacity=clean_cap,
        stability=stab,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="mint"),
        trigger_net_spread_pct=0.24,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=400_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert clean_tier == "TIER_A_TRIAL_EXEC"
    assert clean_score >= 75.0

    split_path = _sample_path("netflix-ondo-tokenized-stock", "NFLXON")
    split_cap = _sample_capacity(1000.0, 8.74)
    split_score, _, split_tier, split_risk, _ = score_and_classify_candidate(
        path=split_path,
        capacity=split_cap,
        stability=stab,
        security=None,
        trigger_net_spread_pct=8.74,
        wallet_status_verified=False,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=50_000.0,
        chain_public_mempool=False,
        dislocation_flags=["CORP_ACTION_SPLIT_SUSPECT"],
        thresholds=thresholds,
    )
    assert split_tier == "QUARANTINED"
    assert "CORP_ACTION_SPLIT_SUSPECT" in split_risk.dislocation_flags

    broken_path = _sample_path("broken-pool", "BROKEN")
    broken_cap = _sample_capacity(0.0, 0.0, feasible=False)
    broken_score, _, broken_tier, broken_risk, _ = score_and_classify_candidate(
        path=broken_path,
        capacity=broken_cap,
        stability=stab,
        security=None,
        trigger_net_spread_pct=3.8e16,
        wallet_status_verified=False,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.9,
        dex_pool_liquidity_usd=10.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert broken_tier == "REJECTED"
    assert broken_risk.hard_reject_passed is False
    assert clean_score > broken_score
    assert clean_tier != split_tier

    # Also test build_execution_candidate_packet
    opt_sim = MultiHopSimulation(
        simulation=clean_cap.simulations[0],
        leg_results=[
            SimulatedLegResult(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="SOL/USDT",
                in_asset="USDT",
                out_asset="SOL",
                in_amount=1000.0,
                out_amount=6.889,
                min_out_amount=6.820,
                fee_usd=1.0,
                estimated_seconds=2,
            )
        ],
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
    )
    pkt = build_execution_candidate_packet(
        ts=clean_path.ts,
        rank=1,
        path=clean_path,
        capacity=clean_cap,
        optimal_sim=opt_sim,
        trial_sim=opt_sim,
        stability=stab,
        score=clean_score,
        score_breakdown=clean_bd,
        handoff_tier=clean_tier,
        risk_profile=clean_risk,
        trigger_net_spread_pct=0.24,
        projected_arrival_spread_pct=clean_proj,
        wallet_status_verified=True,
        thresholds=thresholds,
    )
    assert pkt.handoff_tier == "TIER_A_TRIAL_EXEC"
    assert pkt.recommended_trial_capital_usd == 100.0
    assert pkt.optimal_capital_usd == 1000.0
    assert len(pkt.legs) == 1
    assert len(pkt.trial_legs) == 1


def test_validation_profile_thresholds_score_healthy_2_5_pct_candidate_into_tier_a_and_b():
    thresholds = ThresholdsConfig(
        marginal_capacity_spread_pct=0.005,
        min_handoff_net_spread_pct=0.01,
        net_spread_pct=0.02,
        min_projected_arrival_spread_pct=0.003,
        min_net_profit_usd=2.0,
        tier_a_min_profit_usd=5.0,
        tier_b_min_score=50.0,
        tier_a_min_score=65.0,
    )
    path = _sample_path()
    simulations = [
        SpreadSimulation(
            capital_usd=500.0,
            feasible=True,
            net_profit_usd=12.5,
            net_spread_pct=0.025,
        ),
        SpreadSimulation(
            capital_usd=1000.0,
            feasible=True,
            net_profit_usd=25.0,
            net_spread_pct=0.025,
        ),
    ]
    cap = compute_capacity_profile(
        simulations,
        min_marginal_spread_pct=thresholds.marginal_capacity_spread_pct,
    )
    assert cap.optimal_size_usd > 0.0

    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(25_000.0, 20_000.0),
        low_sell_turnover_warning=False,
    )
    clean_sec = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
    )
    score, _, tier, _, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=clean_sec,
        trigger_net_spread_pct=0.025,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert score >= 65.0
    assert tier == "TIER_A_TRIAL_EXEC"

    soft_sec = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
        is_mintable=True,
    )
    soft_score, _, soft_tier, _, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=soft_sec,
        trigger_net_spread_pct=0.025,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert soft_score >= 50.0
    assert soft_tier == "TIER_B_AI_AUDIT_FIRST"


def test_persistent_static_dislocation_caps_tier_a_to_tier_b():
    thresholds = ThresholdsConfig()
    path = _sample_path("vana", "VANA")
    cap = _sample_capacity(1000.0, 0.25)
    clean_sec = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
    )

    persistent_stab = StabilityMetrics(
        consecutive_duration_min=65,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(30_000.0, 20_000.0),
        low_sell_turnover_warning=False,
    )
    score_p, _, tier_p, risk_p, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=persistent_stab,
        security=clean_sec,
        trigger_net_spread_pct=0.25,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=300_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert score_p > thresholds.tier_a_min_score
    assert "PERSISTENT_STATIC_DISLOCATION" in risk_p.execution_risk_flags
    assert (
        "verify_token_contract_and_cross_venue_bridgeability_for_persistent_gap"
        in risk_p.downstream_checks
    )
    assert tier_p == "TIER_B_AI_AUDIT_FIRST"

    fresh_stab = StabilityMetrics(
        consecutive_duration_min=5,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(30_000.0, 20_000.0),
        low_sell_turnover_warning=False,
    )
    score_f, _, tier_f, risk_f, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=fresh_stab,
        security=clean_sec,
        trigger_net_spread_pct=0.25,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=300_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert score_f > 80.0
    assert "PERSISTENT_STATIC_DISLOCATION" not in risk_f.execution_risk_flags
    assert tier_f == "TIER_A_TRIAL_EXEC"


def test_high_threshold_7pct_validation_profile_blocks_sub_7pct_from_handoff_and_admits_8pct():
    from pathlib import Path
    from arb_monitor.config import AppSettings

    cfg = AppSettings.from_yaml(Path("config/profiles/validation.example.yaml"))
    thresholds = cfg.thresholds
    assert thresholds.multihop_coarse_spread_pct >= 0.06
    assert thresholds.min_handoff_net_spread_pct >= 0.07
    assert thresholds.min_projected_arrival_spread_pct >= 0.07
    assert thresholds.net_spread_pct >= 0.07
    assert thresholds.max_dynamic_hubs == 10
    assert thresholds.max_transform_hops == 3
    assert thresholds.max_total_legs == 5

    path = _sample_path()
    stab = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(30_000.0, 25_000.0),
        low_sell_turnover_warning=False,
    )
    clean_sec = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr",
    )

    sub7_cap = _sample_capacity(1000.0, 0.065)
    _, _, tier_sub7, risk_sub7, _ = score_and_classify_candidate(
        path=path,
        capacity=sub7_cap,
        stability=stab,
        security=clean_sec,
        trigger_net_spread_pct=0.065,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert tier_sub7 == "WATCHLIST"
    assert "LATENCY_DECAY_RISK" in risk_sub7.execution_risk_flags

    above7_cap = _sample_capacity(1000.0, 0.08)
    score_8, _, tier_8, risk_8, _ = score_and_classify_candidate(
        path=path,
        capacity=above7_cap,
        stability=stab,
        security=clean_sec,
        trigger_net_spread_pct=0.08,
        wallet_status_verified=True,
        estimated_total_duration_s=95,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    assert score_8 >= thresholds.tier_a_min_score
    assert "LATENCY_DECAY_RISK" not in risk_8.execution_risk_flags
    assert tier_8 == "TIER_A_TRIAL_EXEC"
