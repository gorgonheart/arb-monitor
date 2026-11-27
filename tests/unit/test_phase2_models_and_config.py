from datetime import datetime, timezone
from pathlib import Path

from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.models.path import CandidatePath, PathLegSpec


def test_chain_registry_loads_expanded_hubs_and_latency_defaults():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    sol = reg.get_chain("solana:mainnet")
    base = reg.get_chain("eip155:8453")
    arb = reg.get_chain("eip155:42161")
    bsc = reg.get_chain("eip155:56")
    eth = reg.get_chain("eip155:1")
    assert sol is not None and "SOL" in sol.hub_tokens and "USDC" in sol.hub_tokens and "USDT" in sol.hub_tokens
    assert sol.hub_tokens["SOL"].address == "So11111111111111111111111111111111111111112"
    assert base is not None and "ETH" in base.hub_tokens and "cbBTC" in base.hub_tokens
    assert arb is not None and "ARB" in arb.hub_tokens and "WBTC" in arb.hub_tokens
    assert bsc is not None and "BNB" in bsc.hub_tokens and bsc.mev_public_mempool is True
    assert eth is not None and eth.estimated_deposit_s >= 180 and eth.mev_public_mempool is True


def test_settings_example_loads_phase2_latency_hub_and_scoring_defaults():
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    assert settings.thresholds.max_transform_hops == 4
    assert settings.thresholds.max_total_legs == 6
    assert settings.thresholds.max_single_bridge_seconds == 600
    assert settings.thresholds.max_total_path_duration_s == 900
    assert settings.thresholds.enable_dynamic_hubs is True
    assert len(settings.thresholds.core_hub_symbols) > 5
    assert settings.scheduler.incremental_mapping_refresh_s == 300.0
    assert settings.scheduler.coingecko_max_ticker_pages == 10
    assert settings.console.port == 8787


def test_execution_candidate_packet_roundtrip_json():
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    leg = ExecutionLegSpec(
        step=1,
        kind="CEX_SPOT_BUY",
        venue="binance",
        chain_id=None,
        pair_or_route="SOL/USDT",
        in_asset="USDT",
        out_asset="SOL",
        in_contract=None,
        out_contract=None,
        in_amount=100.0,
        expected_out_amount=0.6889,
        min_out_amount=0.6820,
        fee_usd=0.1,
        estimated_seconds=2,
        guard_note="ok",
    )
    pkt = ExecutionCandidatePacket(
        candidate_id="cand_1",
        ts=now,
        rank=1,
        handoff_tier="TIER_A_TRIAL_EXEC",
        actionability_score=85.0,
        score_breakdown=ScoreBreakdown(
            profit_score=26.0,
            liquidity_score=22.0,
            stability_score=17.0,
            trust_score=13.0,
            timeliness_simplicity_score=7.0,
        ),
        target_canonical_id="popcat",
        target_symbol="POPCAT",
        route_type="MULTI_HOP",
        path_signature="sig_1",
        path_summary="USDT->SOL->POPCAT->USDT",
        hop_count=3,
        leg_count=4,
        estimated_total_duration_s=95,
        recommended_trial_capital_usd=100.0,
        optimal_capital_usd=1000.0,
        max_viable_capital_usd=2500.0,
        raw_spread_pct=0.26,
        net_spread_500_pct=0.24,
        expected_net_spread_pct=0.23,
        expected_net_profit_usd=230.0,
        projected_arrival_spread_pct=0.22,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        legs=[leg],
        trial_legs=[leg],
    )
    restored = ExecutionCandidatePacket.model_validate_json(pkt.model_dump_json())
    assert restored.packet_version == "2.0"
    assert restored.legs[0].min_out_amount == 0.6820
