from datetime import datetime, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from arb_monitor.config import AppSettings, ThresholdsConfig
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
    assert settings.thresholds.max_transform_hops == 3
    assert settings.thresholds.max_total_legs == 5
    assert settings.thresholds.max_dynamic_hubs == 10
    assert settings.thresholds.min_projected_arrival_spread_pct == 0.07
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


def test_thresholds_spread_hierarchy_rejects_inverted_bounds():
    with pytest.raises(ValidationError, match="marginal_capacity_spread_pct"):
        ThresholdsConfig(
            net_spread_pct=0.04,
            min_handoff_net_spread_pct=0.03,
            marginal_capacity_spread_pct=0.05,
        )

    with pytest.raises(ValidationError, match="min_handoff_net_spread_pct"):
        ThresholdsConfig(
            net_spread_pct=0.02,
            min_handoff_net_spread_pct=0.03,
            marginal_capacity_spread_pct=0.005,
        )

    valid = ThresholdsConfig(
        net_spread_pct=0.02,
        min_handoff_net_spread_pct=0.01,
        marginal_capacity_spread_pct=0.005,
    )
    assert valid.marginal_capacity_spread_pct == 0.005


def test_dual_track_profile_templates_and_settings_example_load_cleanly():
    base_cfg = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    val_cfg = AppSettings.from_yaml(Path("config/profiles/validation.example.yaml"))
    prod_cfg = AppSettings.from_yaml(Path("config/profiles/production.example.yaml"))

    assert val_cfg.storage.data_dir == "data/validation"
    assert prod_cfg.storage.data_dir == "data"
    assert val_cfg.storage.data_dir != prod_cfg.storage.data_dir

    assert base_cfg.thresholds.min_dex_liquidity_usd == 50000.0
    assert prod_cfg.thresholds.min_dex_liquidity_usd == 50000.0
    assert prod_cfg.thresholds.min_volume_24h_usd == 20000.0
    assert prod_cfg.thresholds.coarse_spread_pct == 0.15
    assert prod_cfg.thresholds.multihop_coarse_spread_pct == 0.12
    assert prod_cfg.thresholds.min_handoff_net_spread_pct == 0.15
    assert prod_cfg.thresholds.net_spread_pct == 0.20
    assert prod_cfg.thresholds.marginal_capacity_spread_pct == 0.05
    assert prod_cfg.thresholds.min_projected_arrival_spread_pct == 0.07
    assert prod_cfg.thresholds.max_dynamic_hubs == 10
    assert prod_cfg.thresholds.max_transform_hops == 3
    assert prod_cfg.thresholds.max_total_legs == 5
    assert prod_cfg.thresholds.trial_capital_usd == 500.0
    assert prod_cfg.thresholds.min_net_profit_usd == 25.0
    assert prod_cfg.thresholds.tier_a_min_profit_usd == 35.0
    assert prod_cfg.thresholds.tier_b_min_score == 60.0
    assert prod_cfg.thresholds.tier_a_min_score == 75.0
    assert prod_cfg.thresholds.max_stage2_candidates_per_cycle == 40
    assert prod_cfg.thresholds.symbol_denylist == ["SNDKB"]

    assert val_cfg.thresholds.min_dex_liquidity_usd == 30000.0
    assert val_cfg.thresholds.min_volume_24h_usd == 20000.0
    assert val_cfg.thresholds.coarse_spread_pct == 0.07
    assert val_cfg.thresholds.multihop_coarse_spread_pct == 0.06
    assert val_cfg.thresholds.min_handoff_net_spread_pct == 0.07
    assert val_cfg.thresholds.net_spread_pct == 0.07
    assert val_cfg.thresholds.marginal_capacity_spread_pct == 0.03
    assert val_cfg.thresholds.min_projected_arrival_spread_pct == 0.07
    assert val_cfg.thresholds.max_dynamic_hubs == 10
    assert val_cfg.thresholds.max_transform_hops == 3
    assert val_cfg.thresholds.max_total_legs == 5
    assert val_cfg.thresholds.trial_capital_usd == 500.0
    assert val_cfg.thresholds.min_net_profit_usd == 2.0
    assert val_cfg.thresholds.tier_a_min_profit_usd == 5.0
    assert val_cfg.thresholds.tier_b_min_score == 50.0
    assert val_cfg.thresholds.tier_a_min_score == 65.0
    assert val_cfg.thresholds.max_stage2_candidates_per_cycle == 40
    assert val_cfg.thresholds.symbol_denylist == ["SNDKB"]

    for cfg in (base_cfg, val_cfg, prod_cfg):
        assert (
            cfg.thresholds.marginal_capacity_spread_pct
            <= cfg.thresholds.min_handoff_net_spread_pct
            <= cfg.thresholds.net_spread_pct
        )
        assert cfg.aggregators.enable_zerox is False
        assert cfg.scheduler.enable_two_stage_dex_probing is True
        assert cfg.llm.api_key is None
        assert cfg.llm.search_api_key is None
        assert cfg.webhook.telegram_bot_token is None
        assert cfg.webhook.telegram_chat_id is None
        assert cfg.webhook.feishu_webhook_url is None
        assert cfg.aggregators.zerox_api_key is None
        assert cfg.aggregators.zerox_taker_address is None
        assert cfg.aggregators.oneinch_api_key is None
        assert cfg.aggregators.lifi_api_key is None
        assert cfg.aggregators.coingecko_api_key is None
        assert cfg.aggregators.trongrid_api_key is None
        for cex in cfg.cexs:
            assert cex.api_key is None
            assert cex.api_secret is None
            assert cex.password is None
