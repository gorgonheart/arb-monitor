"""Unit tests for Stage 3 adversarial red-team LLM audit, payload contract, and safety clamp."""

from __future__ import annotations

from datetime import datetime, timezone

from arb_monitor.ai.analyst import map_diligence_to_verdict_label
from arb_monitor.ai.prompts import SYSTEM_PROMPT_DIRECTIVE, build_analyst_user_payload
from arb_monitor.models.alert import (
    AIDiligenceResult,
    AnomalyCandidate,
    FalsificationAxisResult,
    FalsificationMatrix,
    SecurityReport,
)
from arb_monitor.models.analysis import (
    CapacityProfile,
    RawSpreadCandidate,
    SpreadSimulation,
    StabilityMetrics,
)
from arb_monitor.models.handoff import RiskProfile
from arb_monitor.models.market import CoarseQuote


def _make_candidate(
    *,
    trigger_net_spread_pct: float = 0.1066,
    dislocation_flags: list[str] | None = None,
    token_parity: dict | None = None,
) -> AnomalyCandidate:
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    buy_q = CoarseQuote(
        ts=now,
        canonical_id="strcx-tokenized-stock",
        symbol="XSTRC",
        venue_type="CEX",
        venue_name="okx",
        venue_key="okx",
        pool_or_pair="XSTRC/USDT",
        price_usd=93.79,
        vol_15m_usd=109.0,
    )
    sell_q = CoarseQuote(
        ts=now,
        canonical_id="strcx-tokenized-stock",
        symbol="STRCx",
        venue_type="DEX",
        venue_name="raydium",
        venue_key="raydium:solana:mainnet",
        chain_id="solana:mainnet",
        pool_or_pair="STRCx/USDC",
        price_usd=104.21,
        vol_15m_usd=1458.0,
        liquidity_usd=80_000.0,
    )
    raw = RawSpreadCandidate(
        ts=now,
        canonical_id="strcx-tokenized-stock",
        symbol="XSTRC",
        route_type="MULTI_HOP",
        buy_quote=buy_q,
        sell_quote=sell_q,
        raw_spread_pct=0.1128,
        transfer_chain_id="solana:mainnet",
    )
    return AnomalyCandidate(
        raw_candidate=raw,
        capacity=CapacityProfile(
            simulations=[
                SpreadSimulation(
                    capital_usd=5000.0,
                    feasible=True,
                    net_profit_usd=422.79,
                    net_spread_pct=trigger_net_spread_pct,
                )
            ],
            optimal_size_usd=5000.0,
            max_viable_capital_usd=5000.0,
            max_single_profit_usd=422.79,
            sweet_spot_label="MEDIUM",
        ),
        stability=StabilityMetrics(
            consecutive_duration_min=32.0,
            decay_slope_10m=-0.0001,
            bilateral_turnover_15m_usd=(109.0, 1458.0),
            low_sell_turnover_warning=True,
        ),
        security=SecurityReport(
            chain_id="solana:mainnet",
            contract_address="Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH",
            is_mintable=True,
        ),
        trigger_net_spread_pct=trigger_net_spread_pct,
        wallet_status_verified=True,
        risk_profile=RiskProfile(
            hard_reject_passed=True,
            dislocation_flags=list(dislocation_flags or []),
            execution_risk_flags=["PERSISTENT_STATIC_DISLOCATION", "LOW_BUY_TURNOVER"],
        ),
        token_parity=token_parity,
    )


def test_legacy_ai_diligence_json_without_falsification_matrix_still_validates() -> None:
    legacy_json = """
    {
      "verdict": "SPECULATIVE_OPPORTUNITY",
      "risk_score": 5,
      "root_cause_category": "NEW_LISTING_FRAGMENTATION",
      "recommended_max_capital_usd": 5000.0,
      "red_flags": ["thin turnover"],
      "verification_checklist_for_human": ["test $100"]
    }
    """
    parsed = AIDiligenceResult.model_validate_json(legacy_json)
    assert parsed.falsification_matrix is None
    assert parsed.verdict == "SPECULATIVE_OPPORTUNITY"


def test_prompt_directive_removes_confirmation_bias_and_requires_five_axis_falsification() -> None:
    assert "ALREADY verified" not in SYSTEM_PROMPT_DIRECTIVE
    assert "U1_unit_parity" in SYSTEM_PROMPT_DIRECTIVE
    assert "UNIT_OR_MULTIPLIER_MISMATCH" in SYSTEM_PROMPT_DIRECTIVE


def test_payload_includes_token_parity_microstructure_and_suggested_queries() -> None:
    cand = _make_candidate(
        token_parity={
            "token_standard": "SPL-Token-2022",
            "effective_multiplier": 1.10882,
            "cex_unit_basis": "SHARE_EQUIVALENT",
            "unit_parity_verified": True,
        }
    )
    payload = build_analyst_user_payload(cand)
    assert "token_parity" in payload
    assert payload["token_parity"]["effective_multiplier"] == 1.10882
    assert "microstructure_checks" in payload
    assert payload["microstructure_checks"]["min_15m_turnover_usd"] == 109.0
    assert payload["microstructure_checks"]["clip_to_min_turnover_ratio"] > 40.0
    assert "suggested_search_queries" in payload
    assert len(payload["suggested_search_queries"]) >= 1


def test_post_llm_clamp_forces_trap_on_u1_fail_or_unverified_parity() -> None:
    optimistic_with_u1_fail = AIDiligenceResult(
        verdict="SPECULATIVE_OPPORTUNITY",
        risk_score=5,
        root_cause_category="UNIT_OR_MULTIPLIER_MISMATCH",
        recommended_max_capital_usd=500.0,
        falsification_matrix=FalsificationMatrix(
            U1_unit_parity=FalsificationAxisResult(status="FAIL", evidence="OKX shares vs raw STRCx 1.10882"),
            U2_settlement_path=FalsificationAxisResult(status="PASS"),
            U3_liquidity_reality=FalsificationAxisResult(status="FAIL"),
            U4_route_dominance=FalsificationAxisResult(status="FAIL"),
            U5_offchain_events=FalsificationAxisResult(status="UNKNOWN"),
        ),
    )
    assert map_diligence_to_verdict_label(optimistic_with_u1_fail) == "TRAP"

    optimistic_plain = AIDiligenceResult(
        verdict="SPECULATIVE_OPPORTUNITY",
        risk_score=4,
        root_cause_category="NEW_LISTING_FRAGMENTATION",
        recommended_max_capital_usd=500.0,
    )
    cand_unverified = _make_candidate(dislocation_flags=["UNIT_PARITY_UNVERIFIED"])
    assert map_diligence_to_verdict_label(optimistic_plain, cand_unverified) == "TRAP"

    cand_negative = _make_candidate(trigger_net_spread_pct=-0.025)
    assert map_diligence_to_verdict_label(optimistic_plain, cand_negative) == "TRAP"
