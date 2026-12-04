"""Stage 3 AI analyst system prompt directive and lean user payload builder."""

from __future__ import annotations

import json
from typing import Any

from arb_monitor.models import AIDiligenceResult, AnomalyCandidate, CoarseQuote


def _build_llm_schema_json() -> str:
    """Build LLM output schema requiring the 3 decision modules while omitting legacy fields."""
    schema = AIDiligenceResult.model_json_schema()
    props = schema.get("properties", {})
    props.pop("stability_assessment", None)
    required = list(schema.get("required") or [])
    for field_name in (
        "venue_asset_risk",
        "automation_complexity",
        "trade_scale",
        "red_flags",
        "verification_checklist_for_human",
    ):
        if field_name not in required:
            required.append(field_name)
    schema["required"] = required
    return json.dumps(schema, indent=2)


_SCHEMA_JSON = _build_llm_schema_json()

SYSTEM_PROMPT_DIRECTIVE = (
    "You are a Web3 arbitrage risk, execution-engineering, and capacity auditor.\n"
    "The upstream deterministic engine has ALREADY verified spreads, costs, duration, turnover, "
    "and GoPlus contract booleans — those are summarized in `system_verified_facts` and `cost_breakdown`.\n"
    "STRICT RULE: Do NOT restate or paraphrase numbers, spreads, durations, or GoPlus flags from "
    "`system_verified_facts`. Never invent metrics outside the payload or search results.\n\n"
    "Focus 100% of your analysis and `web_search` budget on THREE questions the deterministic engine cannot answer:\n"
    "1. `venue_asset_risk`: Are the involved venues (CEX/Hybrid-DEX/DEX/bridge) or target asset carrying "
    "structural/counterparty risk (e.g., tokenized-stock/RWA off-hours depeg or issuer redemption lag, "
    "contract upgrade/mint/exploit, CEX delisting, wallet maintenance, withdrawal review/freeze)?\n"
    "2. `automation_complexity`: How complex is it to build and maintain an automated arbitrage trading "
    "system for this exact path (non-standard Hybrid-DEX signing, withdrawal whitelist/manual review, "
    "cross-chain bridge async recovery, MEV/Jito bundle protection, bilateral inventory pre-funding)?\n"
    "3. `trade_scale`: What is the realistic single-trade clip (`estimated_single_trade_usd`) and daily "
    "tradable capacity (`estimated_daily_capacity_usd`, `scale_tier`), and what is the primary "
    "`scaling_bottleneck` (pool depth, CEX hourly withdrawal cap, thin exit turnover, or one-off event)?\n\n"
    "Output ONLY valid JSON matching the following JSON Schema (no prose, no markdown):\n"
    f"{_SCHEMA_JSON}"
)


def _serialize_quote_summary(quote: CoarseQuote) -> dict[str, Any]:
    return {
        "venue_name": quote.venue_name,
        "venue_type": quote.venue_type,
        "chain_id": quote.chain_id,
        "pool_or_pair": quote.pool_or_pair,
        "price_usd": quote.price_usd,
        "volume_24h_usd": quote.volume_24h_usd,
        "vol_15m_usd": quote.vol_15m_usd,
        "liquidity_usd": quote.liquidity_usd,
        "deposit_ok": quote.deposit_ok,
        "withdraw_ok": quote.withdraw_ok,
    }


def extract_cost_breakdown(candidate: AnomalyCandidate) -> dict[str, float]:
    """Extract 3-part cost breakdown (trading fee, gas/withdraw, slippage) for the optimal tier."""
    cap = candidate.capacity
    best_sim = None
    for sim in cap.simulations:
        if sim.feasible and abs(sim.capital_usd - cap.optimal_size_usd) <= 1e-6:
            best_sim = sim
            break
    if best_sim is None:
        feasible_sims = [s for s in cap.simulations if s.feasible]
        if feasible_sims:
            best_sim = max(feasible_sims, key=lambda s: s.net_profit_usd)

    trading_fee = float(best_sim.total_trading_fee_usd) if best_sim is not None else 0.0
    gas_fee = float(best_sim.total_gas_fee_usd) if best_sim is not None else 0.0
    slippage = float(best_sim.total_slippage_usd) if best_sim is not None else 0.0

    if (trading_fee + gas_fee + slippage) <= 0.0 and candidate.multihop_legs:
        trading_fee = sum(float(leg.trading_fee_usd) for leg in candidate.multihop_legs)
        gas_fee = sum(float(leg.gas_fee_usd) for leg in candidate.multihop_legs)
        slippage = sum(float(leg.estimated_slippage_usd) for leg in candidate.multihop_legs)

    if (trading_fee + gas_fee + slippage) <= 0.0 and best_sim is not None and best_sim.total_fixed_cost_usd > 0.0:
        gas_fee = float(best_sim.total_fixed_cost_usd)

    total_cost = round(trading_fee + gas_fee + slippage, 4)
    return {
        "trading_fee_usd": round(trading_fee, 4),
        "gas_fee_usd": round(gas_fee, 4),
        "slippage_usd": round(slippage, 4),
        "total_cost_usd": total_cost,
    }


def build_analyst_user_payload(candidate: AnomalyCandidate) -> dict[str, Any]:
    """Build a lean, non-redundant Stage 3 audit payload focused on risk, complexity, and scale."""
    raw = candidate.raw_candidate
    sec = candidate.security

    facts: dict[str, Any] = {
        "canonical_id": raw.canonical_id,
        "symbol": raw.symbol,
        "route_type": raw.route_type,
        "ts": raw.ts.isoformat(),
        "transfer_chain_id": raw.transfer_chain_id,
        "dest_chain_id": raw.dest_chain_id,
        "buy_venue": _serialize_quote_summary(raw.buy_quote),
        "sell_venue": _serialize_quote_summary(raw.sell_quote),
        "raw_spread_pct": raw.raw_spread_pct,
        "trigger_net_spread_pct": candidate.trigger_net_spread_pct,
        "optimal_size_usd": candidate.capacity.optimal_size_usd,
        "max_viable_capital_usd": candidate.capacity.max_viable_capital_usd,
        "max_single_profit_usd": candidate.capacity.max_single_profit_usd,
        "sweet_spot_label": candidate.capacity.sweet_spot_label,
        "consecutive_duration_min": candidate.stability.consecutive_duration_min,
        "decay_slope_10m": candidate.stability.decay_slope_10m,
        "bilateral_turnover_15m_usd": list(candidate.stability.bilateral_turnover_15m_usd),
        "low_sell_turnover_warning": candidate.stability.low_sell_turnover_warning,
        "wallet_status_verified": candidate.wallet_status_verified,
        "contract_address": sec.contract_address if sec is not None else None,
        "security_risk_flags": sec.risk_flags if sec is not None else [],
        "security_taxes": (
            {
                "buy_tax": sec.buy_tax,
                "sell_tax": sec.sell_tax,
                "effective_transfer_tax": sec.effective_transfer_tax,
            }
            if sec is not None
            else None
        ),
    }

    payload: dict[str, Any] = {
        "system_verified_facts": facts,
        "cost_breakdown": extract_cost_breakdown(candidate),
    }
    if candidate.path_summary is not None:
        payload["path_summary"] = candidate.path_summary
    if candidate.multihop_legs is not None:
        payload["multihop_legs"] = [
            {
                "step": leg.step,
                "kind": leg.kind,
                "venue": leg.venue,
                "chain_id": leg.chain_id,
                "pair_or_route": leg.pair_or_route,
                "in_asset": leg.in_asset,
                "out_asset": leg.out_asset,
                "estimated_seconds": leg.estimated_seconds,
                "trading_fee_usd": leg.trading_fee_usd,
                "gas_fee_usd": leg.gas_fee_usd,
                "estimated_slippage_usd": leg.estimated_slippage_usd,
                "guard_note": leg.guard_note,
            }
            for leg in candidate.multihop_legs
        ]
    if candidate.risk_profile is not None:
        payload["risk_profile"] = {
            "soft_security_flags": candidate.risk_profile.soft_security_flags,
            "dislocation_flags": candidate.risk_profile.dislocation_flags,
            "execution_risk_flags": candidate.risk_profile.execution_risk_flags,
            "mev_exposure_level": candidate.risk_profile.mev_exposure_level,
            "requires_mev_protection": candidate.risk_profile.requires_mev_protection,
        }
    return payload
