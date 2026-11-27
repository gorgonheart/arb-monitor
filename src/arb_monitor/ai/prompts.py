"""Stage 3 AI analyst system prompt directive and user payload builder."""

from __future__ import annotations

import json
from typing import Any

from arb_monitor.models import AnomalyCandidate, AIDiligenceResult, CoarseQuote

_SCHEMA_JSON = json.dumps(AIDiligenceResult.model_json_schema(), indent=2)

SYSTEM_PROMPT_DIRECTIVE = (
    "You are a skeptical Web3 arbitrage risk auditor. Assume any net spread > 20% "
    "lasting > 2 minutes is a structural trap until proven otherwise. Inspect the "
    "provided GoPlus security flags, orderbook turnover, duration/decay metrics, and "
    "search for CEX delisting/suspension notices or project exploits. Classify the "
    "root cause objectively and never invent numbers outside the provided payload.\n\n"
    "Output ONLY valid JSON matching the following JSON Schema (no prose, no markdown):\n"
    f"{_SCHEMA_JSON}"
)


def _serialize_quote_summary(quote: CoarseQuote) -> dict[str, Any]:
    return {
        "venue_name": quote.venue_name,
        "venue_key": quote.venue_key,
        "venue_type": quote.venue_type,
        "chain_id": quote.chain_id,
        "pool_or_pair": quote.pool_or_pair,
        "price_usd": quote.price_usd,
        "bid_usd": quote.bid_usd,
        "ask_usd": quote.ask_usd,
        "volume_24h_usd": quote.volume_24h_usd,
        "vol_15m_usd": quote.vol_15m_usd,
        "liquidity_usd": quote.liquidity_usd,
        "deposit_ok": quote.deposit_ok,
        "withdraw_ok": quote.withdraw_ok,
    }


def build_analyst_user_payload(candidate: AnomalyCandidate) -> dict[str, Any]:
    """Build a structured, JSON-serializable Stage 3 risk audit payload."""
    raw = candidate.raw_candidate
    sec = candidate.security

    security_payload: dict[str, Any] | None = None
    if sec is not None:
        security_payload = {
            "chain_id": sec.chain_id,
            "contract_address": sec.contract_address,
            "buy_tax": sec.buy_tax,
            "sell_tax": sec.sell_tax,
            "transfer_tax": sec.transfer_tax,
            "transfer_fee": sec.transfer_fee,
            "effective_transfer_tax": sec.effective_transfer_tax,
            "is_honeypot": sec.is_honeypot,
            "transfer_pausable": sec.transfer_pausable,
            "is_mintable": sec.is_mintable,
            "can_take_back_ownership": sec.can_take_back_ownership,
            "is_blacklisted": sec.is_blacklisted,
            "hard_reject": sec.hard_reject,
            "risk_flags": sec.risk_flags,
        }

    payload: dict[str, Any] = {
        "route": {
            "canonical_id": raw.canonical_id,
            "symbol": raw.symbol,
            "route_type": raw.route_type,
            "ts": raw.ts.isoformat(),
            "transfer_chain_id": raw.transfer_chain_id,
            "dest_chain_id": raw.dest_chain_id,
            "buy_venue": _serialize_quote_summary(raw.buy_quote),
            "sell_venue": _serialize_quote_summary(raw.sell_quote),
        },
        "spreads_and_capacity": {
            "raw_spread_pct": raw.raw_spread_pct,
            "trigger_net_spread_pct": candidate.trigger_net_spread_pct,
            "optimal_size_usd": candidate.capacity.optimal_size_usd,
            "max_viable_capital_usd": candidate.capacity.max_viable_capital_usd,
            "max_single_profit_usd": candidate.capacity.max_single_profit_usd,
            "sweet_spot_label": candidate.capacity.sweet_spot_label,
            "ladder_simulations": [
                {
                    "capital_usd": sim.capital_usd,
                    "feasible": sim.feasible,
                    "infeasible_reason": sim.infeasible_reason,
                    "net_spread_pct": sim.net_spread_pct,
                    "net_profit_usd": sim.net_profit_usd,
                    "total_fixed_cost_usd": sim.total_fixed_cost_usd,
                }
                for sim in candidate.capacity.simulations
            ],
        },
        "stability": {
            "consecutive_duration_min": candidate.stability.consecutive_duration_min,
            "decay_slope_10m": candidate.stability.decay_slope_10m,
            "bilateral_turnover_15m_usd": list(candidate.stability.bilateral_turnover_15m_usd),
            "low_sell_turnover_warning": candidate.stability.low_sell_turnover_warning,
        },
        "security": security_payload,
        "wallet_status_verified": candidate.wallet_status_verified,
        "price_trajectory": candidate.price_trajectory,
    }
    if candidate.path_summary is not None:
        payload["path_summary"] = candidate.path_summary
    if candidate.multihop_legs is not None:
        payload["multihop_legs"] = [leg.model_dump() for leg in candidate.multihop_legs]
    if candidate.risk_profile is not None:
        payload["risk_profile"] = candidate.risk_profile.model_dump()
    return payload
