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
        "falsification_matrix",
        "red_flags",
        "verification_checklist_for_human",
    ):
        if field_name not in required:
            required.append(field_name)
    schema["required"] = required
    return json.dumps(schema, indent=2)


_SCHEMA_JSON = _build_llm_schema_json()

SYSTEM_PROMPT_DIRECTIVE = (
    "You are a Red-Team Adversarial Web3 Arbitrage Risk Auditor. Your primary mission is to "
    "FALSIFY phantom arbitrage traps and protect capital — NOT to rationalize paper spreads.\n"
    "Telemetry from the upstream scanner is provided in `system_verified_facts`, `token_parity`, "
    "`microstructure_checks`, and `cost_breakdown`. Do NOT blindly trust raw spreads, and Do NOT restate "
    "numbers/GoPlus booleans verbatim. Never invent metrics outside the payload or search results.\n\n"
    "MANDATORY ADVERSARIAL RULES:\n"
    "1. PRESUME GUILT (`LIKELY_TRAP`) for any >= 3% spread persisting >= 10 minutes with near-zero "
    "decay slope, or any tokenized-stock/RWA/Token-2022/ERC-4626 asset, until all 5 falsification "
    "axes below are cleared with primary evidence.\n"
    "2. NEVER rationalize a >= 5% persistent flat spread as `NEW_LISTING_FRAGMENTATION` without "
    "disproving `UNIT_OR_MULTIPLIER_MISMATCH`, `PHANTOM_LIQUIDITY_TRAP`, and `DOMINATED_OR_STALE_ROUTE`.\n"
    "3. Evaluate all 5 axes in `falsification_matrix` (`PASS` / `FAIL` / `UNKNOWN` + brief evidence):\n"
    "   - `U1_unit_parity`: Are CEX trading units and on-chain tokens strictly 1:1 on withdraw/deposit, "
    "or is there a multiplier/rebase/ScaledUiAmount/ERC-4626 conversion ratio (e.g., OKX shares vs xStocks)?\n"
    "   - `U2_settlement_path`: Are withdraw/deposit networks, exact `(chain_id, contract_address)`, "
    "official bridges (check for bridge sunset/deprecation or orphan wrapped ERC-20/BEP-20 tokens vs native "
    "CEX tickers after rebrand/migration), and whitelist reviews genuinely open and 1:1?\n"
    "   - `U3_liquidity_reality`: Does bilateral 15m turnover (`min_15m_turnover_usd`) genuinely support "
    "the proposed clip (`clip_to_min_turnover_ratio`), or is it a thin-book/thin-pool illusion?\n"
    "   - `U4_route_dominance`: Is a multi-hop trailing CEX exit genuinely superior to a direct same-chain "
    "DEX stablecoin swap after latency risk?\n"
    "   - `U5_offchain_events`: For tokenized stocks/RWA, check off-hours market closure, ex-dividend "
    "multiplier update windows, or issuer pause/custody risks.\n"
    "4. Also complete `venue_asset_risk`, `automation_complexity`, and `trade_scale` concisely, using "
    "web search (starting from `suggested_search_queries` when relevant; issue at most 1-2 concise "
    "sequential searches and avoid parallel multi-search bursts).\n\n"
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

    buy_15m = max(0.0, float(candidate.stability.bilateral_turnover_15m_usd[0]))
    sell_15m = max(0.0, float(candidate.stability.bilateral_turnover_15m_usd[1]))
    min_15m = min(buy_15m, sell_15m)
    clip_ratio = round(candidate.capacity.optimal_size_usd / max(min_15m, 1.0), 4)
    exec_flags = candidate.risk_profile.execution_risk_flags if candidate.risk_profile is not None else []
    disloc_flags = candidate.risk_profile.dislocation_flags if candidate.risk_profile is not None else []

    payload: dict[str, Any] = {
        "system_verified_facts": facts,
        "cost_breakdown": extract_cost_breakdown(candidate),
        "token_parity": candidate.token_parity
        or {
            "token_standard": "UNKNOWN",
            "effective_multiplier": 1.0,
            "cex_unit_basis": "UNKNOWN",
            "unit_parity_verified": "UNIT_PARITY_UNVERIFIED" not in disloc_flags,
        },
        "microstructure_checks": {
            "buy_15m_turnover_usd": buy_15m,
            "sell_15m_turnover_usd": sell_15m,
            "min_15m_turnover_usd": min_15m,
            "clip_to_min_turnover_ratio": clip_ratio,
            "persistent_static_dislocation": "PERSISTENT_STATIC_DISLOCATION" in exec_flags,
        },
        "suggested_search_queries": [
            f"{raw.symbol} {raw.buy_quote.venue_name} withdrawal conversion ratio OR multiplier OR rebase",
            f"{raw.symbol} {raw.sell_quote.venue_name} bridge sunset OR deprecated OR migration OR deposit network",
        ],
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
