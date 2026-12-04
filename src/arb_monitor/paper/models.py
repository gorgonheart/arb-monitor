"""Data models for M3 read-only paper-execution drift simulation."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from arb_monitor.models.analysis import RouteType
from arb_monitor.models.handoff import HandoffTier
from arb_monitor.models.path import LegKind


class PaperTradeLegEval(BaseModel):
    """Per-leg evaluation across ENTRY_LOCKED, TRANSIT, and EXIT_REQUOTED phases."""

    step: int
    kind: LegKind
    venue: str
    chain_id: str | None = None
    pair_or_route: str
    phase: Literal["ENTRY_LOCKED", "TRANSIT", "EXIT_REQUOTED"]
    in_amount: float
    predicted_out_amount: float
    realized_out_amount: float
    fee_usd: float = 0.0
    trading_fee_usd: float = 0.0
    gas_fee_usd: float = 0.0
    estimated_slippage_usd: float = 0.0
    estimated_seconds: int = 0
    status: str = "ok"


class PaperTradeRecord(BaseModel):
    """Persisted M3 paper-trade drift evaluation comparing t0 prediction vs t_exit requote."""

    trade_id: str
    candidate_id: str
    path_signature: str
    route_type: RouteType
    target_canonical_id: str
    target_symbol: str
    handoff_tier: HandoffTier
    capital_mode: Literal["trial", "optimal"]
    t0_ts: datetime
    t_exit_ts: datetime
    simulated_transit_s: float
    capital_usd: float
    predicted_net_spread_pct: float
    predicted_net_profit_usd: float
    realized_v_out_usd: float
    realized_net_spread_pct: float
    realized_net_profit_usd: float
    drift_usd: float
    drift_bps: float
    exit_quote_rtt_ms: float = 0.0
    exit_feasible: bool
    exit_infeasible_reason: str | None = None
    win: bool
    wallet_status_verified: bool | None = None
    ai_verdict: str | None = None
    downsized_from_usd: float | None = None
    total_trading_fee_usd: float = 0.0
    total_gas_fee_usd: float = 0.0
    total_slippage_usd: float = 0.0
    legs_json: str


DecisionOutcome = Literal[
    "ADMITTED",
    "ADMITTED_DOWNSIZED",
    "REJECTED_AI_VERDICT",
    "REJECTED_IN_FLIGHT",
    "REJECTED_COOLDOWN",
    "REJECTED_CANONICAL_DEDUP",
    "REJECTED_SYMBOL_CONCENTRATION",
    "REJECTED_MAX_CONCURRENT",
    "REJECTED_EXIT_PRECHECK",
]


class PaperDecisionEvent(BaseModel):
    """Structured audit event emitted for every candidate evaluated by PaperDriftSimulator."""

    ts: datetime
    candidate_id: str
    path_signature: str
    target_canonical_id: str
    target_symbol: str
    handoff_tier: HandoffTier
    ai_verdict: str
    capital_mode: Literal["trial", "optimal"]
    requested_capital_usd: float
    admitted_capital_usd: float | None = None
    outcome: DecisionOutcome
    reason: str | None = None
    precheck_net_spread_pct: float | None = None
