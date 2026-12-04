"""Quantitative spread, capacity, stability, and persistence record models."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

from arb_monitor.models.market import CoarseQuote

RouteType = Literal["CEX_CEX", "CEX_DEX", "DEX_CEX", "DEX_DEX_CROSSCHAIN", "MULTI_HOP"]
SweetSpotLabel = Literal["MICRO", "SMALL", "MEDIUM", "NONE"]
AIVerdictLabel = Literal["OPPORTUNITY", "TRAP", "UNCERTAIN", "SKIPPED"]


class RawSpreadCandidate(BaseModel):
    """Stage 1 candidate exceeding the coarse raw spread pre-filter."""

    ts: datetime
    canonical_id: str
    symbol: str
    buy_quote: CoarseQuote
    sell_quote: CoarseQuote
    route_type: RouteType
    transfer_chain_id: str | None = None
    dest_chain_id: str | None = None
    raw_spread_pct: float


class SpreadSimulation(BaseModel):
    """Stage 2 flow-based execution simulation at a specific USD capital tier."""

    capital_usd: float
    feasible: bool
    infeasible_reason: str | None = None
    q_bought: float = 0.0
    q_arrived: float = 0.0
    v_out_usd: float = 0.0
    gas_buy_usd: float = 0.0
    transfer_usd: float = 0.0
    gas_sell_usd: float = 0.0
    total_fixed_cost_usd: float = 0.0
    total_trading_fee_usd: float = 0.0
    total_gas_fee_usd: float = 0.0
    total_slippage_usd: float = 0.0
    net_profit_usd: float = 0.0
    net_spread_pct: float = 0.0


class CapacityProfile(BaseModel):
    """Ladder evaluation summarizing optimal capital size and sweet-spot tier."""

    simulations: list[SpreadSimulation]
    optimal_size_usd: float = 0.0
    max_viable_capital_usd: float = 0.0
    max_single_profit_usd: float = 0.0
    sweet_spot_label: SweetSpotLabel = "NONE"


class StabilityMetrics(BaseModel):
    """Rolling 60-minute persistence, decay slope, and bilateral turnover checks."""

    consecutive_duration_min: int = 0
    decay_slope_10m: float = 0.0
    bilateral_turnover_15m_usd: tuple[float, float] = (0.0, 0.0)
    low_sell_turnover_warning: bool = False


class VerifiedSpreadRecord(BaseModel):
    """Parquet audit record for all Stage 2 evaluations (including TRAP/SKIPPED)."""

    ts: datetime
    canonical_id: str
    buy_venue: str
    sell_venue: str
    route_type: RouteType
    raw_spread_pct: float
    net_spread_500_pct: float | None = None
    optimal_size_usd: float = 0.0
    max_single_profit_usd: float = 0.0
    consecutive_duration_min: int = 0
    decay_slope_10m: float = 0.0
    sell_venue_vol_15m_usd: float = 0.0
    goplus_risk_flags: str = "[]"
    ai_verdict: AIVerdictLabel = "SKIPPED"
    ai_report_json: str = "{}"
