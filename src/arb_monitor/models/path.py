"""Multi-hop arbitrage path and simulation domain models."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from arb_monitor.models.analysis import RouteType, SpreadSimulation

LegKind = Literal[
    "CEX_SPOT_BUY",
    "CEX_SPOT_SELL",
    "DEX_SWAP",
    "ONCHAIN_WITHDRAW",
    "ONCHAIN_DEPOSIT",
    "ONCHAIN_TRANSFER",
    "CROSSCHAIN_BRIDGE",
]


class PathLegSpec(BaseModel):
    """Single atomic edge specification along a candidate arbitrage path."""

    step: int
    kind: LegKind
    venue: str
    chain_id: str | None = None
    dest_chain_id: str | None = None
    dest_venue: str | None = None
    pair_or_route: str
    in_asset_id: str
    out_asset_id: str
    in_symbol: str
    out_symbol: str
    in_contract: str | None = None
    out_contract: str | None = None
    in_decimals: int = 18
    out_decimals: int = 18
    coarse_rate: float = 1.0
    fee_rate: float = 0.0
    fixed_fee_tokens: float = 0.0
    min_amount_tokens: float = 0.0
    estimated_gas_usd: float = 0.0
    estimated_seconds: int = 10
    wallet_status_verified: bool = True
    pool_liquidity_usd: float | None = None
    vol_15m_usd: float = 0.0


class CandidatePath(BaseModel):
    """Stage 1 multi-hop arbitrage cycle bounded to hub assets and one target token."""

    ts: datetime
    target_canonical_id: str
    target_symbol: str
    route_type: RouteType
    path_signature: str
    path_summary: str
    legs: list[PathLegSpec]
    hop_count: int
    leg_count: int
    estimated_total_duration_s: int
    coarse_net_spread_pct: float
    raw_spread_pct: float
    entry_venue: str
    exit_venue: str


class SimulatedLegResult(BaseModel):
    """Stage 2 simulated flow result for an individual execution leg."""

    step: int
    kind: LegKind
    venue: str
    chain_id: str | None = None
    pair_or_route: str
    in_asset: str
    out_asset: str
    in_contract: str | None = None
    out_contract: str | None = None
    in_decimals: int | None = None
    out_decimals: int | None = None
    in_amount: float
    out_amount: float
    min_out_amount: float
    fee_usd: float
    trading_fee_usd: float = 0.0
    gas_fee_usd: float = 0.0
    estimated_slippage_usd: float = 0.0
    estimated_seconds: int
    price_impact_pct: float = 0.0
    guard_note: str = ""


class MultiHopSimulation(BaseModel):
    """Stage 2 aggregate multi-hop execution simulation at one capital tier."""

    simulation: SpreadSimulation
    leg_results: list[SimulatedLegResult] = Field(default_factory=list)
    estimated_total_duration_s: int = 0
    max_leg_price_impact_pct: float = 0.0
