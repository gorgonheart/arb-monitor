"""Market quotes, orderbooks, DEX swap ladders, and bridge quote ladders."""

from datetime import datetime
from typing import Callable, Literal, TypeVar

from pydantic import BaseModel

T = TypeVar("T")


def _bracket_interpolate(
    sorted_tiers: list[T],
    x_value: float,
    get_x: Callable[[T], float],
) -> tuple[T, T, float] | None:
    """Return bracketing tiers and interpolation weight t in [0, 1], or None if out of bounds."""
    if not sorted_tiers or x_value <= 0.0:
        return None
    max_x = get_x(sorted_tiers[-1])
    if x_value > max_x:
        return None

    min_tier = sorted_tiers[0]
    min_x = get_x(min_tier)
    if x_value <= min_x:
        return min_tier, min_tier, 0.0

    for lo, hi in zip(sorted_tiers, sorted_tiers[1:]):
        lo_x = get_x(lo)
        hi_x = get_x(hi)
        if lo_x <= x_value <= hi_x:
            if hi_x == lo_x:
                return lo, hi, 0.0
            return lo, hi, (x_value - lo_x) / (hi_x - lo_x)
    return None


def _lerp(lo_val: float, hi_val: float, t: float) -> float:
    return lo_val + t * (hi_val - lo_val)


class OrderBookLevel(BaseModel):
    """Single normalized price/quantity level on a CEX L2 order book."""

    price_usd: float
    qty: float


class CoarseQuote(BaseModel):
    """Minute-level Stage 1 normalized quote snapshot across CEX and DEX venues."""

    ts: datetime
    canonical_id: str
    symbol: str
    venue_type: Literal["CEX", "DEX"]
    venue_name: str
    venue_key: str
    chain_id: str | None = None
    pool_or_pair: str
    price_usd: float
    bid_usd: float | None = None
    ask_usd: float | None = None
    volume_24h_usd: float = 0.0
    vol_15m_usd: float = 0.0
    liquidity_usd: float | None = None
    deposit_ok: bool | None = None
    withdraw_ok: bool | None = None


class OrderBookSnapshot(BaseModel):
    """Stage 2 L2 order book snapshot normalized to USD and canonical token units."""

    ts: datetime
    venue_name: str
    symbol: str
    bids: list[OrderBookLevel]
    asks: list[OrderBookLevel]


class DexQuoteTier(BaseModel):
    """Single DEX aggregator quote anchor tier."""

    amount_in: float
    amount_out: float
    gas_cost_usd: float = 0.0


class DexQuoteLadder(BaseModel):
    """Multi-tier DEX aggregator quote ladder supporting piecewise-linear interpolation."""

    chain_id: str
    token_address: str
    side: Literal["BUY", "SELL"]
    tiers: list[DexQuoteTier]
    quote_includes_dex_fee: bool = True
    is_amm_fallback: bool = False
    resolved_from_decimals: int | None = None
    resolved_to_decimals: int | None = None

    def quote_for_input(self, amount_in: float) -> DexQuoteTier | None:
        """Estimate DEX output for a given input size via exact match or linear interpolation."""
        sorted_tiers = sorted(self.tiers, key=lambda tier: tier.amount_in)
        bracket = _bracket_interpolate(sorted_tiers, amount_in, lambda tier: tier.amount_in)
        if bracket is None:
            return None
        lo, hi, t = bracket
        if lo is hi:
            if amount_in == lo.amount_in:
                return lo
            rate = lo.amount_out / lo.amount_in if lo.amount_in > 0 else 0.0
            return DexQuoteTier(
                amount_in=amount_in,
                amount_out=amount_in * rate,
                gas_cost_usd=lo.gas_cost_usd,
            )
        if amount_in == lo.amount_in:
            return lo
        if amount_in == hi.amount_in:
            return hi

        lo_rate = lo.amount_out / lo.amount_in if lo.amount_in > 0 else 0.0
        hi_rate = hi.amount_out / hi.amount_in if hi.amount_in > 0 else 0.0
        rate = _lerp(lo_rate, hi_rate, t)
        gas_cost = _lerp(lo.gas_cost_usd, hi.gas_cost_usd, t)
        return DexQuoteTier(
            amount_in=amount_in,
            amount_out=amount_in * rate,
            gas_cost_usd=gas_cost,
        )


class BridgeQuoteTier(BaseModel):
    """Single cross-chain bridge quote anchor tier."""

    amount_in_tokens: float
    to_amount_tokens: float
    bridge_fee_usd: float = 0.0
    gas_cost_usd: float = 0.0
    estimated_seconds: int = 120


class BridgeQuoteLadder(BaseModel):
    """Multi-tier cross-chain bridge quote ladder supporting piecewise-linear interpolation."""

    from_chain_id: str
    to_chain_id: str
    tiers: list[BridgeQuoteTier]

    def quote_for_input(self, amount_in_tokens: float) -> BridgeQuoteTier | None:
        """Estimate bridge output for a given input token amount."""
        sorted_tiers = sorted(self.tiers, key=lambda tier: tier.amount_in_tokens)
        bracket = _bracket_interpolate(
            sorted_tiers, amount_in_tokens, lambda tier: tier.amount_in_tokens
        )
        if bracket is None:
            return None
        lo, hi, t = bracket
        if lo is hi:
            if amount_in_tokens == lo.amount_in_tokens:
                return lo
            rate = lo.to_amount_tokens / lo.amount_in_tokens if lo.amount_in_tokens > 0 else 0.0
            return BridgeQuoteTier(
                amount_in_tokens=amount_in_tokens,
                to_amount_tokens=amount_in_tokens * rate,
                bridge_fee_usd=lo.bridge_fee_usd,
                gas_cost_usd=lo.gas_cost_usd,
                estimated_seconds=lo.estimated_seconds,
            )
        if amount_in_tokens == lo.amount_in_tokens:
            return lo
        if amount_in_tokens == hi.amount_in_tokens:
            return hi

        lo_rate = lo.to_amount_tokens / lo.amount_in_tokens if lo.amount_in_tokens > 0 else 0.0
        hi_rate = hi.to_amount_tokens / hi.amount_in_tokens if hi.amount_in_tokens > 0 else 0.0
        rate = _lerp(lo_rate, hi_rate, t)
        return BridgeQuoteTier(
            amount_in_tokens=amount_in_tokens,
            to_amount_tokens=amount_in_tokens * rate,
            bridge_fee_usd=_lerp(lo.bridge_fee_usd, hi.bridge_fee_usd, t),
            gas_cost_usd=_lerp(lo.gas_cost_usd, hi.gas_cost_usd, t),
            estimated_seconds=round(_lerp(lo.estimated_seconds, hi.estimated_seconds, t)),
        )
