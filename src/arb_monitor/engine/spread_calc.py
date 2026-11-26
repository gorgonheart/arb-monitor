"""Stage 2 pure flow-based net spread simulation across CEX, DEX, and bridge legs."""

from collections.abc import Sequence

from pydantic import BaseModel

from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.analysis import SpreadSimulation
from arb_monitor.models.market import (
    BridgeQuoteLadder,
    DexQuoteLadder,
    OrderBookLevel,
    OrderBookSnapshot,
)

_EPS = 1e-9


class ExecutionContext(BaseModel):
    """All Stage 2 depth, fee, tax, gas, and route parameters for net spread simulation."""

    buy_book: OrderBookSnapshot | None = None
    buy_dex_ladder: DexQuoteLadder | None = None
    sell_book: OrderBookSnapshot | None = None
    sell_dex_ladder: DexQuoteLadder | None = None
    bridge_ladder: BridgeQuoteLadder | None = None
    buy_fee_rate: float = 0.0
    sell_fee_rate: float = 0.0
    withdraw_fee_tokens: float = 0.0
    min_withdraw_tokens: float = 0.0
    buy_gas_usd: float = 0.0
    transfer_gas_usd: float = 0.0
    sell_gas_usd: float = 0.0
    security: SecurityReport | None = None
    is_cex_buy: bool = False
    is_cex_sell: bool = False
    is_cross_chain: bool = False


def _walk_asks_for_usd(asks: Sequence[OrderBookLevel], capital_usd: float) -> float | None:
    """Buy canonical tokens using capital_usd across sorted asks; return None if exhausted."""
    if not asks:
        return None
    rem_usd = capital_usd
    tokens_bought = 0.0
    for level in sorted(asks, key=lambda lvl: lvl.price_usd):
        if level.price_usd <= 0.0 or level.qty <= 0.0:
            continue
        level_notional = level.price_usd * level.qty
        if level_notional >= rem_usd:
            tokens_bought += rem_usd / level.price_usd
            rem_usd = 0.0
            break
        tokens_bought += level.qty
        rem_usd -= level_notional
    if rem_usd > _EPS:
        return None
    return tokens_bought


def _walk_bids_for_tokens(bids: Sequence[OrderBookLevel], qty_tokens: float) -> float | None:
    """Sell qty_tokens across sorted bids; return gross USD or None if book exhausted."""
    if not bids:
        return None
    rem_tokens = qty_tokens
    gross_usd = 0.0
    for level in sorted(bids, key=lambda lvl: lvl.price_usd, reverse=True):
        if level.price_usd <= 0.0 or level.qty <= 0.0:
            continue
        if level.qty >= rem_tokens:
            gross_usd += rem_tokens * level.price_usd
            rem_tokens = 0.0
            break
        gross_usd += level.qty * level.price_usd
        rem_tokens -= level.qty
    if rem_tokens > _EPS:
        return None
    return gross_usd


def simulate_net_spread(capital_usd: float, ctx: ExecutionContext) -> SpreadSimulation:
    """Simulate buy -> transfer/bridge -> sell execution flow for capital_usd."""
    if capital_usd <= 0.0:
        return SpreadSimulation(
            capital_usd=capital_usd,
            feasible=False,
            infeasible_reason="invalid_capital",
        )

    buy_tax = ctx.security.buy_tax if ctx.security else 0.0
    sell_tax = ctx.security.sell_tax if ctx.security else 0.0
    transfer_tax = ctx.security.effective_transfer_tax if ctx.security else 0.0

    # 1. Buy leg
    if ctx.is_cex_buy:
        gross_tokens = _walk_asks_for_usd(ctx.buy_book.asks, capital_usd) if ctx.buy_book else None
        if gross_tokens is None:
            return SpreadSimulation(
                capital_usd=capital_usd,
                feasible=False,
                infeasible_reason="insufficient_buy_liquidity",
            )
        q_bought = gross_tokens * (1.0 - ctx.buy_fee_rate)
        gas_buy = 0.0
    else:
        b_tier = ctx.buy_dex_ladder.quote_for_input(capital_usd) if ctx.buy_dex_ladder else None
        if b_tier is None:
            return SpreadSimulation(
                capital_usd=capital_usd,
                feasible=False,
                infeasible_reason="insufficient_buy_liquidity",
            )
        extra_buy_fee = 0.0 if ctx.buy_dex_ladder.quote_includes_dex_fee else ctx.buy_fee_rate
        q_bought = b_tier.amount_out * (1.0 - extra_buy_fee) * (1.0 - buy_tax)
        gas_buy = b_tier.gas_cost_usd if b_tier.gas_cost_usd > 0.0 else ctx.buy_gas_usd

    # 2. Transfer / Bridge leg
    if ctx.is_cex_buy and q_bought < ctx.min_withdraw_tokens:
        return SpreadSimulation(
            capital_usd=capital_usd,
            feasible=False,
            infeasible_reason="below_min_withdraw",
            q_bought=q_bought,
            gas_buy_usd=gas_buy,
        )

    if ctx.is_cross_chain:
        br_tier = ctx.bridge_ladder.quote_for_input(q_bought) if ctx.bridge_ladder else None
        if br_tier is None:
            return SpreadSimulation(
                capital_usd=capital_usd,
                feasible=False,
                infeasible_reason="no_bridge_route",
                q_bought=q_bought,
                gas_buy_usd=gas_buy,
            )
        q_arrived = max(0.0, br_tier.to_amount_tokens * (1.0 - transfer_tax))
        transfer_usd = br_tier.bridge_fee_usd + br_tier.gas_cost_usd
    else:
        withdraw_deduct = ctx.withdraw_fee_tokens if ctx.is_cex_buy else 0.0
        q_arrived = max(0.0, (q_bought - withdraw_deduct) * (1.0 - transfer_tax))
        transfer_usd = 0.0 if ctx.is_cex_buy else ctx.transfer_gas_usd

    if q_arrived <= 0.0:
        return SpreadSimulation(
            capital_usd=capital_usd,
            feasible=False,
            infeasible_reason="zero_arrived_qty",
            q_bought=q_bought,
            q_arrived=0.0,
            gas_buy_usd=gas_buy,
            transfer_usd=transfer_usd,
        )

    # 3. Sell leg
    if ctx.is_cex_sell:
        gross_usd = _walk_bids_for_tokens(ctx.sell_book.bids, q_arrived) if ctx.sell_book else None
        if gross_usd is None:
            return SpreadSimulation(
                capital_usd=capital_usd,
                feasible=False,
                infeasible_reason="insufficient_sell_liquidity",
                q_bought=q_bought,
                q_arrived=q_arrived,
                gas_buy_usd=gas_buy,
                transfer_usd=transfer_usd,
            )
        v_out_usd = gross_usd * (1.0 - ctx.sell_fee_rate)
        gas_sell = 0.0
    else:
        s_tier = ctx.sell_dex_ladder.quote_for_input(q_arrived) if ctx.sell_dex_ladder else None
        if s_tier is None:
            return SpreadSimulation(
                capital_usd=capital_usd,
                feasible=False,
                infeasible_reason="insufficient_sell_liquidity",
                q_bought=q_bought,
                q_arrived=q_arrived,
                gas_buy_usd=gas_buy,
                transfer_usd=transfer_usd,
            )
        extra_sell_fee = 0.0 if ctx.sell_dex_ladder.quote_includes_dex_fee else ctx.sell_fee_rate
        v_out_usd = s_tier.amount_out * (1.0 - sell_tax) * (1.0 - extra_sell_fee)
        gas_sell = s_tier.gas_cost_usd if s_tier.gas_cost_usd > 0.0 else ctx.sell_gas_usd

    # 4. Net profit & net spread
    total_fixed_cost_usd = gas_buy + transfer_usd + gas_sell
    net_profit_usd = v_out_usd - capital_usd - total_fixed_cost_usd
    net_spread_pct = net_profit_usd / capital_usd

    return SpreadSimulation(
        capital_usd=capital_usd,
        feasible=True,
        q_bought=q_bought,
        q_arrived=q_arrived,
        v_out_usd=v_out_usd,
        gas_buy_usd=gas_buy,
        transfer_usd=transfer_usd,
        gas_sell_usd=gas_sell,
        total_fixed_cost_usd=total_fixed_cost_usd,
        net_profit_usd=net_profit_usd,
        net_spread_pct=net_spread_pct,
    )


def simulate_ladder(
    ctx: ExecutionContext,
    ladder_usd: Sequence[float] = (100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0),
) -> list[SpreadSimulation]:
    """Run simulate_net_spread across every USD tier in ladder_usd."""
    return [simulate_net_spread(size_usd, ctx) for size_usd in ladder_usd]
