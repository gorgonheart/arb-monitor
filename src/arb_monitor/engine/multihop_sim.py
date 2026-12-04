"""Stage 2 pure multi-hop flow simulator with hard bridge/path latency enforcement."""

from collections.abc import Sequence

from pydantic import BaseModel, Field

from arb_monitor.engine.spread_calc import _walk_asks_for_usd, _walk_bids_for_tokens
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.analysis import SpreadSimulation
from arb_monitor.models.market import (
    BridgeQuoteLadder,
    DexQuoteLadder,
    OrderBookSnapshot,
)
from arb_monitor.models.path import (
    CandidatePath,
    MultiHopSimulation,
    PathLegSpec,
    SimulatedLegResult,
)

_USD_STABLE_SYMBOLS = frozenset({"USDT", "USDC", "USD", "FDUSD", "DAI", "USDE", "USDD"})


from arb_monitor.collectors.token_parity import TokenParitySnapshot
from arb_monitor.mapping.chain_normalizer import normalize_contract_address


class ResolvedEdgeData(BaseModel):
    """Per-cycle memoized market depth, DEX ladders, bridge quotes, GoPlus reports, and cost rates."""

    cex_books_usd: dict[tuple[str, str], OrderBookSnapshot] = Field(default_factory=dict)
    cex_books_raw: dict[tuple[str, str], OrderBookSnapshot] = Field(default_factory=dict)
    dex_ladders: dict[tuple[str, str, str], DexQuoteLadder] = Field(default_factory=dict)
    bridge_ladders: dict[tuple[str, str, str, str], BridgeQuoteLadder] = Field(default_factory=dict)
    dex_ladder_failures: dict[tuple[str, str, str], str] = Field(default_factory=dict)
    bridge_ladder_failures: dict[tuple[str, str, str, str], str] = Field(default_factory=dict)
    security_by_contract: dict[tuple[str, str], SecurityReport] = Field(default_factory=dict)
    token_parity: dict[tuple[str, str], TokenParitySnapshot] = Field(default_factory=dict)
    cex_unit_basis: dict[tuple[str, str], str] = Field(default_factory=dict)
    quote_usd_rates: dict[str, float] = Field(default_factory=dict)
    token_prices_usd: dict[str, float] = Field(default_factory=dict)
    swap_gas_by_chain: dict[str, float] = Field(default_factory=dict)
    transfer_gas_by_chain: dict[str, float] = Field(default_factory=dict)
    withdraw_fallback_by_chain: dict[str, float] = Field(default_factory=dict)


def _resolve_token_usd_price(
    asset_id: str,
    symbol: str,
    edge_data: ResolvedEdgeData,
) -> float:
    sym_upper = symbol.strip().upper()
    if sym_upper in _USD_STABLE_SYMBOLS:
        return 1.0
    by_cid = edge_data.token_prices_usd.get(asset_id)
    if by_cid is not None and by_cid > 0.0:
        return float(by_cid)
    by_sym = edge_data.token_prices_usd.get(sym_upper)
    if by_sym is not None and by_sym > 0.0:
        return float(by_sym)
    by_quote = edge_data.quote_usd_rates.get(sym_upper)
    if by_quote is not None and by_quote > 0.0:
        return float(by_quote)
    return 0.0


def _infeasible(
    capital_usd: float,
    reason: str,
    *,
    q_bought: float = 0.0,
    q_arrived: float = 0.0,
    total_fixed_cost_usd: float = 0.0,
    leg_results: list[SimulatedLegResult] | None = None,
    total_duration_s: int = 0,
    max_impact_pct: float = 0.0,
) -> MultiHopSimulation:
    return MultiHopSimulation(
        simulation=SpreadSimulation(
            capital_usd=capital_usd,
            feasible=False,
            infeasible_reason=reason,
            q_bought=q_bought,
            q_arrived=q_arrived,
            total_fixed_cost_usd=total_fixed_cost_usd,
        ),
        leg_results=leg_results or [],
        estimated_total_duration_s=total_duration_s,
        max_leg_price_impact_pct=max_impact_pct,
    )


def _lookup_dex_ladder(
    leg: PathLegSpec,
    edge_data: ResolvedEdgeData,
) -> DexQuoteLadder | None:
    chain_id = leg.chain_id or ""
    in_c = leg.in_contract or ""
    out_c = leg.out_contract or ""
    direct = edge_data.dex_ladders.get((chain_id, in_c, out_c))
    if direct is not None:
        return direct
    if leg.in_symbol.strip().upper() in _USD_STABLE_SYMBOLS and out_c:
        by_buy = edge_data.dex_ladders.get((chain_id, out_c, "BUY"))
        if by_buy is not None:
            return by_buy
    if leg.out_symbol.strip().upper() in _USD_STABLE_SYMBOLS and in_c:
        by_sell = edge_data.dex_ladders.get((chain_id, in_c, "SELL"))
        if by_sell is not None:
            return by_sell
    return None


_DEX_FAILURE_REASONS: dict[str, str] = {
    "rate_limited": "quote_rate_limited",
    "circuit_open": "quote_circuit_open",
    "timeout": "quote_timeout",
    "transport": "quote_upstream_error",
    "http_5xx": "quote_upstream_error",
    "no_route": "insufficient_dex_liquidity",
    "parse": "insufficient_dex_liquidity",
}

_BRIDGE_FAILURE_REASONS: dict[str, str] = {
    "rate_limited": "bridge_rate_limited",
    "circuit_open": "bridge_circuit_open",
    "timeout": "bridge_timeout",
    "transport": "bridge_upstream_error",
    "http_5xx": "bridge_upstream_error",
    "no_route": "no_bridge_route",
    "parse": "no_bridge_route",
}


def _lookup_dex_infeasible_reason(leg: PathLegSpec, edge_data: ResolvedEdgeData) -> str:
    chain_id = leg.chain_id or ""
    in_c = leg.in_contract or ""
    out_c = leg.out_contract or ""
    raw_reason = edge_data.dex_ladder_failures.get((chain_id, in_c, out_c))
    if raw_reason is None and leg.in_symbol.strip().upper() in _USD_STABLE_SYMBOLS and out_c:
        raw_reason = edge_data.dex_ladder_failures.get((chain_id, out_c, "BUY"))
    if raw_reason is None and leg.out_symbol.strip().upper() in _USD_STABLE_SYMBOLS and in_c:
        raw_reason = edge_data.dex_ladder_failures.get((chain_id, in_c, "SELL"))
    return _DEX_FAILURE_REASONS.get(raw_reason or "", "insufficient_dex_liquidity")


def simulate_multihop_path(
    capital_usd: float,
    path: CandidatePath,
    edge_data: ResolvedEdgeData,
    *,
    max_single_bridge_seconds: int = 600,
    max_total_path_duration_s: int = 900,
    leg_slippage_guard_bps: int = 100,
) -> MultiHopSimulation:
    """Simulate a multi-hop candidate path at capital_usd with hard latency gates."""
    if capital_usd <= 0.0 or not path.legs:
        return _infeasible(capital_usd, "invalid_capital")

    slippage_mult = max(0.0, 1.0 - (leg_slippage_guard_bps / 10_000.0))
    current_amount = capital_usd
    total_fixed_cost_usd = 0.0
    total_trading_fee_usd = 0.0
    total_gas_fee_usd = 0.0
    total_slippage_usd = 0.0
    total_duration_s = 0
    max_impact_pct = 0.0
    q_bought = 0.0
    q_arrived = 0.0
    leg_results: list[SimulatedLegResult] = []

    for leg in path.legs:
        sec_in = (
            edge_data.security_by_contract.get((leg.chain_id, leg.in_contract))
            if (leg.chain_id and leg.in_contract)
            else None
        )
        sec_out = (
            edge_data.security_by_contract.get((leg.chain_id, leg.out_contract))
            if (leg.chain_id and leg.out_contract)
            else None
        )

        trading_fee_usd = 0.0
        gas_fee_usd = 0.0
        estimated_slippage_usd = 0.0
        est_sec = leg.estimated_seconds
        impact_pct = 0.0
        guard_note = "ok"

        if leg.kind == "CEX_SPOT_BUY":
            is_usd_quote = leg.in_symbol.strip().upper() in _USD_STABLE_SYMBOLS
            book = (
                edge_data.cex_books_usd.get((leg.venue, leg.pair_or_route))
                if is_usd_quote
                else edge_data.cex_books_raw.get((leg.venue, leg.pair_or_route))
            )
            if book is None or not book.asks:
                return _infeasible(
                    capital_usd,
                    "insufficient_buy_liquidity",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            gross_out = _walk_asks_for_usd(book.asks, current_amount)
            if gross_out is None or gross_out <= 0.0:
                return _infeasible(
                    capital_usd,
                    "insufficient_buy_liquidity",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            best_ask = min(lvl.price_usd for lvl in book.asks if lvl.price_usd > 0.0 and lvl.qty > 0.0)
            eff_price = current_amount / gross_out
            impact_pct = max(0.0, (eff_price - best_ask) / best_ask) if best_ask > 0.0 else 0.0
            out_amount = gross_out * (1.0 - leg.fee_rate)
            min_out_amount = out_amount * slippage_mult
            in_usd_rate = (
                1.0
                if is_usd_quote
                else _resolve_token_usd_price(leg.in_asset_id, leg.in_symbol, edge_data)
            )
            notional_usd = current_amount * in_usd_rate if in_usd_rate > 0.0 else 0.0
            trading_fee_usd = notional_usd * leg.fee_rate
            ob_impact_usd = notional_usd * impact_pct
            extra_queue_slip_usd = 0.0
            if notional_usd > 0.0 and leg.vol_15m_usd > 0.0:
                queue_bps = min(30.0, max(5.0, (notional_usd / leg.vol_15m_usd) * 500.0))
                extra_queue_slip_usd = notional_usd * (queue_bps / 10_000.0)
                total_fixed_cost_usd += extra_queue_slip_usd
            estimated_slippage_usd = ob_impact_usd + extra_queue_slip_usd

        elif leg.kind == "CEX_SPOT_SELL":
            is_usd_quote = leg.out_symbol.strip().upper() in _USD_STABLE_SYMBOLS
            book = (
                edge_data.cex_books_usd.get((leg.venue, leg.pair_or_route))
                if is_usd_quote
                else edge_data.cex_books_raw.get((leg.venue, leg.pair_or_route))
            )
            if book is None or not book.bids:
                return _infeasible(
                    capital_usd,
                    "insufficient_sell_liquidity",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            gross_out = _walk_bids_for_tokens(book.bids, current_amount)
            if gross_out is None or gross_out <= 0.0:
                return _infeasible(
                    capital_usd,
                    "insufficient_sell_liquidity",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            best_bid = max(lvl.price_usd for lvl in book.bids if lvl.price_usd > 0.0 and lvl.qty > 0.0)
            eff_price = gross_out / current_amount
            impact_pct = max(0.0, (best_bid - eff_price) / best_bid) if best_bid > 0.0 else 0.0
            out_amount = gross_out * (1.0 - leg.fee_rate)
            min_out_amount = out_amount * slippage_mult
            out_usd_rate = (
                1.0
                if is_usd_quote
                else _resolve_token_usd_price(leg.out_asset_id, leg.out_symbol, edge_data)
            )
            notional_usd = gross_out * out_usd_rate if out_usd_rate > 0.0 else 0.0
            trading_fee_usd = notional_usd * leg.fee_rate
            ob_impact_usd = notional_usd * impact_pct
            extra_queue_slip_usd = 0.0
            if notional_usd > 0.0 and leg.vol_15m_usd > 0.0:
                queue_bps = min(30.0, max(5.0, (notional_usd / leg.vol_15m_usd) * 500.0))
                extra_queue_slip_usd = notional_usd * (queue_bps / 10_000.0)
                total_fixed_cost_usd += extra_queue_slip_usd
            estimated_slippage_usd = ob_impact_usd + extra_queue_slip_usd

        elif leg.kind == "DEX_SWAP":
            ladder = _lookup_dex_ladder(leg, edge_data)
            tier = ladder.quote_for_input(current_amount) if ladder is not None else None
            if ladder is None or tier is None or tier.amount_out <= 0.0:
                dex_reason = _lookup_dex_infeasible_reason(leg, edge_data)
                if ladder is not None and dex_reason not in (
                    "quote_rate_limited",
                    "quote_circuit_open",
                    "quote_timeout",
                    "quote_upstream_error",
                ):
                    dex_reason = "insufficient_dex_liquidity"
                return _infeasible(
                    capital_usd,
                    dex_reason,
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            sorted_tiers = sorted(ladder.tiers, key=lambda t: t.amount_in)
            ref_tier = sorted_tiers[0]
            ref_rate = ref_tier.amount_out / ref_tier.amount_in if ref_tier.amount_in > 0.0 else 0.0
            tier_rate = tier.amount_out / current_amount if current_amount > 0.0 else 0.0
            if ref_rate > 0.0:
                impact_pct = max(0.0, (ref_rate - tier_rate) / ref_rate)

            extra_fee = 0.0 if ladder.quote_includes_dex_fee else leg.fee_rate
            buy_tax = (
                sec_out.buy_tax
                if (sec_out is not None and leg.out_symbol.strip().upper() not in _USD_STABLE_SYMBOLS)
                else 0.0
            )
            sell_tax = (
                sec_in.sell_tax
                if (sec_in is not None and leg.in_symbol.strip().upper() not in _USD_STABLE_SYMBOLS)
                else 0.0
            )
            out_amount = tier.amount_out * (1.0 - extra_fee) * (1.0 - buy_tax) * (1.0 - sell_tax)
            min_out_amount = out_amount * slippage_mult

            in_sym_upper = leg.in_symbol.strip().upper()
            out_sym_upper = leg.out_symbol.strip().upper()
            if in_sym_upper in _USD_STABLE_SYMBOLS:
                notional_usd = current_amount
            elif out_sym_upper in _USD_STABLE_SYMBOLS:
                notional_usd = tier.amount_out
            else:
                in_px = _resolve_token_usd_price(leg.in_asset_id, leg.in_symbol, edge_data)
                if in_px > 0.0:
                    notional_usd = current_amount * in_px
                else:
                    out_px = _resolve_token_usd_price(leg.out_asset_id, leg.out_symbol, edge_data)
                    notional_usd = tier.amount_out * out_px if out_px > 0.0 else 0.0

            # Record LP + tax fee in trading_fee_usd without double-deducting out_amount
            lp_rate = leg.fee_rate if leg.fee_rate > 0.0 else 0.003
            trading_fee_usd = notional_usd * (lp_rate + buy_tax + sell_tax)

            chain_swap_fallback = edge_data.swap_gas_by_chain.get(leg.chain_id or "", 0.0)
            if tier.gas_cost_usd > 0.0:
                gas_fee_usd = tier.gas_cost_usd
            elif leg.estimated_gas_usd > 0.0:
                gas_fee_usd = leg.estimated_gas_usd
            else:
                gas_fee_usd = chain_swap_fallback
            total_fixed_cost_usd += gas_fee_usd

            ladder_impact_usd = notional_usd * impact_pct
            extra_liq_slip_usd = 0.0
            if (
                leg.pool_liquidity_usd is not None
                and leg.pool_liquidity_usd > 0.0
                and notional_usd > 0.0
            ):
                liq_mult = 0.50 if ladder.is_amm_fallback else 0.25
                liq_bps = min(150.0, (notional_usd / leg.pool_liquidity_usd) * 10_000.0 * liq_mult)
                extra_liq_slip_usd = notional_usd * (liq_bps / 10_000.0)
                total_fixed_cost_usd += extra_liq_slip_usd
                impact_pct = max(impact_pct, liq_bps / 10_000.0)
            estimated_slippage_usd = ladder_impact_usd + extra_liq_slip_usd

            if ladder.is_amm_fallback:
                guard_note = "amm_reserve_estimate"

        elif leg.kind == "ONCHAIN_WITHDRAW":
            if current_amount < leg.min_amount_tokens:
                return _infeasible(
                    capital_usd,
                    "below_min_withdraw",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            transfer_tax = sec_in.effective_transfer_tax if sec_in is not None else 0.0
            parity_note = ""
            effective_in = current_amount
            if leg.chain_id and leg.in_contract:
                norm_c = normalize_contract_address(leg.chain_id, leg.in_contract)
                parity = edge_data.token_parity.get((leg.chain_id, norm_c)) or edge_data.token_parity.get(
                    (leg.chain_id, leg.in_contract)
                )
                basis = edge_data.cex_unit_basis.get((leg.venue.lower(), leg.in_asset_id), "RAW_TOKEN")
                if (
                    basis == "SHARE_EQUIVALENT"
                    and parity is not None
                    and parity.probe_succeeded
                    and parity.effective_multiplier > 0.0
                    and abs(parity.effective_multiplier - 1.0) > 1e-4
                ):
                    effective_in = current_amount / parity.effective_multiplier
                    parity_note = f"parity_withdraw_div:{parity.effective_multiplier:.6f}"
            out_amount = max(0.0, (effective_in - leg.fixed_fee_tokens) * (1.0 - transfer_tax))
            if out_amount <= 0.0:
                return _infeasible(
                    capital_usd,
                    "zero_arrived_qty",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            min_out_amount = out_amount
            token_px = _resolve_token_usd_price(leg.in_asset_id, leg.in_symbol, edge_data)
            wd_fixed_usd = leg.fixed_fee_tokens * token_px if token_px > 0.0 else 0.0
            extra_gas_usd = leg.estimated_gas_usd
            if (
                leg.fixed_fee_tokens <= 0.0
                and extra_gas_usd <= 0.0
                and not leg.wallet_status_verified
            ):
                extra_gas_usd = edge_data.withdraw_fallback_by_chain.get(leg.chain_id or "", 0.0)
            total_fixed_cost_usd += extra_gas_usd
            gas_fee_usd = wd_fixed_usd + extra_gas_usd
            if transfer_tax > 0.0 and token_px > 0.0:
                trading_fee_usd = max(0.0, effective_in - leg.fixed_fee_tokens) * transfer_tax * token_px
            if parity_note and not leg.wallet_status_verified:
                guard_note = f"{parity_note};unverified_wallet_status"
            elif parity_note:
                guard_note = parity_note
            elif not leg.wallet_status_verified:
                guard_note = "unverified_wallet_status"

        elif leg.kind in ("ONCHAIN_DEPOSIT", "ONCHAIN_TRANSFER"):
            transfer_tax = sec_in.effective_transfer_tax if sec_in is not None else 0.0
            out_amount = max(0.0, current_amount * (1.0 - transfer_tax))
            parity_note = ""
            if leg.kind == "ONCHAIN_DEPOSIT" and leg.chain_id and leg.in_contract:
                norm_c = normalize_contract_address(leg.chain_id, leg.in_contract)
                parity = edge_data.token_parity.get((leg.chain_id, norm_c)) or edge_data.token_parity.get(
                    (leg.chain_id, leg.in_contract)
                )
                basis = edge_data.cex_unit_basis.get((leg.venue.lower(), leg.out_asset_id), "RAW_TOKEN")
                if (
                    basis == "SHARE_EQUIVALENT"
                    and parity is not None
                    and parity.probe_succeeded
                    and parity.effective_multiplier > 0.0
                    and abs(parity.effective_multiplier - 1.0) > 1e-4
                ):
                    out_amount = out_amount * parity.effective_multiplier
                    parity_note = f"parity_deposit_mul:{parity.effective_multiplier:.6f}"
            if out_amount <= 0.0:
                return _infeasible(
                    capital_usd,
                    "zero_arrived_qty",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            min_out_amount = out_amount
            transfer_gas_usd = (
                leg.estimated_gas_usd
                if leg.estimated_gas_usd > 0.0
                else edge_data.transfer_gas_by_chain.get(leg.chain_id or "", 0.0)
            )
            gas_fee_usd = transfer_gas_usd
            total_fixed_cost_usd += transfer_gas_usd
            if transfer_tax > 0.0:
                token_px = _resolve_token_usd_price(leg.in_asset_id, leg.in_symbol, edge_data)
                if token_px > 0.0:
                    trading_fee_usd = current_amount * transfer_tax * token_px
            if parity_note and not leg.wallet_status_verified:
                guard_note = f"{parity_note};unverified_wallet_status"
            elif parity_note:
                guard_note = parity_note
            elif not leg.wallet_status_verified:
                guard_note = "unverified_wallet_status"

        elif leg.kind == "CROSSCHAIN_BRIDGE":
            br_key = (
                leg.chain_id or "",
                leg.dest_chain_id or "",
                leg.in_contract or "",
                leg.out_contract or "",
            )
            br_ladder = edge_data.bridge_ladders.get(br_key)
            br_tier = br_ladder.quote_for_input(current_amount) if br_ladder is not None else None
            if br_ladder is None or br_tier is None:
                bridge_reason = (
                    _BRIDGE_FAILURE_REASONS.get(
                        edge_data.bridge_ladder_failures.get(br_key, ""),
                        "no_bridge_route",
                    )
                    if br_ladder is None
                    else "no_bridge_route"
                )
                return _infeasible(
                    capital_usd,
                    bridge_reason,
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            if br_tier.estimated_seconds > max_single_bridge_seconds:
                return _infeasible(
                    capital_usd,
                    "bridge_latency_exceeded",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s + br_tier.estimated_seconds,
                    max_impact_pct=max_impact_pct,
                )
            transfer_tax = sec_in.effective_transfer_tax if sec_in is not None else 0.0
            out_amount = max(0.0, br_tier.to_amount_tokens * (1.0 - transfer_tax))
            if out_amount <= 0.0:
                return _infeasible(
                    capital_usd,
                    "zero_arrived_qty",
                    q_bought=q_bought,
                    q_arrived=q_arrived,
                    total_fixed_cost_usd=total_fixed_cost_usd,
                    leg_results=leg_results,
                    total_duration_s=total_duration_s,
                    max_impact_pct=max_impact_pct,
                )
            min_out_amount = out_amount * slippage_mult
            explicit_bridge_fee = max(0.0, float(br_tier.bridge_fee_usd))
            gas_fee_usd = max(0.0, float(br_tier.gas_cost_usd))
            total_fixed_cost_usd += explicit_bridge_fee + gas_fee_usd
            if explicit_bridge_fee > 0.0:
                trading_fee_usd = explicit_bridge_fee
            elif current_amount > br_tier.to_amount_tokens:
                token_px = _resolve_token_usd_price(leg.in_asset_id, leg.in_symbol, edge_data)
                if token_px > 0.0:
                    # Implied fee already deducted from to_amount_tokens; do NOT double-count in fixed cost
                    trading_fee_usd = max(
                        0.0,
                        (current_amount - br_tier.to_amount_tokens) * token_px - gas_fee_usd,
                    )
            est_sec = br_tier.estimated_seconds

        else:
            return _infeasible(capital_usd, f"unsupported_leg_kind:{leg.kind}")

        total_duration_s += est_sec
        if total_duration_s > max_total_path_duration_s:
            return _infeasible(
                capital_usd,
                "path_latency_exceeded",
                q_bought=q_bought,
                q_arrived=q_arrived,
                total_fixed_cost_usd=total_fixed_cost_usd,
                leg_results=leg_results,
                total_duration_s=total_duration_s,
                max_impact_pct=max_impact_pct,
            )

        max_impact_pct = max(max_impact_pct, impact_pct)
        if leg.out_asset_id == path.target_canonical_id and q_bought == 0.0:
            q_bought = out_amount
        if leg.in_asset_id == path.target_canonical_id:
            q_arrived = current_amount

        fee_usd = trading_fee_usd + gas_fee_usd + estimated_slippage_usd
        total_trading_fee_usd += trading_fee_usd
        total_gas_fee_usd += gas_fee_usd
        total_slippage_usd += estimated_slippage_usd

        leg_results.append(
            SimulatedLegResult(
                step=leg.step,
                kind=leg.kind,
                venue=leg.venue,
                chain_id=leg.chain_id,
                pair_or_route=leg.pair_or_route,
                in_asset=leg.in_symbol,
                out_asset=leg.out_symbol,
                in_contract=leg.in_contract,
                out_contract=leg.out_contract,
                in_decimals=leg.in_decimals,
                out_decimals=leg.out_decimals,
                in_amount=current_amount,
                out_amount=out_amount,
                min_out_amount=min_out_amount,
                fee_usd=fee_usd,
                trading_fee_usd=trading_fee_usd,
                gas_fee_usd=gas_fee_usd,
                estimated_slippage_usd=estimated_slippage_usd,
                estimated_seconds=est_sec,
                price_impact_pct=impact_pct,
                guard_note=guard_note,
            )
        )
        current_amount = out_amount

    v_out_usd = current_amount
    net_profit_usd = v_out_usd - capital_usd - total_fixed_cost_usd
    net_spread_pct = net_profit_usd / capital_usd

    return MultiHopSimulation(
        simulation=SpreadSimulation(
            capital_usd=capital_usd,
            feasible=True,
            q_bought=q_bought,
            q_arrived=q_arrived or q_bought,
            v_out_usd=v_out_usd,
            total_fixed_cost_usd=total_fixed_cost_usd,
            total_trading_fee_usd=total_trading_fee_usd,
            total_gas_fee_usd=total_gas_fee_usd,
            total_slippage_usd=total_slippage_usd,
            net_profit_usd=net_profit_usd,
            net_spread_pct=net_spread_pct,
        ),
        leg_results=leg_results,
        estimated_total_duration_s=total_duration_s,
        max_leg_price_impact_pct=max_impact_pct,
    )


def simulate_multihop_ladder(
    path: CandidatePath,
    edge_data: ResolvedEdgeData,
    *,
    ladder_usd: Sequence[float] = (100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0),
    max_single_bridge_seconds: int = 600,
    max_total_path_duration_s: int = 900,
    leg_slippage_guard_bps: int = 100,
) -> list[MultiHopSimulation]:
    """Run simulate_multihop_path across every USD capital tier in ladder_usd."""
    return [
        simulate_multihop_path(
            size_usd,
            path,
            edge_data,
            max_single_bridge_seconds=max_single_bridge_seconds,
            max_total_path_duration_s=max_total_path_duration_s,
            leg_slippage_guard_bps=leg_slippage_guard_bps,
        )
        for size_usd in ladder_usd
    ]
