"""Read-only M3 paper-execution drift simulator locking t0 entry and requoting exit at t_exit."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Literal

import httpx
import structlog

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings
from arb_monitor.engine.multihop_sim import _DEX_FAILURE_REASONS, _USD_STABLE_SYMBOLS
from arb_monitor.engine.spread_calc import _walk_asks_for_usd, _walk_bids_for_tokens
from arb_monitor.mapping.builder import load_mapping_parquet
from arb_monitor.mapping.chain_normalizer import ChainRegistry, normalize_contract_address
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    HandoffCycleSnapshot,
)
from arb_monitor.paper.models import (
    DecisionOutcome,
    PaperDecisionEvent,
    PaperTradeLegEval,
    PaperTradeRecord,
)
from arb_monitor.paper.storage import PaperTradeSink, append_paper_decision

_SETTLEMENT_KINDS = frozenset(
    {"ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT", "ONCHAIN_TRANSFER", "CROSSCHAIN_BRIDGE"}
)
DEFAULT_ROUTE_MAX_WAIT_S: dict[str, int] = {
    "CEX_CEX": 120,
    "CEX_DEX": 200,
    "DEX_CEX": 300,
    "DEX_DEX_CROSSCHAIN": 450,
    "MULTI_HOP": 600,
}


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _default_decimals_for_chain(chain_id: str) -> int:
    if chain_id == "solana:mainnet":
        return 9
    if chain_id == "tron:mainnet":
        return 6
    return 18


class PaperDriftSimulator:
    """Strictly read-only paper-execution drift simulator over M2 candidate packets."""

    def __init__(
        self,
        *,
        settings: AppSettings,
        chain_registry: ChainRegistry,
        cex_collectors: dict[str, CEXCollector],
        dex_quote: DexQuoteCollector,
        sink: PaperTradeSink,
        api_base_url: str | None = None,
        handoff_file: Path | None = None,
        allowed_tiers: Sequence[str] = ("TIER_A_TRIAL_EXEC",),
        capital_mode: Literal["trial", "optimal"] = "trial",
        min_repeat_interval_s: float = 300.0,
        max_concurrent_trades: int = 5,
        max_wait_s: int = 900,
        route_max_wait_s: Mapping[str, int] | None = None,
        atomic_reaction_delay_s: float = 3.0,
        mappings: Sequence[VenueAssetMapping] | None = None,
        security_by_contract: Mapping[tuple[str, str], SecurityReport] | None = None,
        fetch_candidates_fn: Callable[[], Awaitable[list[ExecutionCandidatePacket]]] | None = None,
        precheck_exit_before_entry: bool = True,
        max_per_canonical_per_cycle: int | None = 1,
        max_symbol_trades_per_hour: int | None = None,
        require_ai_verdict_for_tier_b: bool = True,
        enable_optimal_downsizing: bool = True,
        min_precheck_net_spread_pct: float | None = None,
        idle_heartbeat_minutes: float = 30.0,
        exit_unit_mismatch_min_ratio: float = 0.5,
        exit_unit_mismatch_max_ratio: float = 1.5,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self.settings = settings
        self.chain_registry = chain_registry
        self.cex_collectors = dict(cex_collectors)
        self.dex_quote = dex_quote
        self.sink = sink
        self.api_base_url = api_base_url.rstrip("/") if api_base_url else None
        self.handoff_file = Path(handoff_file) if handoff_file else None
        self.allowed_tiers = tuple(t.strip() for t in allowed_tiers if t and t.strip())
        self.capital_mode = capital_mode
        self.min_repeat_interval_s = max(0.0, float(min_repeat_interval_s))
        self.max_concurrent_trades = max(1, int(max_concurrent_trades))
        self.max_wait_s = max(1, int(max_wait_s))
        self.route_max_wait_s = {
            **DEFAULT_ROUTE_MAX_WAIT_S,
            **{k: max(1, int(v)) for k, v in (route_max_wait_s or {}).items()},
        }
        self.atomic_reaction_delay_s = max(0.0, float(atomic_reaction_delay_s))
        self._fetch_candidates_fn = fetch_candidates_fn
        self._sleep_fn = sleep_fn
        self._clock = clock
        self._logger = structlog.get_logger().bind(component="paper_drift_simulator")

        self.precheck_exit_before_entry = bool(precheck_exit_before_entry)
        self.max_per_canonical_per_cycle = (
            max(1, int(max_per_canonical_per_cycle))
            if max_per_canonical_per_cycle is not None
            else None
        )
        self.max_symbol_trades_per_hour = max(
            0,
            int(
                max_symbol_trades_per_hour
                if max_symbol_trades_per_hour is not None
                else settings.thresholds.max_symbol_trades_per_hour
            ),
        )
        self.require_ai_verdict_for_tier_b = bool(require_ai_verdict_for_tier_b)

        self.enable_optimal_downsizing = bool(enable_optimal_downsizing)
        self.min_precheck_net_spread_pct = (
            float(min_precheck_net_spread_pct)
            if min_precheck_net_spread_pct is not None
            else float(settings.thresholds.marginal_capacity_spread_pct)
        )

        self.in_flight_signatures: set[str] = set()
        self.in_flight_canonicals: set[str] = set()
        self.last_traded_at: dict[str, datetime] = {}
        self._symbol_admission_history: dict[str, list[datetime]] = {}
        self.idle_heartbeat_minutes = max(0.0, float(idle_heartbeat_minutes))
        self.exit_unit_mismatch_min_ratio = max(0.0, float(exit_unit_mismatch_min_ratio))
        self.exit_unit_mismatch_max_ratio = max(
            self.exit_unit_mismatch_min_ratio, float(exit_unit_mismatch_max_ratio)
        )
        self.precheck_rejected_count: int = 0
        self.downsized_count: int = 0
        self._semaphore = asyncio.Semaphore(self.max_concurrent_trades)

        resolved_mappings = list(mappings) if mappings is not None else self._try_load_mappings()
        self._decimals_by_contract: dict[tuple[str, str], int] = {}
        self._cex_multipliers: dict[tuple[str, str], Decimal] = {}
        for chain_id, c_info in self.chain_registry.chains.items():
            norm_qt = normalize_contract_address(chain_id, c_info.quote_token.address)
            self._decimals_by_contract[(chain_id, norm_qt)] = c_info.quote_token.decimals
        for m in resolved_mappings:
            if m.chain_id and m.contract_address:
                norm_c = normalize_contract_address(m.chain_id, m.contract_address)
                self._decimals_by_contract[(m.chain_id, norm_c)] = m.decimals
            if m.venue_type == "CEX" and m.venue_symbol:
                self._cex_multipliers[(m.venue_name, m.venue_symbol)] = m.unit_multiplier
        self._security_by_contract: dict[tuple[str, str], SecurityReport] = {
            (cid, normalize_contract_address(cid, addr)): rep
            for (cid, addr), rep in (security_by_contract or {}).items()
        }

    def _try_load_mappings(self) -> list[VenueAssetMapping]:
        mapping_path = self.sink.base_dir / "mapping" / "asset_mapping.parquet"
        if not mapping_path.exists():
            return []
        try:
            return load_mapping_parquet(mapping_path)
        except Exception:
            return []

    def _resolve_token_decimals(
        self,
        chain_id: str,
        contract: str | None,
        symbol: str,
    ) -> int:
        if contract:
            norm_c = normalize_contract_address(chain_id, contract)
            dec = self._decimals_by_contract.get((chain_id, norm_c))
            if dec is not None:
                return dec
        c_info = self.chain_registry.get_chain(chain_id)
        if c_info is not None and symbol.strip().upper() in _USD_STABLE_SYMBOLS:
            return c_info.quote_token.decimals
        return _default_decimals_for_chain(chain_id)

    async def fetch_candidates(self, *, limit: int = 20) -> list[ExecutionCandidatePacket]:
        """Fetch eligible candidate packets from callback, HTTP API, or handoff JSON."""
        if self._fetch_candidates_fn is not None:
            packets = await self._fetch_candidates_fn()
            if not self.allowed_tiers:
                return list(packets)[:limit]
            return [p for p in packets if p.handoff_tier in self.allowed_tiers][:limit]

        if self.api_base_url:
            tiers_param = ",".join(self.allowed_tiers) if self.allowed_tiers else ""
            async with httpx.AsyncClient(trust_env=False, timeout=10.0) as client:
                resp = await client.get(
                    f"{self.api_base_url}/api/v1/candidates/top",
                    params={"tiers": tiers_param, "limit": limit},
                )
                resp.raise_for_status()
                payload = resp.json()
            raw_list = payload.get("candidates") or []
            return [ExecutionCandidatePacket.model_validate(item) for item in raw_list]

        if self.handoff_file and self.handoff_file.exists():
            snap = HandoffCycleSnapshot.model_validate_json(
                self.handoff_file.read_text(encoding="utf-8")
            )
            source = snap.all_candidates if snap.all_candidates else snap.top_candidates
            filtered = [
                p
                for p in source
                if not self.allowed_tiers or p.handoff_tier in self.allowed_tiers
            ]
            filtered.sort(key=lambda p: (p.rank, -p.actionability_score))
            return filtered[:limit]

        return []

    @staticmethod
    def _split_legs(
        legs: Sequence[ExecutionLegSpec],
    ) -> tuple[list[ExecutionLegSpec], list[ExecutionLegSpec], list[ExecutionLegSpec]]:
        first_settlement_idx = next(
            (idx for idx, leg in enumerate(legs) if leg.kind in _SETTLEMENT_KINDS),
            None,
        )
        if first_settlement_idx is None:
            if not legs:
                return [], [], []
            return [legs[0]], [], list(legs[1:])

        entry_legs = list(legs[:first_settlement_idx])
        transit_end = first_settlement_idx
        while transit_end < len(legs) and legs[transit_end].kind in _SETTLEMENT_KINDS:
            transit_end += 1
        transit_legs = list(legs[first_settlement_idx:transit_end])
        exit_legs = list(legs[transit_end:])
        return entry_legs, transit_legs, exit_legs

    def _check_exit_unit_mismatch(
        self,
        leg: ExecutionLegSpec,
        current_amount: float,
        realized_out: float,
    ) -> str | None:
        if leg.in_amount <= 0.0 or leg.expected_out_amount <= 0.0 or current_amount <= 0.0:
            return None
        expected_out = leg.expected_out_amount * (current_amount / leg.in_amount)
        if expected_out <= 0.0:
            return None
        ratio = realized_out / expected_out
        if ratio < self.exit_unit_mismatch_min_ratio or ratio > self.exit_unit_mismatch_max_ratio:
            return "EXIT_UNIT_MISMATCH"
        return None

    async def _requote_exit_leg_detailed(
        self,
        leg: ExecutionLegSpec,
        current_amount: float,
        t_exit_ts: datetime,
    ) -> tuple[float, float, float, float, float, str | None]:
        """Re-fetch live liquidity at t_exit; return (out_amount, fixed_fee_usd, trading_fee_usd, gas_fee_usd, slippage_usd, failure_reason)."""
        scale_ratio = (current_amount / leg.in_amount) if leg.in_amount > 0.0 else 1.0
        expected_scaled = leg.expected_out_amount * scale_ratio

        if leg.kind in ("CEX_SPOT_SELL", "CEX_SPOT_BUY"):
            cex = self.cex_collectors.get(leg.venue)
            if cex is None:
                return 0.0, 0.0, 0.0, 0.0, 0.0, "missing_cex_collector"
            quote_sym = leg.pair_or_route.split("/", 1)[1].strip().upper() if "/" in leg.pair_or_route else "USDT"
            q_rate = (
                1.0
                if quote_sym in _USD_STABLE_SYMBOLS
                else cex.last_quote_usd_rates.get(quote_sym, 1.0)
            )
            mult = self._cex_multipliers.get((leg.venue, leg.pair_or_route), Decimal("1"))
            usd_book, raw_book, _ = await cex.fetch_raw_orderbook_and_vol15m(
                symbol=leg.pair_or_route,
                quote_usd_rate=q_rate,
                unit_multiplier=mult,
                now_ts=t_exit_ts,
            )
            is_usd_quote = (
                (leg.out_asset if leg.kind == "CEX_SPOT_SELL" else leg.in_asset).strip().upper()
                in _USD_STABLE_SYMBOLS
            )
            book = usd_book if is_usd_quote else raw_book
            if leg.kind == "CEX_SPOT_SELL":
                if book is None or not book.bids:
                    return 0.0, 0.0, 0.0, 0.0, 0.0, "insufficient_sell_liquidity"
                gross_out = _walk_bids_for_tokens(book.bids, current_amount)
                if gross_out is None or gross_out <= 0.0:
                    return 0.0, 0.0, 0.0, 0.0, 0.0, "insufficient_sell_liquidity"
                best_bid = max(lvl.price_usd for lvl in book.bids if lvl.price_usd > 0.0 and lvl.qty > 0.0)
                eff_px = gross_out / current_amount if current_amount > 0.0 else 0.0
                impact_pct = max(0.0, (best_bid - eff_px) / best_bid) if best_bid > 0.0 else 0.0
                out_usd_rate = 1.0 if is_usd_quote else q_rate
                notional_usd = gross_out * out_usd_rate
            else:
                if book is None or not book.asks:
                    return 0.0, 0.0, 0.0, 0.0, 0.0, "insufficient_buy_liquidity"
                gross_out = _walk_asks_for_usd(book.asks, current_amount)
                if gross_out is None or gross_out <= 0.0:
                    return 0.0, 0.0, 0.0, 0.0, 0.0, "insufficient_buy_liquidity"
                best_ask = min(lvl.price_usd for lvl in book.asks if lvl.price_usd > 0.0 and lvl.qty > 0.0)
                eff_px = current_amount / gross_out if gross_out > 0.0 else 0.0
                impact_pct = max(0.0, (eff_px - best_ask) / best_ask) if best_ask > 0.0 else 0.0
                in_usd_rate = 1.0 if is_usd_quote else q_rate
                notional_usd = current_amount * in_usd_rate
                out_usd_rate = (notional_usd / gross_out) if gross_out > 0.0 else 0.0

            realized_out = gross_out * (1.0 - cex.cfg.taker_fee)
            mismatch = self._check_exit_unit_mismatch(leg, current_amount, realized_out)
            if mismatch is not None:
                return 0.0, 0.0, 0.0, 0.0, 0.0, mismatch
            trading_fee_usd = max(0.0, notional_usd * cex.cfg.taker_fee)
            ob_slippage_usd = max(0.0, notional_usd * impact_pct)
            adverse_drift_usd = max(0.0, (expected_scaled - realized_out) * out_usd_rate) if out_usd_rate > 0.0 else 0.0
            realized_slippage_usd = max(ob_slippage_usd, adverse_drift_usd)
            # fixed_fee_usd remains 0.0 because taker_fee & book slippage are already deducted in realized_out
            return realized_out, 0.0, trading_fee_usd, 0.0, realized_slippage_usd, None

        if leg.kind == "DEX_SWAP":
            chain_id = leg.chain_id or ""
            chain_info = self.chain_registry.get_chain(chain_id)
            if chain_info is None or not leg.in_contract or not leg.out_contract:
                return 0.0, 0.0, 0.0, 0.0, 0.0, "insufficient_dex_liquidity"
            get_verified = getattr(self.dex_quote, "get_verified_decimals", None)
            cached_in_dec = (
                get_verified(chain_id, leg.in_contract) if callable(get_verified) else None
            )
            cached_out_dec = (
                get_verified(chain_id, leg.out_contract) if callable(get_verified) else None
            )
            in_dec = (
                cached_in_dec
                if cached_in_dec is not None
                else (
                    leg.in_decimals
                    if leg.in_decimals is not None
                    else self._resolve_token_decimals(chain_id, leg.in_contract, leg.in_asset)
                )
            )
            out_dec = (
                cached_out_dec
                if cached_out_dec is not None
                else (
                    leg.out_decimals
                    if leg.out_decimals is not None
                    else self._resolve_token_decimals(chain_id, leg.out_contract, leg.out_asset)
                )
            )
            side: Literal["BUY", "SELL"] = (
                "SELL" if leg.out_asset.strip().upper() in _USD_STABLE_SYMBOLS else "BUY"
            )
            ladder, reason = await self.dex_quote.fetch_pair_ladder_with_reason(
                chain_info,
                from_token=leg.in_contract,
                from_decimals=in_dec,
                to_token=leg.out_contract,
                to_decimals=out_dec,
                anchor_inputs=[current_amount],
                side=side,
            )
            tier = ladder.quote_for_input(current_amount) if ladder is not None else None
            if ladder is None or tier is None or tier.amount_out <= 0.0:
                mapped = (
                    _DEX_FAILURE_REASONS.get(reason or "", "insufficient_dex_liquidity")
                    if ladder is None
                    else "insufficient_dex_liquidity"
                )
                return 0.0, 0.0, 0.0, 0.0, 0.0, mapped
            extra_fee = 0.0 if ladder.quote_includes_dex_fee else 0.003
            sec_in = self._security_by_contract.get(
                (chain_id, normalize_contract_address(chain_id, leg.in_contract))
            )
            sec_out = self._security_by_contract.get(
                (chain_id, normalize_contract_address(chain_id, leg.out_contract))
            )
            buy_tax = (
                sec_out.buy_tax
                if (sec_out is not None and leg.out_asset.strip().upper() not in _USD_STABLE_SYMBOLS)
                else 0.0
            )
            sell_tax = (
                sec_in.sell_tax
                if (sec_in is not None and leg.in_asset.strip().upper() not in _USD_STABLE_SYMBOLS)
                else 0.0
            )
            realized_out = tier.amount_out * (1.0 - extra_fee) * (1.0 - buy_tax) * (1.0 - sell_tax)
            mismatch = self._check_exit_unit_mismatch(leg, current_amount, realized_out)
            if mismatch is not None:
                return 0.0, 0.0, 0.0, 0.0, 0.0, mismatch
            if tier.gas_cost_usd > 0.0:
                gas_usd = tier.gas_cost_usd
            elif leg.gas_fee_usd > 0.0:
                gas_usd = leg.gas_fee_usd
            elif leg.fee_usd > 0.0:
                gas_usd = leg.fee_usd
            else:
                gas_usd = float(chain_info.default_swap_gas_usd)

            out_is_usd = leg.out_asset.strip().upper() in _USD_STABLE_SYMBOLS
            in_is_usd = leg.in_asset.strip().upper() in _USD_STABLE_SYMBOLS
            notional_usd = tier.amount_out if out_is_usd else (current_amount if in_is_usd else 0.0)
            trading_fee_usd = notional_usd * (0.003 + buy_tax + sell_tax) if notional_usd > 0.0 else 0.0
            realized_slippage_usd = (
                max(0.0, expected_scaled - realized_out)
                if out_is_usd
                else max(0.0, leg.estimated_slippage_usd * scale_ratio)
            )
            return realized_out, gas_usd, trading_fee_usd, gas_usd, realized_slippage_usd, None

        if leg.kind in _SETTLEMENT_KINDS:
            gas_usd = leg.gas_fee_usd if leg.gas_fee_usd > 0.0 else leg.fee_usd
            return current_amount, gas_usd, leg.trading_fee_usd, gas_usd, 0.0, None

        return 0.0, 0.0, 0.0, 0.0, 0.0, f"unsupported_leg_kind:{leg.kind}"

    async def _requote_exit_leg(
        self,
        leg: ExecutionLegSpec,
        current_amount: float,
        t_exit_ts: datetime,
    ) -> tuple[float, float, str | None]:
        """Re-fetch live liquidity at t_exit for one leg; return (out_amount, fixed_fee_usd, failure_reason)."""
        out_amt, fixed_fee, _tf, _gf, _sl, fail = await self._requote_exit_leg_detailed(
            leg, current_amount, t_exit_ts
        )
        return out_amt, fixed_fee, fail

    async def execute_paper_trade(
        self,
        packet: ExecutionCandidatePacket,
        *,
        override_capital_usd: float | None = None,
        override_legs: Sequence[ExecutionLegSpec] | None = None,
        downsized_from_usd: float | None = None,
    ) -> PaperTradeRecord:
        """Lock t0 entry/transit legs, sleep transit duration, requote exit legs, and persist."""
        t0_ts = _ensure_utc(self._clock())
        use_trial = self.capital_mode == "trial" and bool(packet.trial_legs)
        if override_legs is not None:
            selected_legs = list(override_legs)
        else:
            selected_legs = packet.trial_legs if use_trial else packet.legs
        if override_capital_usd is not None and override_capital_usd > 0.0:
            capital_usd = float(override_capital_usd)
        else:
            capital_usd = (
                packet.recommended_trial_capital_usd if use_trial else packet.optimal_capital_usd
            )
        if capital_usd <= 0.0 and selected_legs:
            capital_usd = selected_legs[0].in_amount

        if (
            override_capital_usd is None
            and (not use_trial or not selected_legs or abs(capital_usd - packet.optimal_capital_usd) < 1e-6)
        ):
            predicted_net_profit_usd = packet.expected_net_profit_usd
            predicted_net_spread_pct = (
                predicted_net_profit_usd / capital_usd
                if capital_usd > 0.0
                else packet.expected_net_spread_pct
            )
        else:
            pred_fixed = sum(
                leg.fee_usd
                for leg in selected_legs
                if leg.kind not in ("CEX_SPOT_BUY", "CEX_SPOT_SELL")
            )
            pred_v_out = selected_legs[-1].expected_out_amount if selected_legs else capital_usd
            predicted_net_profit_usd = pred_v_out - capital_usd - pred_fixed
            predicted_net_spread_pct = (
                predicted_net_profit_usd / capital_usd if capital_usd > 0.0 else 0.0
            )

        entry_legs, transit_legs, exit_legs = self._split_legs(selected_legs)
        effective_wait_cap = min(
            self.max_wait_s,
            self.route_max_wait_s.get(packet.route_type, self.max_wait_s),
        )
        if transit_legs:
            transit_wait_s = float(min(effective_wait_cap, sum(l.estimated_seconds for l in transit_legs)))
        else:
            transit_wait_s = float(min(self.max_wait_s, self.atomic_reaction_delay_s))

        leg_evals: list[PaperTradeLegEval] = []
        fixed_cost_usd = 0.0
        current_amount = capital_usd

        for leg in entry_legs:
            current_amount = leg.expected_out_amount
            has_breakdown = (
                leg.trading_fee_usd > 0.0
                or leg.gas_fee_usd > 0.0
                or leg.estimated_slippage_usd > 0.0
            )
            if has_breakdown:
                leg_tf = leg.trading_fee_usd
                leg_gf = leg.gas_fee_usd
                leg_sl = leg.estimated_slippage_usd
            elif leg.kind in ("CEX_SPOT_BUY", "CEX_SPOT_SELL"):
                leg_tf, leg_gf, leg_sl = leg.fee_usd, 0.0, 0.0
            else:
                leg_tf, leg_gf, leg_sl = 0.0, leg.fee_usd, 0.0

            if leg.kind not in ("CEX_SPOT_BUY", "CEX_SPOT_SELL"):
                fixed_cost_usd += leg_gf if has_breakdown else leg.fee_usd
            leg_evals.append(
                PaperTradeLegEval(
                    step=leg.step,
                    kind=leg.kind,
                    venue=leg.venue,
                    chain_id=leg.chain_id,
                    pair_or_route=leg.pair_or_route,
                    phase="ENTRY_LOCKED",
                    in_amount=leg.in_amount,
                    predicted_out_amount=leg.expected_out_amount,
                    realized_out_amount=leg.expected_out_amount,
                    fee_usd=leg.fee_usd,
                    trading_fee_usd=leg_tf,
                    gas_fee_usd=leg_gf,
                    estimated_slippage_usd=leg_sl,
                    estimated_seconds=leg.estimated_seconds,
                    status="ok",
                )
            )

        for leg in transit_legs:
            current_amount = leg.expected_out_amount
            has_breakdown = (
                leg.trading_fee_usd > 0.0
                or leg.gas_fee_usd > 0.0
                or leg.estimated_slippage_usd > 0.0
            )
            if has_breakdown:
                leg_tf = leg.trading_fee_usd
                leg_gf = leg.gas_fee_usd
                leg_sl = leg.estimated_slippage_usd
            else:
                leg_tf, leg_gf, leg_sl = 0.0, leg.fee_usd, 0.0

            if leg.kind not in ("CEX_SPOT_BUY", "CEX_SPOT_SELL"):
                fixed_cost_usd += leg_gf if has_breakdown else leg.fee_usd
            leg_evals.append(
                PaperTradeLegEval(
                    step=leg.step,
                    kind=leg.kind,
                    venue=leg.venue,
                    chain_id=leg.chain_id,
                    pair_or_route=leg.pair_or_route,
                    phase="TRANSIT",
                    in_amount=leg.in_amount,
                    predicted_out_amount=leg.expected_out_amount,
                    realized_out_amount=leg.expected_out_amount,
                    fee_usd=leg.fee_usd,
                    trading_fee_usd=leg_tf,
                    gas_fee_usd=leg_gf,
                    estimated_slippage_usd=leg_sl,
                    estimated_seconds=leg.estimated_seconds,
                    status="ok",
                )
            )

        if transit_wait_s > 0.0:
            await self._sleep_fn(transit_wait_s)
        t_exit_ts = _ensure_utc(self._clock())

        exit_feasible = True
        exit_infeasible_reason: str | None = None
        exit_requote_t0 = time.perf_counter()
        ran_exit_requote = False
        for leg in exit_legs:
            if not exit_feasible:
                leg_evals.append(
                    PaperTradeLegEval(
                        step=leg.step,
                        kind=leg.kind,
                        venue=leg.venue,
                        chain_id=leg.chain_id,
                        pair_or_route=leg.pair_or_route,
                        phase="EXIT_REQUOTED",
                        in_amount=0.0,
                        predicted_out_amount=leg.expected_out_amount,
                        realized_out_amount=0.0,
                        fee_usd=0.0,
                        estimated_seconds=leg.estimated_seconds,
                        status="skipped_prior_exit_failure",
                    )
                )
                continue

            ran_exit_requote = True
            (
                out_amt,
                leg_fixed_fee,
                leg_trading_fee,
                leg_gas_fee,
                leg_slippage_usd,
                fail_reason,
            ) = await self._requote_exit_leg_detailed(leg, current_amount, t_exit_ts)
            if fail_reason is not None:
                exit_feasible = False
                exit_infeasible_reason = fail_reason
                leg_evals.append(
                    PaperTradeLegEval(
                        step=leg.step,
                        kind=leg.kind,
                        venue=leg.venue,
                        chain_id=leg.chain_id,
                        pair_or_route=leg.pair_or_route,
                        phase="EXIT_REQUOTED",
                        in_amount=current_amount,
                        predicted_out_amount=leg.expected_out_amount,
                        realized_out_amount=0.0,
                        fee_usd=0.0,
                        estimated_seconds=leg.estimated_seconds,
                        status=fail_reason,
                    )
                )
                current_amount = 0.0
            else:
                fixed_cost_usd += leg_fixed_fee
                total_leg_fee = leg_trading_fee + leg_gas_fee + leg_slippage_usd
                leg_evals.append(
                    PaperTradeLegEval(
                        step=leg.step,
                        kind=leg.kind,
                        venue=leg.venue,
                        chain_id=leg.chain_id,
                        pair_or_route=leg.pair_or_route,
                        phase="EXIT_REQUOTED",
                        in_amount=current_amount,
                        predicted_out_amount=leg.expected_out_amount,
                        realized_out_amount=out_amt,
                        fee_usd=total_leg_fee if total_leg_fee > 0.0 else (leg_fixed_fee if leg_fixed_fee > 0.0 else leg.fee_usd),
                        trading_fee_usd=leg_trading_fee,
                        gas_fee_usd=leg_gas_fee,
                        estimated_slippage_usd=leg_slippage_usd,
                        estimated_seconds=leg.estimated_seconds,
                        status="ok",
                    )
                )
                current_amount = out_amt

        exit_quote_rtt_ms = (
            round(max(0.0, (time.perf_counter() - exit_requote_t0) * 1000.0), 6)
            if ran_exit_requote
            else 0.0
        )
        if exit_feasible:
            realized_v_out_usd = current_amount
            realized_net_profit_usd = realized_v_out_usd - capital_usd - fixed_cost_usd
            realized_net_spread_pct = (
                realized_net_profit_usd / capital_usd if capital_usd > 0.0 else 0.0
            )
            drift_usd = realized_net_profit_usd - predicted_net_profit_usd
            drift_bps = (realized_net_spread_pct - predicted_net_spread_pct) * 10_000.0
        else:
            # Mark infeasible exits flat to entry capital so raw persisted rows never
            # inject phantom -100% principal losses into PnL or drift aggregations.
            realized_v_out_usd = capital_usd
            realized_net_profit_usd = 0.0
            realized_net_spread_pct = 0.0
            drift_usd = 0.0
            drift_bps = 0.0
        win = bool(exit_feasible and realized_net_profit_usd > 0.0)

        total_trading_fee_usd = round(sum(e.trading_fee_usd for e in leg_evals), 6)
        total_gas_fee_usd = round(sum(e.gas_fee_usd for e in leg_evals), 6)
        total_slippage_usd = round(sum(e.estimated_slippage_usd for e in leg_evals), 6)

        record = PaperTradeRecord(
            trade_id=f"paper-{uuid.uuid4().hex[:12]}",
            candidate_id=packet.candidate_id,
            path_signature=packet.path_signature,
            route_type=packet.route_type,
            target_canonical_id=packet.target_canonical_id,
            target_symbol=packet.target_symbol,
            handoff_tier=packet.handoff_tier,
            capital_mode="trial" if use_trial else "optimal",
            t0_ts=t0_ts,
            t_exit_ts=t_exit_ts,
            simulated_transit_s=transit_wait_s,
            capital_usd=capital_usd,
            predicted_net_spread_pct=predicted_net_spread_pct,
            predicted_net_profit_usd=predicted_net_profit_usd,
            realized_v_out_usd=realized_v_out_usd,
            realized_net_spread_pct=realized_net_spread_pct,
            realized_net_profit_usd=realized_net_profit_usd,
            drift_usd=drift_usd,
            drift_bps=drift_bps,
            exit_quote_rtt_ms=exit_quote_rtt_ms,
            exit_feasible=exit_feasible,
            exit_infeasible_reason=exit_infeasible_reason,
            win=win,
            wallet_status_verified=bool(packet.wallet_status_verified),
            ai_verdict=packet.ai_verdict,
            downsized_from_usd=downsized_from_usd,
            total_trading_fee_usd=total_trading_fee_usd,
            total_gas_fee_usd=total_gas_fee_usd,
            total_slippage_usd=total_slippage_usd,
            legs_json=json.dumps([e.model_dump(mode="json") for e in leg_evals]),
        )
        await self.sink.write_trade(record)
        return record

    def _requested_capital_usd(self, packet: ExecutionCandidatePacket) -> float:
        use_trial = self.capital_mode == "trial" and bool(packet.trial_legs)
        selected_legs = packet.trial_legs if use_trial else packet.legs
        capital_usd = (
            packet.recommended_trial_capital_usd if use_trial else packet.optimal_capital_usd
        )
        if capital_usd <= 0.0 and selected_legs:
            capital_usd = selected_legs[0].in_amount
        return float(capital_usd)

    def _resolve_downsize_ladder(
        self,
        packet: ExecutionCandidatePacket,
        requested_capital_usd: float,
    ) -> list[float]:
        sizes: list[float] = [requested_capital_usd]
        if self.capital_mode == "optimal" and self.enable_optimal_downsizing:
            extras: list[float] = []
            if packet.capacity is not None:
                for sim in packet.capacity.simulations:
                    if sim.feasible and 0.0 < sim.capital_usd < requested_capital_usd - 1e-6:
                        extras.append(float(sim.capital_usd))
            for ladder_cap in self.settings.thresholds.ladder_sizes_usd:
                if 0.0 < ladder_cap < requested_capital_usd - 1e-6:
                    extras.append(float(ladder_cap))
            if 0.0 < packet.recommended_trial_capital_usd < requested_capital_usd - 1e-6:
                extras.append(float(packet.recommended_trial_capital_usd))
            for cap in sorted(extras, reverse=True):
                if all(abs(cap - existing) > 1e-6 for existing in sizes):
                    sizes.append(cap)
        return sizes

    @staticmethod
    def _scale_legs_for_capital(
        packet: ExecutionCandidatePacket,
        target_capital_usd: float,
    ) -> list[ExecutionLegSpec]:
        if (
            packet.trial_legs
            and abs(target_capital_usd - packet.recommended_trial_capital_usd) <= 1e-6
        ):
            return list(packet.trial_legs)
        if packet.legs and abs(target_capital_usd - packet.optimal_capital_usd) <= 1e-6:
            return list(packet.legs)
        base_legs = packet.legs if packet.legs else packet.trial_legs
        if not base_legs:
            return []
        base_cap = base_legs[0].in_amount if base_legs[0].in_amount > 0.0 else packet.optimal_capital_usd
        if base_cap <= 0.0:
            return list(base_legs)
        scale = target_capital_usd / base_cap
        scaled: list[ExecutionLegSpec] = []
        for leg in base_legs:
            fee_usd = (
                leg.fee_usd * scale
                if leg.kind in ("CEX_SPOT_BUY", "CEX_SPOT_SELL")
                else leg.fee_usd
            )
            scaled.append(
                leg.model_copy(
                    update={
                        "in_amount": leg.in_amount * scale,
                        "expected_out_amount": leg.expected_out_amount * scale,
                        "min_out_amount": leg.min_out_amount * scale,
                        "fee_usd": fee_usd,
                    }
                )
            )
        return scaled

    async def _precheck_and_size_entry(
        self,
        packet: ExecutionCandidatePacket,
        now: datetime,
    ) -> tuple[bool, float | None, list[ExecutionLegSpec] | None, float | None, str | None]:
        """Verify live exit feasibility and (for optimal mode) downsize on thin-pool slippage backlash."""
        requested_cap = self._requested_capital_usd(packet)
        ladder = self._resolve_downsize_ladder(packet, requested_cap)
        last_reason: str | None = None
        last_spread: float | None = None

        for idx, candidate_cap in enumerate(ladder):
            legs = self._scale_legs_for_capital(packet, candidate_cap)
            entry_legs, transit_legs, exit_legs = self._split_legs(legs)
            if not exit_legs:
                return True, candidate_cap, legs, None, None

            fixed_cost_usd = 0.0
            current_amount = candidate_cap
            for leg in entry_legs:
                current_amount = leg.expected_out_amount
                if leg.kind not in ("CEX_SPOT_BUY", "CEX_SPOT_SELL"):
                    fixed_cost_usd += leg.fee_usd
            for leg in transit_legs:
                current_amount = leg.expected_out_amount
                if leg.kind not in ("CEX_SPOT_BUY", "CEX_SPOT_SELL"):
                    fixed_cost_usd += leg.fee_usd

            leg_failed = False
            for leg in exit_legs:
                out_amt, leg_fixed_fee, fail_reason = await self._requote_exit_leg(
                    leg, current_amount, now
                )
                if fail_reason is not None:
                    last_reason = fail_reason
                    leg_failed = True
                    break
                fixed_cost_usd += leg_fixed_fee
                current_amount = out_amt

            if leg_failed:
                continue

            eff_entry_cap = (
                entry_legs[0].in_amount
                if (entry_legs and entry_legs[0].in_amount > 0.0)
                else candidate_cap
            )
            live_net_profit = current_amount - eff_entry_cap - fixed_cost_usd
            live_net_spread = live_net_profit / eff_entry_cap if eff_entry_cap > 0.0 else 0.0
            last_spread = live_net_spread

            if (
                self.capital_mode == "optimal"
                and self.enable_optimal_downsizing
                and live_net_spread < self.min_precheck_net_spread_pct
            ):
                last_reason = "precheck_spread_below_marginal"
                continue

            return True, candidate_cap, legs, live_net_spread, None

        return False, None, None, last_spread, last_reason

    def _record_decision(
        self,
        *,
        now: datetime,
        packet: ExecutionCandidatePacket,
        requested_capital_usd: float,
        outcome: DecisionOutcome,
        admitted_capital_usd: float | None = None,
        reason: str | None = None,
        precheck_net_spread_pct: float | None = None,
    ) -> None:
        event = PaperDecisionEvent(
            ts=now,
            candidate_id=packet.candidate_id,
            path_signature=packet.path_signature,
            target_canonical_id=packet.target_canonical_id,
            target_symbol=packet.target_symbol,
            handoff_tier=packet.handoff_tier,
            ai_verdict=packet.ai_verdict,
            capital_mode=self.capital_mode,
            requested_capital_usd=requested_capital_usd,
            admitted_capital_usd=admitted_capital_usd,
            outcome=outcome,
            reason=reason,
            precheck_net_spread_pct=precheck_net_spread_pct,
        )
        append_paper_decision(self.sink.base_dir, event)
        self._logger.info(
            "paper_entry_decision",
            outcome=outcome,
            candidate_id=packet.candidate_id,
            canonical_id=packet.target_canonical_id,
            symbol=packet.target_symbol,
            tier=packet.handoff_tier,
            ai_verdict=packet.ai_verdict,
            requested_capital_usd=requested_capital_usd,
            admitted_capital_usd=admitted_capital_usd,
            reason=reason,
        )

    async def _run_guarded_trade(
        self,
        packet: ExecutionCandidatePacket,
        *,
        override_capital_usd: float | None = None,
        override_legs: Sequence[ExecutionLegSpec] | None = None,
        downsized_from_usd: float | None = None,
    ) -> PaperTradeRecord:
        try:
            async with self._semaphore:
                return await self.execute_paper_trade(
                    packet,
                    override_capital_usd=override_capital_usd,
                    override_legs=override_legs,
                    downsized_from_usd=downsized_from_usd,
                )
        finally:
            self.in_flight_signatures.discard(packet.path_signature)
            self.in_flight_canonicals.discard(packet.target_canonical_id)

    async def poll_and_simulate_once(self, *, max_new_trades: int | None = None) -> list[PaperTradeRecord]:
        """Poll candidates once, enforce AI/canonical/precheck guards, and simulate eligible trades."""
        now = _ensure_utc(self._clock())
        candidates = sorted(
            await self.fetch_candidates(),
            key=lambda p: (-p.actionability_score, p.rank),
        )
        to_run: list[tuple[ExecutionCandidatePacket, float | None, list[ExecutionLegSpec] | None, float | None]] = []
        cycle_canonical_counts: dict[str, int] = {}

        for pkt in candidates:
            req_cap = self._requested_capital_usd(pkt)
            if (
                self.require_ai_verdict_for_tier_b
                and pkt.handoff_tier == "TIER_B_AI_AUDIT_FIRST"
                and pkt.ai_verdict != "OPPORTUNITY"
            ):
                self._record_decision(
                    now=now,
                    packet=pkt,
                    requested_capital_usd=req_cap,
                    outcome="REJECTED_AI_VERDICT",
                    reason=f"tier_b_ai_verdict:{pkt.ai_verdict}",
                )
                continue
            sig = pkt.path_signature
            if sig in self.in_flight_signatures:
                self._record_decision(
                    now=now,
                    packet=pkt,
                    requested_capital_usd=req_cap,
                    outcome="REJECTED_IN_FLIGHT",
                    reason="path_in_flight",
                )
                continue
            prev_ts = self.last_traded_at.get(sig)
            if prev_ts is not None and (now - prev_ts).total_seconds() < self.min_repeat_interval_s:
                self._record_decision(
                    now=now,
                    packet=pkt,
                    requested_capital_usd=req_cap,
                    outcome="REJECTED_COOLDOWN",
                    reason="repeat_cooldown",
                )
                continue
            cid = pkt.target_canonical_id
            if self.max_per_canonical_per_cycle is not None:
                if cid in self.in_flight_canonicals or (
                    cycle_canonical_counts.get(cid, 0) >= self.max_per_canonical_per_cycle
                ):
                    self._record_decision(
                        now=now,
                        packet=pkt,
                        requested_capital_usd=req_cap,
                        outcome="REJECTED_CANONICAL_DEDUP",
                        reason="per_canonical_cap",
                    )
                    continue
            sym_key = pkt.target_symbol.strip().upper()
            if self.max_symbol_trades_per_hour > 0 and sym_key:
                cutoff_1h = now - timedelta(hours=1)
                recent_sym = [
                    ts_prev
                    for ts_prev in self._symbol_admission_history.get(sym_key, ())
                    if ts_prev > cutoff_1h
                ]
                self._symbol_admission_history[sym_key] = recent_sym
                if len(recent_sym) >= self.max_symbol_trades_per_hour:
                    self._record_decision(
                        now=now,
                        packet=pkt,
                        requested_capital_usd=req_cap,
                        outcome="REJECTED_SYMBOL_CONCENTRATION",
                        reason=f"hourly_symbol_cap:{self.max_symbol_trades_per_hour}",
                    )
                    continue
            if len(self.in_flight_signatures) >= self.max_concurrent_trades or (
                max_new_trades is not None and len(to_run) >= max_new_trades
            ):
                self._record_decision(
                    now=now,
                    packet=pkt,
                    requested_capital_usd=req_cap,
                    outcome="REJECTED_MAX_CONCURRENT",
                    reason="concurrency_cap",
                )
                continue

            override_cap: float | None = None
            override_legs: list[ExecutionLegSpec] | None = None
            downsized_from: float | None = None
            precheck_spread: float | None = None
            if self.precheck_exit_before_entry:
                ok, admitted_cap, admitted_legs, precheck_spread, precheck_reason = (
                    await self._precheck_and_size_entry(pkt, now)
                )
                if not ok:
                    self.precheck_rejected_count += 1
                    self.last_traded_at[sig] = now
                    self._record_decision(
                        now=now,
                        packet=pkt,
                        requested_capital_usd=req_cap,
                        outcome="REJECTED_EXIT_PRECHECK",
                        reason=precheck_reason,
                        precheck_net_spread_pct=precheck_spread,
                    )
                    continue
                if admitted_cap is not None and admitted_cap < req_cap - 1e-6:
                    override_cap = admitted_cap
                    override_legs = admitted_legs
                    downsized_from = req_cap
                    self.downsized_count += 1

            self.in_flight_signatures.add(sig)
            if self.max_per_canonical_per_cycle is not None:
                self.in_flight_canonicals.add(cid)
                cycle_canonical_counts[cid] = cycle_canonical_counts.get(cid, 0) + 1
            self.last_traded_at[sig] = now
            if self.max_symbol_trades_per_hour > 0 and sym_key:
                self._symbol_admission_history.setdefault(sym_key, []).append(now)
            admitted_final_cap = override_cap if override_cap is not None else req_cap
            self._record_decision(
                now=now,
                packet=pkt,
                requested_capital_usd=req_cap,
                admitted_capital_usd=admitted_final_cap,
                outcome="ADMITTED_DOWNSIZED" if downsized_from is not None else "ADMITTED",
                precheck_net_spread_pct=precheck_spread,
            )
            to_run.append((pkt, override_cap, override_legs, downsized_from))

        if not to_run:
            return []

        results = await asyncio.gather(
            *(
                self._run_guarded_trade(
                    pkt,
                    override_capital_usd=ocap,
                    override_legs=olegs,
                    downsized_from_usd=dfrom,
                )
                for pkt, ocap, olegs, dfrom in to_run
            ),
            return_exceptions=True,
        )
        records: list[PaperTradeRecord] = []
        for res in results:
            if isinstance(res, BaseException):
                self._logger.warning("paper_trade_execution_failed", error=str(res))
                continue
            records.append(res)
        return records

    async def run_loop(
        self,
        *,
        poll_interval_s: float = 10.0,
        max_trades: int | None = None,
        max_duration_hours: float | None = None,
        max_polls: int | None = None,
    ) -> list[PaperTradeRecord]:
        """Continuously poll and run paper trades until max_trades, max_polls, or max_duration_hours."""
        start_mono = time.monotonic()
        max_dur_s = (max_duration_hours * 3600.0) if (max_duration_hours and max_duration_hours > 0) else None
        all_records: list[PaperTradeRecord] = []
        last_activity_ts = _ensure_utc(self._clock())
        last_heartbeat_ts = last_activity_ts
        polls_done = 0

        while True:
            remaining = (max_trades - len(all_records)) if max_trades is not None else None
            if remaining is not None and remaining <= 0:
                break
            if max_polls is not None and polls_done >= max_polls:
                break
            if max_dur_s is not None and (time.monotonic() - start_mono) >= max_dur_s:
                break

            try:
                batch = await self.poll_and_simulate_once(max_new_trades=remaining)
                polls_done += 1
                now_ts = _ensure_utc(self._clock())
                if batch:
                    all_records.extend(batch)
                    last_activity_ts = now_ts
                    last_heartbeat_ts = now_ts
                elif self.idle_heartbeat_minutes > 0.0:
                    idle_min = (now_ts - last_activity_ts).total_seconds() / 60.0
                    since_hb_min = (now_ts - last_heartbeat_ts).total_seconds() / 60.0
                    if idle_min >= self.idle_heartbeat_minutes and since_hb_min >= self.idle_heartbeat_minutes:
                        self._logger.info(
                            "paper_idle_heartbeat",
                            capital_mode=self.capital_mode,
                            idle_minutes=round(idle_min, 1),
                            total_trades=len(all_records),
                            precheck_rejected_count=self.precheck_rejected_count,
                            downsized_count=self.downsized_count,
                        )
                        last_heartbeat_ts = now_ts
            except Exception as exc:
                polls_done += 1
                self._logger.warning("paper_poll_failed", error=str(exc))

            if max_trades is not None and len(all_records) >= max_trades:
                break
            if max_polls is not None and polls_done >= max_polls:
                break
            if max_dur_s is not None and (time.monotonic() - start_mono) >= max_dur_s:
                break
            await self._sleep_fn(max(0.1, float(poll_interval_s)))

        return all_records
