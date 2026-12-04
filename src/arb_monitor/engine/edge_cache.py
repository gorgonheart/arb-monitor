"""Stage 2 intra-cycle edge cache and cross-cycle GoPlus security TTL cache."""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Sequence
from typing import Any, Literal

from arb_monitor.engine.multihop_sim import ResolvedEdgeData
from arb_monitor.models import (
    BridgeQuoteLadder,
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookSnapshot,
    SecurityReport,
)


def build_amm_reserve_fallback_ladder(
    *,
    chain_id: str,
    token_address: str,
    side: Literal["BUY", "SELL"],
    anchor_inputs: Sequence[float],
    spot_rate_out_per_in: float,
    in_token_usd: float,
    pool_liquidity_usd: float,
    estimated_gas_usd: float,
    haircut_bps: int = 50,
) -> DexQuoteLadder | None:
    """Build a conservative constant-product AMM reserve fallback ladder (capped at TIER_B)."""
    if pool_liquidity_usd <= 0.0 or spot_rate_out_per_in <= 0.0 or in_token_usd <= 0.0:
        return None
    reserve_in_usd = 0.5 * pool_liquidity_usd
    haircut_mult = max(0.0, 1.0 - max(0, haircut_bps) / 10_000.0)
    tiers: list[DexQuoteTier] = []
    for raw_in in anchor_inputs:
        amt_in = float(raw_in)
        if amt_in <= 0.0:
            continue
        dx_usd = amt_in * in_token_usd
        if dx_usd >= 0.5 * reserve_in_usd:
            continue
        price_impact_factor = reserve_in_usd / (reserve_in_usd + dx_usd)
        amount_out = amt_in * spot_rate_out_per_in * price_impact_factor * haircut_mult
        if amount_out <= 0.0:
            continue
        tiers.append(
            DexQuoteTier(
                amount_in=amt_in,
                amount_out=amount_out,
                gas_cost_usd=max(0.0, float(estimated_gas_usd)),
            )
        )
    if not tiers:
        return None
    tiers.sort(key=lambda tier: tier.amount_in)
    return DexQuoteLadder(
        chain_id=chain_id,
        token_address=token_address,
        side=side,
        tiers=tiers,
        quote_includes_dex_fee=False,
        is_amm_fallback=True,
    )


class GoPlusTTLCache:
    """Bounded cross-cycle TTL cache for non-None GoPlus SecurityReport lookups."""

    def __init__(self, ttl_s: float = 3600.0, max_entries: int = 4096) -> None:
        self.ttl_s = max(0.0, float(ttl_s))
        self.max_entries = max(0, int(max_entries))
        self._entries: OrderedDict[tuple[str, str], tuple[float, SecurityReport]] = OrderedDict()
        self.hits: int = 0
        self.misses: int = 0

    @property
    def size(self) -> int:
        return len(self._entries)

    def get(
        self,
        key: tuple[str, str],
        now_mono: float | None = None,
    ) -> tuple[bool, SecurityReport | None]:
        entry = self._entries.get(key)
        if entry is None:
            self.misses += 1
            return False, None
        expires_at, report = entry
        now = time.monotonic() if now_mono is None else float(now_mono)
        if self.ttl_s <= 0.0 or now > expires_at:
            self._entries.pop(key, None)
            self.misses += 1
            return False, None
        self.hits += 1
        return True, report

    def put(
        self,
        key: tuple[str, str],
        report: SecurityReport | None,
        now_mono: float | None = None,
    ) -> None:
        if report is None or self.ttl_s <= 0.0 or self.max_entries <= 0:
            return
        now = time.monotonic() if now_mono is None else float(now_mono)
        if key in self._entries:
            self._entries.pop(key, None)
        while len(self._entries) >= self.max_entries:
            self._entries.popitem(last=False)
        self._entries[key] = (now + self.ttl_s, report)


class Stage2EdgeCache:
    """Per-cycle memoization cache for CEX books, DEX pair ladders, bridges, and GoPlus."""

    def __init__(self) -> None:
        self.cex_books_usd: dict[tuple[str, str], OrderBookSnapshot] = {}
        self.cex_books_raw: dict[tuple[str, str], OrderBookSnapshot] = {}
        self.cex_vol_15m: dict[tuple[str, str], float] = {}
        self.dex_ladders: dict[tuple[str, str, str], DexQuoteLadder | None] = {}
        self.bridge_ladders: dict[tuple[str, str, str, str], BridgeQuoteLadder | None] = {}
        self.dex_ladder_failures: dict[tuple[str, str, str], str] = {}
        self.bridge_ladder_failures: dict[tuple[str, str, str, str], str] = {}
        self.wave_a_rejected_signatures: set[str] = set()
        self.security_by_contract: dict[tuple[str, str], SecurityReport | None] = {}
        self.token_parity: dict[tuple[str, str], Any] = {}
        self.cex_unit_basis: dict[tuple[str, str], str] = {}
        self.quote_usd_rates: dict[str, float] = {}
        self.token_prices_usd: dict[str, float] = {}
        self.swap_gas_by_chain: dict[str, float] = {}
        self.transfer_gas_by_chain: dict[str, float] = {}
        self.withdraw_fallback_by_chain: dict[str, float] = {}
        self._cex_fetched: set[tuple[str, str]] = set()
        self.hits: int = 0
        self.misses: int = 0

    @property
    def hit_rate(self) -> float:
        """Return cache hit ratio in [0.0, 1.0], or 0.0 when no edges were requested."""
        total = self.hits + self.misses
        return (self.hits / total) if total > 0 else 0.0

    def to_resolved_edge_data(self) -> ResolvedEdgeData:
        return ResolvedEdgeData(
            cex_books_usd=dict(self.cex_books_usd),
            cex_books_raw=dict(self.cex_books_raw),
            dex_ladders={k: v for k, v in self.dex_ladders.items() if v is not None},
            bridge_ladders={k: v for k, v in self.bridge_ladders.items() if v is not None},
            dex_ladder_failures=dict(self.dex_ladder_failures),
            bridge_ladder_failures=dict(self.bridge_ladder_failures),
            security_by_contract={
                k: v for k, v in self.security_by_contract.items() if v is not None
            },
            token_parity={
                k: v for k, v in self.token_parity.items() if v is not None
            },
            cex_unit_basis=dict(self.cex_unit_basis),
            quote_usd_rates=dict(self.quote_usd_rates),
            token_prices_usd=dict(self.token_prices_usd),
            swap_gas_by_chain=dict(self.swap_gas_by_chain),
            transfer_gas_by_chain=dict(self.transfer_gas_by_chain),
            withdraw_fallback_by_chain=dict(self.withdraw_fallback_by_chain),
        )
