"""Stage 1 extensible hub-constrained multi-hop arbitrage path graph engine."""

import math
import statistics
import time
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from statistics import median
from typing import Any

from arb_monitor.mapping.chain_normalizer import ChainRegistry, normalize_contract_address
from arb_monitor.models.analysis import RouteType
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote
from arb_monitor.models.path import CandidatePath, LegKind, PathLegSpec

_USD_ANCHOR_SYMBOLS = frozenset({"USDT", "USDC", "USD", "FDUSD", "DAI", "USDE", "USDD"})
_TRANSFORM_KINDS = frozenset({"CEX_SPOT_BUY", "CEX_SPOT_SELL", "DEX_SWAP", "CROSSCHAIN_BRIDGE"})
_ANCHOR_NODE = ("ANCHOR", "USD")


@dataclass(slots=True)
class _GraphEdge:
    src: tuple[str, str]
    dst: tuple[str, str]
    kind: LegKind
    venue: str
    chain_id: str | None
    dest_chain_id: str | None
    dest_venue: str | None
    pair_or_route: str
    in_asset_id: str
    out_asset_id: str
    in_symbol: str
    out_symbol: str
    in_contract: str | None
    out_contract: str | None
    in_decimals: int
    out_decimals: int
    coarse_rate: float
    fee_rate: float
    fixed_fee_tokens: float
    min_amount_tokens: float
    estimated_gas_usd: float
    estimated_seconds: int
    wallet_status_verified: bool
    pool_liquidity_usd: float | None
    vol_15m_usd: float
    usd_gain_ratio: float = 1.0


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def select_active_hub_ids(
    quotes: Sequence[CoarseQuote],
    mappings: Sequence[VenueAssetMapping],
    *,
    core_hub_symbols: Sequence[str],
    enable_dynamic_hubs: bool = True,
    hub_min_volume_24h_usd: float = 5_000_000.0,
    hub_min_dex_liquidity_usd: float = 500_000.0,
    max_dynamic_hubs: int = 20,
) -> set[str]:
    """Return canonical IDs of core hubs plus dynamically promoted high-liquidity hubs."""
    core_symbols = {s.strip().upper() for s in core_hub_symbols if s and s.strip()}
    hub_ids: set[str] = set()

    for m in mappings:
        if (
            m.base_symbol.strip().upper() in core_symbols
            or m.venue_symbol.strip().upper() in core_symbols
        ):
            hub_ids.add(m.canonical_id)

    for q in quotes:
        if q.symbol.strip().upper() in core_symbols:
            hub_ids.add(q.canonical_id)

    if not enable_dynamic_hubs or max_dynamic_hubs <= 0:
        return hub_ids

    by_cid: dict[str, list[CoarseQuote]] = defaultdict(list)
    for q in quotes:
        if q.canonical_id not in hub_ids:
            by_cid[q.canonical_id].append(q)

    promoted: list[tuple[float, str]] = []
    for cid, cquotes in by_cid.items():
        venues = {q.venue_key for q in cquotes}
        chains = {q.chain_id for q in cquotes if q.chain_id}
        if len(venues) < 2 and len(chains) < 2:
            continue
        total_vol = sum(max(0.0, q.volume_24h_usd) for q in cquotes)
        if total_vol < hub_min_volume_24h_usd:
            continue
        dex_quotes = [q for q in cquotes if q.venue_type == "DEX"]
        max_dex_liq = max((q.liquidity_usd or 0.0) for q in dex_quotes) if dex_quotes else 0.0
        if dex_quotes and max_dex_liq < hub_min_dex_liquidity_usd:
            continue
        promoted.append((max_dex_liq + total_vol, cid))

    promoted.sort(key=lambda item: item[0], reverse=True)
    for _, cid in promoted[:max_dynamic_hubs]:
        hub_ids.add(cid)

    return hub_ids


def _dedup_quotes(
    quotes: Sequence[CoarseQuote],
    *,
    min_dex_liquidity_usd: float,
    min_volume_24h_usd: float,
) -> list[CoarseQuote]:
    best: dict[tuple[str, str, str, str, str], CoarseQuote] = {}
    for q in quotes:
        if q.price_usd <= 0.0 or q.volume_24h_usd < min_volume_24h_usd:
            continue
        if q.venue_type == "DEX" and (q.liquidity_usd or 0.0) < min_dex_liquidity_usd:
            continue
        if q.venue_type == "DEX":
            key = (q.canonical_id, "DEX", q.venue_name, q.chain_id or "", "")
        else:
            key = (q.canonical_id, "CEX", q.venue_name, "", q.pool_or_pair)
        existing = best.get(key)
        if existing is None:
            best[key] = q
            continue
        score_new = (q.liquidity_usd or 0.0) if q.venue_type == "DEX" else q.volume_24h_usd
        score_old = (existing.liquidity_usd or 0.0) if existing.venue_type == "DEX" else existing.volume_24h_usd
        if score_new > score_old:
            best[key] = q
    return list(best.values())


def _resolve_chain_contract(
    mappings: Sequence[VenueAssetMapping],
    canonical_id: str,
    chain_id: str,
) -> tuple[str, int] | None:
    for m in mappings:
        if (
            m.canonical_id == canonical_id
            and m.chain_id == chain_id
            and m.venue_type == "DEX"
            and m.contract_address.strip()
        ):
            return normalize_contract_address(chain_id, m.contract_address), m.decimals
    for m in mappings:
        if m.canonical_id == canonical_id and m.chain_id == chain_id and m.contract_address.strip():
            return normalize_contract_address(chain_id, m.contract_address), m.decimals
    return None


def _evaluate_coarse_path(
    edges: Sequence[_GraphEdge],
    ref_capital_usd: float = 500.0,
) -> tuple[float, float] | None:
    amt = ref_capital_usd
    gas_total = 0.0
    raw_mult = 1.0
    for edge in edges:
        if edge.kind in ("CEX_SPOT_BUY", "CEX_SPOT_SELL", "DEX_SWAP"):
            amt *= edge.coarse_rate
            gas_total += edge.estimated_gas_usd
            fee_free_rate = edge.coarse_rate / max(1e-9, 1.0 - edge.fee_rate)
            raw_mult *= fee_free_rate
        elif edge.kind == "ONCHAIN_WITHDRAW":
            if amt < edge.min_amount_tokens:
                return None
            amt = max(0.0, amt - edge.fixed_fee_tokens)
            gas_total += edge.estimated_gas_usd
        elif edge.kind == "ONCHAIN_DEPOSIT":
            gas_total += edge.estimated_gas_usd
        elif edge.kind == "CROSSCHAIN_BRIDGE":
            amt *= edge.coarse_rate
            gas_total += edge.estimated_gas_usd
        if amt <= 0.0:
            return None

    net_spread = (amt - gas_total - ref_capital_usd) / ref_capital_usd
    raw_spread = raw_mult - 1.0
    return net_spread, raw_spread


def _infer_route_type(edges: Sequence[_GraphEdge], hop_count: int) -> RouteType:
    has_bridge = any(e.kind == "CROSSCHAIN_BRIDGE" for e in edges)
    first = edges[0]
    last = edges[-1]
    if hop_count == 2 and not has_bridge:
        if first.kind == "CEX_SPOT_BUY" and last.kind == "CEX_SPOT_SELL":
            return "CEX_CEX"
        if first.kind == "CEX_SPOT_BUY" and last.kind == "DEX_SWAP":
            return "CEX_DEX"
        if first.kind == "DEX_SWAP" and last.kind == "CEX_SPOT_SELL":
            return "DEX_CEX"
    if hop_count == 3 and has_bridge and first.kind == "DEX_SWAP" and last.kind == "DEX_SWAP":
        return "DEX_DEX_CROSSCHAIN"
    return "MULTI_HOP"


def _stage1_priority_score(path: CandidatePath) -> float:
    """Compute liquidity- and wallet-weighted Stage 1 priority score capped at 100% spread."""
    capped_spread = min(1.0, max(0.0, path.coarse_net_spread_pct))
    dex_liqs = [
        leg.pool_liquidity_usd
        for leg in path.legs
        if leg.kind == "DEX_SWAP"
        and leg.pool_liquidity_usd is not None
        and leg.pool_liquidity_usd > 0.0
    ]
    liq_usd = min(dex_liqs) if dex_liqs else 50_000.0
    liq_factor = math.log1p(max(0.0, liq_usd))
    transfer_legs = [
        leg for leg in path.legs if leg.kind in ("ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT")
    ]
    wallet_mult = (
        1.25
        if (not transfer_legs or all(leg.wallet_status_verified for leg in transfer_legs))
        else 0.75
    )
    return capped_spread * liq_factor * wallet_mult


_DOMINANCE_USD_STABLES = frozenset({"USDT", "USDC", "FDUSD", "DAI", "USD", "USDE", "USDS"})


def _primary_dex_chain(path: CandidatePath) -> str | None:
    for leg in path.legs:
        if leg.kind == "DEX_SWAP" and leg.chain_id:
            return leg.chain_id
    return None


def _is_direct_same_chain_stable_exit(path: CandidatePath) -> bool:
    if not path.legs:
        return False
    last = path.legs[-1]
    if last.kind != "DEX_SWAP" or not last.chain_id:
        return False
    if last.out_symbol.strip().upper() not in _DOMINANCE_USD_STABLES:
        return False
    return not any(leg.kind == "ONCHAIN_DEPOSIT" for leg in path.legs)


def _is_trailing_cex_multihop(path: CandidatePath) -> bool:
    if len(path.legs) < 3:
        return False
    last = path.legs[-1]
    prev = path.legs[-2]
    return (
        last.kind == "CEX_SPOT_SELL"
        and prev.kind == "ONCHAIN_DEPOSIT"
        and any(leg.kind == "DEX_SWAP" for leg in path.legs[:-2])
    )


def prune_dominated_multihop_paths(
    paths: Sequence[CandidatePath],
    *,
    latency_hurdle_bps_per_s: float = 1.0,
) -> tuple[list[CandidatePath], int]:
    """Prune trailing-CEX multi-hop exits dominated by a same-chain direct stablecoin DEX exit."""
    if not paths or latency_hurdle_bps_per_s < 0.0:
        return list(paths), 0

    best_direct: dict[tuple[str, str, str], CandidatePath] = {}
    for p in paths:
        if not _is_direct_same_chain_stable_exit(p):
            continue
        chain_id = _primary_dex_chain(p)
        if not chain_id:
            continue
        key = (p.target_canonical_id, p.entry_venue.lower(), chain_id)
        prev = best_direct.get(key)
        if prev is None or p.coarse_net_spread_pct > prev.coarse_net_spread_pct:
            best_direct[key] = p

    if not best_direct:
        return list(paths), 0

    kept: list[CandidatePath] = []
    pruned = 0
    for p in paths:
        if _is_trailing_cex_multihop(p):
            chain_id = _primary_dex_chain(p)
            if chain_id:
                direct = best_direct.get((p.target_canonical_id, p.entry_venue.lower(), chain_id))
                if direct is not None:
                    extra_s = max(0, p.estimated_total_duration_s - direct.estimated_total_duration_s)
                    hurdle = extra_s * (latency_hurdle_bps_per_s / 10_000.0)
                    if p.coarse_net_spread_pct <= direct.coarse_net_spread_pct + hurdle:
                        pruned += 1
                        continue
        kept.append(p)
    return kept, pruned


DEFAULT_LEGACY_CONTRACT_DENYLIST: tuple[str, ...] = (
    # Legacy 2017 ERC-20 BNB on Ethereum (unbridgeable/depegged ~8.2% vs OKX BNB)
    "eip155:1:0xb8c77482e45f1f44de1745f52c74426c631bdd52",
    # Legacy ETH/BSC Wrapped TONCOIN (official TON bridge permanently sunset 2026-09-01)
    "eip155:1:0x582d872a1b094fc48f5de31d3b73f2d9be47def1",
    "eip155:56:0x76a797a59ba2c17726896976b7b3747bfd1d220f",
)


def discover_multihop_paths(
    quotes: Sequence[CoarseQuote],
    mappings: Sequence[VenueAssetMapping],
    chain_registry: ChainRegistry,
    *,
    cex_taker_fees: dict[str, float],
    core_hub_symbols: Sequence[str],
    enable_dynamic_hubs: bool = True,
    hub_min_volume_24h_usd: float = 5_000_000.0,
    hub_min_dex_liquidity_usd: float = 500_000.0,
    max_dynamic_hubs: int = 20,
    max_transform_hops: int = 4,
    max_total_legs: int = 6,
    min_coarse_net_spread_pct: float = 0.12,
    min_dex_liquidity_usd: float = 5000.0,
    min_volume_24h_usd: float = 10000.0,
    max_total_path_duration_s: int = 900,
    max_paths: int = 25,
    max_paths_per_target: int = 3,
    venue_transfer_timings: dict[tuple[str, str | None], tuple[int, int]] | None = None,
    gas_oracle: Any | None = None,
    max_search_seconds: float | None = 25.0,
    contract_denylist: Sequence[str] | None = None,
    max_hub_dex_cex_deviation_pct: float = 0.03,
    search_stats: dict[str, Any] | None = None,
    _clock: Callable[[], float] = time.monotonic,
    _deadline_check_interval: int = 256,
    _enable_branch_and_bound: bool = True,
) -> list[CandidatePath]:
    """Discover bounded USD-anchored multi-hop arbitrage cycles across CEX, DEX, and bridges."""
    clean_quotes = _dedup_quotes(
        quotes,
        min_dex_liquidity_usd=min_dex_liquidity_usd,
        min_volume_24h_usd=min_volume_24h_usd,
    )
    if not clean_quotes:
        return []

    active_hub_ids = select_active_hub_ids(
        clean_quotes,
        mappings,
        core_hub_symbols=core_hub_symbols,
        enable_dynamic_hubs=enable_dynamic_hubs,
        hub_min_volume_24h_usd=hub_min_volume_24h_usd,
        hub_min_dex_liquidity_usd=hub_min_dex_liquidity_usd,
        max_dynamic_hubs=max_dynamic_hubs,
    )

    latest_ts = max(_ensure_utc(q.ts) for q in clean_quotes)

    # O(1) mapping indexes built in a single pass over quoted assets (DEX precedence matches _resolve_chain_contract)
    quoted_cids: set[str] = {q.canonical_id for q in clean_quotes}
    norm_addr_cache: dict[tuple[str, str], str] = {}

    def _norm_cached(chain_id: str, raw_addr: str) -> str:
        ckey = (chain_id, raw_addr)
        cached = norm_addr_cache.get(ckey)
        if cached is None:
            cached = normalize_contract_address(chain_id, raw_addr)
            norm_addr_cache[ckey] = cached
        return cached

    raw_deny = (
        DEFAULT_LEGACY_CONTRACT_DENYLIST
        if contract_denylist is None
        else contract_denylist
    )
    denied_contracts = {c.strip().lower() for c in raw_deny if c and c.strip()}

    contract_by_cid_chain: dict[tuple[str, str], tuple[str, int]] = {}
    dex_contracts_by_cid_chain: dict[tuple[str, str], tuple[str, int]] = {}
    cex_transfer_mappings: list[tuple[VenueAssetMapping, str]] = []
    for m in mappings:
        if m.canonical_id not in quoted_cids:
            continue
        raw_addr = m.contract_address
        if not raw_addr or not raw_addr.strip():
            continue
        norm_addr = _norm_cached(m.chain_id, raw_addr)
        norm_low = norm_addr.lower()
        chain_contract_key = f"{m.chain_id.strip().lower()}:{norm_low}"
        if chain_contract_key in denied_contracts or norm_low in denied_contracts:
            continue
        key = (m.canonical_id, m.chain_id)
        if m.venue_type == "DEX":
            contract_by_cid_chain.setdefault(key, (norm_addr, m.decimals))
            dex_contracts_by_cid_chain[key] = (norm_addr, m.decimals)
        else:
            cex_transfer_mappings.append((m, norm_addr))
    for m, norm_addr in cex_transfer_mappings:
        key = (m.canonical_id, m.chain_id)
        if key not in contract_by_cid_chain:
            contract_by_cid_chain[key] = (norm_addr, m.decimals)

    # Pre-prune non-hub canonical IDs with < 2 distinct trade/transfer channels
    channels_by_cid: dict[str, set[tuple[str, ...]]] = defaultdict(set)
    for q in clean_quotes:
        if q.venue_type == "CEX" and "/" in q.pool_or_pair:
            channels_by_cid[q.canonical_id].add(("cex_q", q.venue_name, q.pool_or_pair))
        elif q.venue_type == "DEX" and q.chain_id:
            channels_by_cid[q.canonical_id].add(("dex_q", q.venue_name, q.chain_id))
    for m, cex_norm in cex_transfer_mappings:
        if m.deposit_enabled or m.withdraw_enabled:
            dex_target = dex_contracts_by_cid_chain.get((m.canonical_id, m.chain_id))
            if dex_target is not None and cex_norm == dex_target[0]:
                channels_by_cid[m.canonical_id].add(("transfer", m.venue_name, m.chain_id))
    dex_chain_count_by_cid: dict[str, int] = defaultdict(int)
    for cid, _chain_id in dex_contracts_by_cid_chain:
        dex_chain_count_by_cid[cid] += 1
    for cid, cnt in dex_chain_count_by_cid.items():
        if cnt >= 2:
            channels_by_cid[cid].add(("bridge_multi",))

    eligible_cids: set[str] = {
        cid
        for cid, chs in channels_by_cid.items()
        if cid in active_hub_ids or len(chs) >= 2
    }

    chains_get = chain_registry.chains.get

    # Index CEX quotes for hub lookup, wallet flags, and per-asset reference USD price
    cex_quotes_by_venue_sym: dict[tuple[str, str], CoarseQuote] = {}
    cex_wallet_flags: dict[tuple[str, str], tuple[bool | None, bool | None]] = {}
    symbol_by_cid: dict[str, str] = {}
    prices_by_cid: dict[str, list[float]] = defaultdict(list)
    for q in clean_quotes:
        symbol_by_cid.setdefault(q.canonical_id, q.symbol.upper())
        if q.price_usd > 0.0:
            prices_by_cid[q.canonical_id].append(q.price_usd)
        if q.venue_type == "CEX":
            cex_quotes_by_venue_sym[(q.venue_name, q.symbol.upper())] = q
            prev_dep, prev_wd = cex_wallet_flags.get((q.venue_name, q.canonical_id), (None, None))
            cex_wallet_flags[(q.venue_name, q.canonical_id)] = (
                q.deposit_ok if q.deposit_ok is not None else prev_dep,
                q.withdraw_ok if q.withdraw_ok is not None else prev_wd,
            )

    ref_usd_by_cid: dict[str, float] = {
        cid: float(median(vals)) for cid, vals in prices_by_cid.items() if vals
    }

    adj: dict[tuple[str, str], list[_GraphEdge]] = defaultdict(list)
    dex_quotes_by_chain: dict[str, list[CoarseQuote]] = defaultdict(list)

    # 1. CEX spot trading edges
    for q in clean_quotes:
        if q.venue_type != "CEX" or "/" not in q.pool_or_pair:
            continue
        if q.canonical_id not in eligible_cids:
            continue
        base_sym, quote_sym = [part.strip().upper() for part in q.pool_or_pair.split("/", 1)]
        if base_sym in _USD_ANCHOR_SYMBOLS and quote_sym in _USD_ANCHOR_SYMBOLS:
            continue
        taker_fee = cex_taker_fees.get(q.venue_name, 0.001)
        ask_usd = q.ask_usd if (q.ask_usd is not None and q.ask_usd > 0.0) else q.price_usd
        bid_usd = q.bid_usd if (q.bid_usd is not None and q.bid_usd > 0.0) else q.price_usd
        cex_node = (f"cex:{q.venue_name}", q.canonical_id)

        if quote_sym in _USD_ANCHOR_SYMBOLS:
            adj[_ANCHOR_NODE].append(
                _GraphEdge(
                    src=_ANCHOR_NODE,
                    dst=cex_node,
                    kind="CEX_SPOT_BUY",
                    venue=q.venue_name,
                    chain_id=None,
                    dest_chain_id=None,
                    dest_venue=None,
                    pair_or_route=q.pool_or_pair,
                    in_asset_id=quote_sym.lower(),
                    out_asset_id=q.canonical_id,
                    in_symbol=quote_sym,
                    out_symbol=base_sym,
                    in_contract=None,
                    out_contract=None,
                    in_decimals=6,
                    out_decimals=18,
                    coarse_rate=(1.0 / ask_usd) * (1.0 - taker_fee),
                    fee_rate=taker_fee,
                    fixed_fee_tokens=0.0,
                    min_amount_tokens=0.0,
                    estimated_gas_usd=0.0,
                    estimated_seconds=2,
                    wallet_status_verified=True,
                    pool_liquidity_usd=None,
                    vol_15m_usd=q.vol_15m_usd,
                )
            )
            adj[cex_node].append(
                _GraphEdge(
                    src=cex_node,
                    dst=_ANCHOR_NODE,
                    kind="CEX_SPOT_SELL",
                    venue=q.venue_name,
                    chain_id=None,
                    dest_chain_id=None,
                    dest_venue=None,
                    pair_or_route=q.pool_or_pair,
                    in_asset_id=q.canonical_id,
                    out_asset_id=quote_sym.lower(),
                    in_symbol=base_sym,
                    out_symbol=quote_sym,
                    in_contract=None,
                    out_contract=None,
                    in_decimals=18,
                    out_decimals=6,
                    coarse_rate=bid_usd * (1.0 - taker_fee),
                    fee_rate=taker_fee,
                    fixed_fee_tokens=0.0,
                    min_amount_tokens=0.0,
                    estimated_gas_usd=0.0,
                    estimated_seconds=2,
                    wallet_status_verified=True,
                    pool_liquidity_usd=None,
                    vol_15m_usd=q.vol_15m_usd,
                )
            )
        else:
            hub_q = cex_quotes_by_venue_sym.get((q.venue_name, quote_sym))
            if hub_q is not None and hub_q.canonical_id in active_hub_ids and hub_q.price_usd > 0.0:
                hub_node = (f"cex:{q.venue_name}", hub_q.canonical_id)
                adj[hub_node].append(
                    _GraphEdge(
                        src=hub_node,
                        dst=cex_node,
                        kind="CEX_SPOT_BUY",
                        venue=q.venue_name,
                        chain_id=None,
                        dest_chain_id=None,
                        dest_venue=None,
                        pair_or_route=q.pool_or_pair,
                        in_asset_id=hub_q.canonical_id,
                        out_asset_id=q.canonical_id,
                        in_symbol=quote_sym,
                        out_symbol=base_sym,
                        in_contract=None,
                        out_contract=None,
                        in_decimals=18,
                        out_decimals=18,
                        coarse_rate=(hub_q.price_usd / ask_usd) * (1.0 - taker_fee),
                        fee_rate=taker_fee,
                        fixed_fee_tokens=0.0,
                        min_amount_tokens=0.0,
                        estimated_gas_usd=0.0,
                        estimated_seconds=2,
                        wallet_status_verified=True,
                        pool_liquidity_usd=None,
                        vol_15m_usd=q.vol_15m_usd,
                    )
                )
                adj[cex_node].append(
                    _GraphEdge(
                        src=cex_node,
                        dst=hub_node,
                        kind="CEX_SPOT_SELL",
                        venue=q.venue_name,
                        chain_id=None,
                        dest_chain_id=None,
                        dest_venue=None,
                        pair_or_route=q.pool_or_pair,
                        in_asset_id=q.canonical_id,
                        out_asset_id=hub_q.canonical_id,
                        in_symbol=base_sym,
                        out_symbol=quote_sym,
                        in_contract=None,
                        out_contract=None,
                        in_decimals=18,
                        out_decimals=18,
                        coarse_rate=(bid_usd / hub_q.price_usd) * (1.0 - taker_fee),
                        fee_rate=taker_fee,
                        fixed_fee_tokens=0.0,
                        min_amount_tokens=0.0,
                        estimated_gas_usd=0.0,
                        estimated_seconds=2,
                        wallet_status_verified=True,
                        pool_liquidity_usd=None,
                        vol_15m_usd=q.vol_15m_usd,
                    )
                )

    # 2. DEX swap edges (USD anchor <-> token, and same-chain hub <-> token)
    for q in clean_quotes:
        if q.venue_type == "DEX" and q.chain_id and q.canonical_id in eligible_cids:
            dex_quotes_by_chain[q.chain_id].append(q)

    cex_prices_for_hub_guard: dict[str, list[float]] = defaultdict(list)
    for q in clean_quotes:
        if q.venue_type == "CEX" and q.price_usd > 0.0:
            cex_prices_for_hub_guard[q.canonical_id].append(q.price_usd)
    cex_median_for_hub_guard = {
        cid: statistics.median(prices)
        for cid, prices in cex_prices_for_hub_guard.items()
        if prices
    }
    disqualified_hub_chains: list[str] = []
    disqualified_hub_set: set[tuple[str, str]] = set()

    active_chain_quotes: set[tuple[str, str]] = set()
    for chain_id, cquotes in dex_quotes_by_chain.items():
        chain_info = chain_registry.get_chain(chain_id)
        if chain_info is None:
            continue
        swap_s = chain_info.estimated_swap_s
        gas_usd = (
            float(gas_oracle.get_swap_gas_usd(chain_id))
            if gas_oracle is not None
            else float(chain_info.default_swap_gas_usd)
        )
        qt = chain_info.quote_token
        qt_addr = normalize_contract_address(chain_id, qt.address)

        chain_hub_quotes: list[CoarseQuote] = []
        for hq in cquotes:
            if hq.canonical_id not in active_hub_ids or hq.symbol.upper() in _USD_ANCHOR_SYMBOLS:
                continue
            if (hq.canonical_id, chain_id) not in contract_by_cid_chain:
                continue
            cex_med = cex_median_for_hub_guard.get(hq.canonical_id, 0.0)
            if (
                max_hub_dex_cex_deviation_pct > 0.0
                and cex_med > 0.0
                and abs(hq.price_usd - cex_med) / cex_med > max_hub_dex_cex_deviation_pct
            ):
                disqualified_hub_set.add((hq.canonical_id, chain_id))
                tag = f"{hq.canonical_id}@{chain_id}"
                if tag not in disqualified_hub_chains:
                    disqualified_hub_chains.append(tag)
                continue
            chain_hub_quotes.append(hq)

        for q in cquotes:
            if q.symbol.upper() in _USD_ANCHOR_SYMBOLS:
                continue
            resolved = contract_by_cid_chain.get((q.canonical_id, chain_id))
            if resolved is None:
                continue
            tok_addr, tok_dec = resolved
            active_chain_quotes.add((q.canonical_id, chain_id))
            chain_node = (f"chain:{chain_id}", q.canonical_id)
            ask_usd = q.ask_usd if (q.ask_usd is not None and q.ask_usd > 0.0) else q.price_usd
            bid_usd = q.bid_usd if (q.bid_usd is not None and q.bid_usd > 0.0) else q.price_usd

            adj[_ANCHOR_NODE].append(
                _GraphEdge(
                    src=_ANCHOR_NODE,
                    dst=chain_node,
                    kind="DEX_SWAP",
                    venue=q.venue_name,
                    chain_id=chain_id,
                    dest_chain_id=None,
                    dest_venue=None,
                    pair_or_route=f"{qt.symbol}->{q.symbol.upper()}",
                    in_asset_id=qt.symbol.lower(),
                    out_asset_id=q.canonical_id,
                    in_symbol=qt.symbol,
                    out_symbol=q.symbol.upper(),
                    in_contract=qt_addr,
                    out_contract=tok_addr,
                    in_decimals=qt.decimals,
                    out_decimals=tok_dec,
                    coarse_rate=(1.0 / ask_usd) * 0.997,
                    fee_rate=0.003,
                    fixed_fee_tokens=0.0,
                    min_amount_tokens=0.0,
                    estimated_gas_usd=gas_usd,
                    estimated_seconds=swap_s,
                    wallet_status_verified=True,
                    pool_liquidity_usd=q.liquidity_usd,
                    vol_15m_usd=q.vol_15m_usd,
                )
            )
            adj[chain_node].append(
                _GraphEdge(
                    src=chain_node,
                    dst=_ANCHOR_NODE,
                    kind="DEX_SWAP",
                    venue=q.venue_name,
                    chain_id=chain_id,
                    dest_chain_id=None,
                    dest_venue=None,
                    pair_or_route=f"{q.symbol.upper()}->{qt.symbol}",
                    in_asset_id=q.canonical_id,
                    out_asset_id=qt.symbol.lower(),
                    in_symbol=q.symbol.upper(),
                    out_symbol=qt.symbol,
                    in_contract=tok_addr,
                    out_contract=qt_addr,
                    in_decimals=tok_dec,
                    out_decimals=qt.decimals,
                    coarse_rate=bid_usd * 0.997,
                    fee_rate=0.003,
                    fixed_fee_tokens=0.0,
                    min_amount_tokens=0.0,
                    estimated_gas_usd=gas_usd,
                    estimated_seconds=swap_s,
                    wallet_status_verified=True,
                    pool_liquidity_usd=q.liquidity_usd,
                    vol_15m_usd=q.vol_15m_usd,
                )
            )

            if (q.canonical_id, chain_id) in disqualified_hub_set:
                continue
            for hq in chain_hub_quotes:
                if hq.canonical_id == q.canonical_id:
                    continue
                hub_resolved = contract_by_cid_chain.get((hq.canonical_id, chain_id))
                if hub_resolved is None:
                    continue
                hub_addr, hub_dec = hub_resolved
                hub_node = (f"chain:{chain_id}", hq.canonical_id)
                eff_liq = min(
                    q.liquidity_usd or 0.0,
                    hq.liquidity_usd or q.liquidity_usd or 0.0,
                )
                adj[hub_node].append(
                    _GraphEdge(
                        src=hub_node,
                        dst=chain_node,
                        kind="DEX_SWAP",
                        venue=q.venue_name,
                        chain_id=chain_id,
                        dest_chain_id=None,
                        dest_venue=None,
                        pair_or_route=f"{hq.symbol.upper()}->{q.symbol.upper()}",
                        in_asset_id=hq.canonical_id,
                        out_asset_id=q.canonical_id,
                        in_symbol=hq.symbol.upper(),
                        out_symbol=q.symbol.upper(),
                        in_contract=hub_addr,
                        out_contract=tok_addr,
                        in_decimals=hub_dec,
                        out_decimals=tok_dec,
                        coarse_rate=(hq.price_usd / ask_usd) * 0.997,
                        fee_rate=0.003,
                        fixed_fee_tokens=0.0,
                        min_amount_tokens=0.0,
                        estimated_gas_usd=gas_usd,
                        estimated_seconds=swap_s,
                        wallet_status_verified=True,
                        pool_liquidity_usd=eff_liq,
                        vol_15m_usd=q.vol_15m_usd,
                    )
                )
                adj[chain_node].append(
                    _GraphEdge(
                        src=chain_node,
                        dst=hub_node,
                        kind="DEX_SWAP",
                        venue=q.venue_name,
                        chain_id=chain_id,
                        dest_chain_id=None,
                        dest_venue=None,
                        pair_or_route=f"{q.symbol.upper()}->{hq.symbol.upper()}",
                        in_asset_id=q.canonical_id,
                        out_asset_id=hq.canonical_id,
                        in_symbol=q.symbol.upper(),
                        out_symbol=hq.symbol.upper(),
                        in_contract=tok_addr,
                        out_contract=hub_addr,
                        in_decimals=tok_dec,
                        out_decimals=hub_dec,
                        coarse_rate=(bid_usd / hq.price_usd) * 0.997,
                        fee_rate=0.003,
                        fixed_fee_tokens=0.0,
                        min_amount_tokens=0.0,
                        estimated_gas_usd=gas_usd,
                        estimated_seconds=swap_s,
                        wallet_status_verified=True,
                        pool_liquidity_usd=eff_liq,
                        vol_15m_usd=q.vol_15m_usd,
                    )
                )

    # 3. CEX <-> Chain transfer edges (ONCHAIN_WITHDRAW / ONCHAIN_DEPOSIT)
    seen_transfers: set[tuple[str, str, str, str]] = set()
    for m, cex_addr in cex_transfer_mappings:
        if m.canonical_id not in eligible_cids:
            continue
        if m.base_symbol.strip().upper() in _USD_ANCHOR_SYMBOLS:
            continue
        dex_target = dex_contracts_by_cid_chain.get((m.canonical_id, m.chain_id))
        if dex_target is None:
            continue
        dex_addr, _ = dex_target
        if cex_addr != dex_addr:
            continue

        chain_info = chains_get(m.chain_id)
        timing = (
            venue_transfer_timings.get((m.venue_name, m.chain_id))
            or venue_transfer_timings.get((m.venue_name, None))
            if venue_transfer_timings
            else None
        )
        if timing is not None:
            wd_s, dp_s = timing
        else:
            wd_s = chain_info.estimated_withdraw_s if chain_info else 60
            dp_s = chain_info.estimated_deposit_s if chain_info else 90
        dep_q, wd_q = cex_wallet_flags.get((m.venue_name, m.canonical_id), (None, None))

        cex_node = (f"cex:{m.venue_name}", m.canonical_id)
        chain_node = (f"chain:{m.chain_id}", m.canonical_id)

        if m.withdraw_enabled and wd_q is not False:
            tkey = ("WD", m.venue_name, m.chain_id, m.canonical_id)
            if tkey not in seen_transfers:
                seen_transfers.add(tkey)
                wd_gas_usd = 0.0
                if m.withdraw_fee_tokens <= 0.0 and not m.wallet_status_verified:
                    if gas_oracle is not None:
                        wd_gas_usd = float(gas_oracle.get_withdraw_fallback_usd(m.chain_id))
                    elif chain_info is not None:
                        wd_gas_usd = float(chain_info.default_withdraw_fee_usd)
                adj[cex_node].append(
                    _GraphEdge(
                        src=cex_node,
                        dst=chain_node,
                        kind="ONCHAIN_WITHDRAW",
                        venue=m.venue_name,
                        chain_id=m.chain_id,
                        dest_chain_id=m.chain_id,
                        dest_venue="onchain",
                        pair_or_route=f"withdraw:{m.base_symbol}",
                        in_asset_id=m.canonical_id,
                        out_asset_id=m.canonical_id,
                        in_symbol=m.base_symbol.upper(),
                        out_symbol=m.base_symbol.upper(),
                        in_contract=cex_addr,
                        out_contract=cex_addr,
                        in_decimals=m.decimals,
                        out_decimals=m.decimals,
                        coarse_rate=1.0,
                        fee_rate=0.0,
                        fixed_fee_tokens=m.withdraw_fee_tokens,
                        min_amount_tokens=m.min_withdraw_tokens,
                        estimated_gas_usd=wd_gas_usd,
                        estimated_seconds=wd_s,
                        wallet_status_verified=m.wallet_status_verified,
                        pool_liquidity_usd=None,
                        vol_15m_usd=0.0,
                    )
                )

        if m.deposit_enabled and dep_q is not False:
            tkey = ("DP", m.venue_name, m.chain_id, m.canonical_id)
            if tkey not in seen_transfers:
                seen_transfers.add(tkey)
                if gas_oracle is not None:
                    dp_gas_usd = float(gas_oracle.get_transfer_gas_usd(m.chain_id))
                elif chain_info is not None:
                    dp_gas_usd = float(chain_info.default_transfer_gas_usd)
                else:
                    dp_gas_usd = 0.10
                adj[chain_node].append(
                    _GraphEdge(
                        src=chain_node,
                        dst=cex_node,
                        kind="ONCHAIN_DEPOSIT",
                        venue=m.venue_name,
                        chain_id=m.chain_id,
                        dest_chain_id=None,
                        dest_venue=m.venue_name,
                        pair_or_route=f"deposit:{m.base_symbol}",
                        in_asset_id=m.canonical_id,
                        out_asset_id=m.canonical_id,
                        in_symbol=m.base_symbol.upper(),
                        out_symbol=m.base_symbol.upper(),
                        in_contract=cex_addr,
                        out_contract=cex_addr,
                        in_decimals=m.decimals,
                        out_decimals=m.decimals,
                        coarse_rate=1.0,
                        fee_rate=0.0,
                        fixed_fee_tokens=0.0,
                        min_amount_tokens=0.0,
                        estimated_gas_usd=dp_gas_usd,
                        estimated_seconds=dp_s,
                        wallet_status_verified=m.wallet_status_verified,
                        pool_liquidity_usd=None,
                        vol_15m_usd=0.0,
                    )
                )

    # 4. Cross-chain bridge edges between verified chain deployments
    chains_by_cid: dict[str, list[tuple[str, str, int, str]]] = defaultdict(list)
    for (cid, chain_id), (addr, dec) in dex_contracts_by_cid_chain.items():
        if cid not in eligible_cids:
            continue
        sym = symbol_by_cid.get(cid, cid.upper())
        if sym in _USD_ANCHOR_SYMBOLS:
            continue
        chains_by_cid[cid].append((chain_id, addr, dec, sym))

    for cid, entries in chains_by_cid.items():
        if len(entries) < 2:
            continue
        if cid not in active_hub_ids and not any(
            (cid, ch_id) in active_chain_quotes for ch_id, _, _, _ in entries
        ):
            continue
        for c1, a1, d1, sym1 in entries:
            if chains_get(c1) is None:
                continue
            src_node = (f"chain:{c1}", cid)
            for c2, a2, d2, _ in entries:
                if c1 == c2 or chains_get(c2) is None:
                    continue
                dst_node = (f"chain:{c2}", cid)
                adj[src_node].append(
                    _GraphEdge(
                        src=src_node,
                        dst=dst_node,
                        kind="CROSSCHAIN_BRIDGE",
                        venue="lifi",
                        chain_id=c1,
                        dest_chain_id=c2,
                        dest_venue="onchain",
                        pair_or_route=f"{c1}->{c2}",
                        in_asset_id=cid,
                        out_asset_id=cid,
                        in_symbol=sym1,
                        out_symbol=sym1,
                        in_contract=a1,
                        out_contract=a2,
                        in_decimals=d1,
                        out_decimals=d2,
                        coarse_rate=0.998,
                        fee_rate=0.002,
                        fixed_fee_tokens=0.0,
                        min_amount_tokens=0.0,
                        estimated_gas_usd=1.0,
                        estimated_seconds=120,
                        wallet_status_verified=True,
                        pool_liquidity_usd=None,
                        vol_15m_usd=0.0,
                    )
                )

    # 5. Precompute exact exit ceilings and USD-normalized branch-and-bound bounds
    max_any_exit_usd_per_token: dict[str, float] = {}
    max_out_gain_by_cid: dict[str, float] = {}
    max_hub_out_gain = 1.0
    max_tx_gain = 1.0
    has_missing_ref = False
    for edges in adj.values():
        for edge in edges:
            if edge.kind in _TRANSFORM_KINDS:
                src_ref = 1.0 if edge.src == _ANCHOR_NODE else ref_usd_by_cid.get(edge.src[1], 0.0)
                dst_ref = 1.0 if edge.dst == _ANCHOR_NODE else ref_usd_by_cid.get(edge.dst[1], 0.0)
                if src_ref > 0.0 and dst_ref > 0.0:
                    ratio = edge.coarse_rate * dst_ref / src_ref
                    edge.usd_gain_ratio = ratio
                    if ratio > max_tx_gain:
                        max_tx_gain = ratio
                    if edge.src != _ANCHOR_NODE:
                        src_cid = edge.src[1]
                        if ratio > max_out_gain_by_cid.get(src_cid, 1.0):
                            max_out_gain_by_cid[src_cid] = ratio
                        if src_cid in active_hub_ids and ratio > max_hub_out_gain:
                            max_hub_out_gain = ratio
                else:
                    edge.usd_gain_ratio = 1.0
                    has_missing_ref = True
            else:
                edge.usd_gain_ratio = 1.0
            if edge.dst == _ANCHOR_NODE:
                src_cid = edge.src[1]
                prev_exit = max_any_exit_usd_per_token.get(src_cid, 0.0)
                if edge.coarse_rate > prev_exit:
                    max_any_exit_usd_per_token[src_cid] = edge.coarse_rate

    ref_capital_usd = 500.0
    required_final_usd = ref_capital_usd * (1.0 + min_coarse_net_spread_pct)

    # 6. Bounded DFS from ANCHOR -> ANCHOR with soft wall-clock deadline
    discovered: list[CandidatePath] = []
    start_t = float(_clock())
    deadline: float | None = (
        start_t + float(max_search_seconds)
        if (max_search_seconds is not None and max_search_seconds > 0.0)
        else None
    )
    check_interval = max(1, int(_deadline_check_interval))
    expansions = 0
    truncated = False

    def _dfs(
        curr: tuple[str, str],
        edges_so_far: list[_GraphEdge],
        visited: set[tuple[str, str]],
        hop_count: int,
        duration_s: int,
        non_hub_targets: set[str],
        running_amt: float,
    ) -> None:
        nonlocal expansions, truncated
        if truncated:
            return
        for edge in adj.get(curr, ()):
            if truncated:
                return
            expansions += 1
            if deadline is not None and (expansions % check_interval == 0):
                if float(_clock()) >= deadline:
                    truncated = True
                    return
            new_leg_count = len(edges_so_far) + 1
            if new_leg_count > max_total_legs:
                continue
            new_hop_count = hop_count + (1 if edge.kind in _TRANSFORM_KINDS else 0)
            if new_hop_count > max_transform_hops:
                continue
            if new_hop_count == max_transform_hops and edge.dst != _ANCHOR_NODE:
                continue
            new_duration = duration_s + edge.estimated_seconds
            if new_duration > max_total_path_duration_s:
                continue

            # Avoid immediate withdraw->deposit roundtrip back onto same CEX
            if edges_so_far:
                prev = edges_so_far[-1]
                if (
                    prev.kind == "ONCHAIN_WITHDRAW"
                    and edge.kind == "ONCHAIN_DEPOSIT"
                    and prev.venue == edge.venue
                ):
                    continue
                if prev.kind == "ONCHAIN_DEPOSIT" and edge.kind == "ONCHAIN_WITHDRAW":
                    if prev.chain_id == edge.chain_id:
                        continue

            if edge.kind in _TRANSFORM_KINDS:
                next_amt = running_amt * edge.coarse_rate
            elif edge.kind == "ONCHAIN_WITHDRAW":
                if running_amt < edge.min_amount_tokens:
                    continue
                next_amt = max(0.0, running_amt - edge.fixed_fee_tokens)
            else:
                next_amt = running_amt
            if next_amt <= 0.0:
                continue

            if edge.dst == _ANCHOR_NODE:
                if new_hop_count < 2 or not edges_so_far:
                    continue
                candidate_edges = [*edges_so_far, edge]
                eval_res = _evaluate_coarse_path(candidate_edges)
                if eval_res is None:
                    continue
                coarse_net, raw_spread = eval_res
                if coarse_net < min_coarse_net_spread_pct:
                    continue

                if len(non_hub_targets) == 1:
                    target_cid = next(iter(non_hub_targets))
                else:
                    # Pure hub arbitrage: pick the first traded asset
                    target_cid = candidate_edges[0].out_asset_id

                target_sym = symbol_by_cid.get(target_cid, target_cid.upper())
                legs = [
                    PathLegSpec(
                        step=idx + 1,
                        kind=e.kind,
                        venue=e.venue,
                        chain_id=e.chain_id,
                        dest_chain_id=e.dest_chain_id,
                        dest_venue=e.dest_venue,
                        pair_or_route=e.pair_or_route,
                        in_asset_id=e.in_asset_id,
                        out_asset_id=e.out_asset_id,
                        in_symbol=e.in_symbol,
                        out_symbol=e.out_symbol,
                        in_contract=e.in_contract,
                        out_contract=e.out_contract,
                        in_decimals=e.in_decimals,
                        out_decimals=e.out_decimals,
                        coarse_rate=e.coarse_rate,
                        fee_rate=e.fee_rate,
                        fixed_fee_tokens=e.fixed_fee_tokens,
                        min_amount_tokens=e.min_amount_tokens,
                        estimated_gas_usd=e.estimated_gas_usd,
                        estimated_seconds=e.estimated_seconds,
                        wallet_status_verified=e.wallet_status_verified,
                        pool_liquidity_usd=e.pool_liquidity_usd,
                        vol_15m_usd=e.vol_15m_usd,
                    )
                    for idx, e in enumerate(candidate_edges)
                ]
                entry_e = candidate_edges[0]
                exit_e = candidate_edges[-1]
                entry_venue = (
                    entry_e.venue
                    if entry_e.chain_id is None
                    else f"{entry_e.venue}:{entry_e.chain_id}"
                )
                exit_venue = (
                    exit_e.venue
                    if exit_e.chain_id is None
                    else f"{exit_e.venue}:{exit_e.chain_id}"
                )
                summary = " -> ".join(
                    f"{leg.kind}({leg.venue}:{leg.pair_or_route})" for leg in legs
                )
                sig = f"{target_cid}|" + "|".join(
                    f"{leg.kind}:{leg.venue}:{leg.chain_id or ''}:{leg.pair_or_route}"
                    for leg in legs
                )
                discovered.append(
                    CandidatePath(
                        ts=latest_ts,
                        target_canonical_id=target_cid,
                        target_symbol=target_sym,
                        route_type=_infer_route_type(candidate_edges, new_hop_count),
                        path_signature=sig,
                        path_summary=summary,
                        legs=legs,
                        hop_count=new_hop_count,
                        leg_count=new_leg_count,
                        estimated_total_duration_s=new_duration,
                        coarse_net_spread_pct=coarse_net,
                        raw_spread_pct=raw_spread,
                        entry_venue=entry_venue,
                        exit_venue=exit_venue,
                    )
                )
                continue

            if edge.dst in visited:
                continue

            next_cid = edge.dst[1]
            added_cid: str | None = None
            if (
                next_cid not in active_hub_ids
                and next_cid not in _USD_ANCHOR_SYMBOLS
                and next_cid not in non_hub_targets
            ):
                if len(non_hub_targets) >= 1:
                    continue
                non_hub_targets.add(next_cid)
                added_cid = next_cid

            if _enable_branch_and_bound:
                rem_hops = max_transform_hops - new_hop_count
                if rem_hops == 1:
                    if next_amt * max_any_exit_usd_per_token.get(next_cid, 0.0) < required_final_usd - 1e-6:
                        if added_cid is not None:
                            non_hub_targets.remove(added_cid)
                        continue
                elif rem_hops >= 2 and not has_missing_ref:
                    next_ref = ref_usd_by_cid.get(next_cid, 0.0)
                    if non_hub_targets:
                        t_cid = next(iter(non_hub_targets))
                        eff_gain = max(max_hub_out_gain, max_out_gain_by_cid.get(t_cid, 1.0))
                    else:
                        eff_gain = max_tx_gain
                    if (
                        next_ref > 0.0
                        and (next_amt * next_ref) * (eff_gain ** rem_hops)
                        < required_final_usd * 0.98
                    ):
                        if added_cid is not None:
                            non_hub_targets.remove(added_cid)
                        continue

            visited.add(edge.dst)
            edges_so_far.append(edge)
            _dfs(
                edge.dst,
                edges_so_far,
                visited,
                new_hop_count,
                new_duration,
                non_hub_targets,
                next_amt,
            )
            edges_so_far.pop()
            visited.remove(edge.dst)
            if added_cid is not None:
                non_hub_targets.remove(added_cid)

    _dfs(_ANCHOR_NODE, [], {_ANCHOR_NODE}, 0, 0, set(), ref_capital_usd)
    if search_stats is not None:
        search_stats["truncated"] = truncated
        search_stats["expansions"] = expansions
        search_stats["elapsed_s"] = round(max(0.0, float(_clock()) - start_t), 4)
        search_stats["discovered_raw"] = len(discovered)

    # Deduplicate per (target_canonical_id, entry_venue, exit_venue) and cap per target token
    discovered.sort(key=lambda p: (-_stage1_priority_score(p), -p.coarse_net_spread_pct))
    bucket_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    target_counts: dict[str, int] = defaultdict(int)
    seen_sigs: set[str] = set()
    kept: list[CandidatePath] = []
    for path in discovered:
        if path.path_signature in seen_sigs:
            continue
        if max_paths_per_target > 0 and target_counts[path.target_canonical_id] >= max_paths_per_target:
            continue
        bkey = (path.target_canonical_id, path.entry_venue, path.exit_venue)
        if bucket_counts[bkey] >= 2:
            continue
        seen_sigs.add(path.path_signature)
        bucket_counts[bkey] += 1
        target_counts[path.target_canonical_id] += 1
        kept.append(path)
        if len(kept) >= max_paths:
            break

    kept, pruned_dominated = prune_dominated_multihop_paths(kept, latency_hurdle_bps_per_s=1.0)
    if search_stats is not None:
        search_stats["pruned_dominated_multihop"] = pruned_dominated
        search_stats["disqualified_hub_chains"] = disqualified_hub_chains
    return kept
