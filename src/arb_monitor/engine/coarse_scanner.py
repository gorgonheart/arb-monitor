"""Stage 1 pure coarse spread scanner and transfer-route pre-filter."""

from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timezone

from arb_monitor.mapping.chain_normalizer import normalize_contract_address
from arb_monitor.models.analysis import RawSpreadCandidate, RouteType
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _effective_venue_key(quote: CoarseQuote) -> str:
    """Compute canonical deduplication key per venue/chain."""
    if quote.venue_type == "CEX":
        return quote.venue_name
    return f"{quote.venue_name}:{quote.chain_id}"


def _collapse_quotes_by_venue(
    quotes: Sequence[CoarseQuote],
    *,
    min_dex_liquidity_usd: float,
    min_volume_24h_usd: float,
) -> dict[str, list[CoarseQuote]]:
    """Filter illiquid quotes and keep the best representative quote per (canonical_id, venue_key)."""
    best: dict[tuple[str, str], CoarseQuote] = {}
    for quote in quotes:
        if quote.volume_24h_usd < min_volume_24h_usd:
            continue
        if quote.venue_type == "DEX" and (quote.liquidity_usd or 0.0) < min_dex_liquidity_usd:
            continue

        vkey = _effective_venue_key(quote)
        key = (quote.canonical_id, vkey)
        existing = best.get(key)
        if existing is None:
            best[key] = quote
            continue

        if quote.venue_type == "CEX":
            if quote.volume_24h_usd > existing.volume_24h_usd:
                best[key] = quote
        else:
            if (quote.liquidity_usd or 0.0) > (existing.liquidity_usd or 0.0):
                best[key] = quote

    grouped: dict[str, list[CoarseQuote]] = defaultdict(list)
    for (canonical_id, _), quote in best.items():
        grouped[canonical_id].append(quote)
    return grouped


def _dex_contract_set(
    mappings: Sequence[VenueAssetMapping],
    canonical_id: str,
    dex_venue_name: str,
    chain_id: str,
) -> set[str]:
    """Return normalized contract addresses for DEX mappings on (canonical_id, chain_id)."""
    chain_dex = [
        m
        for m in mappings
        if m.canonical_id == canonical_id and m.venue_type == "DEX" and m.chain_id == chain_id
    ]
    venue_specific = [m for m in chain_dex if m.venue_name == dex_venue_name]
    relevant = venue_specific if venue_specific else chain_dex
    return {
        normalize_contract_address(chain_id, m.contract_address)
        for m in relevant
        if m.contract_address.strip()
    }


def _resolve_route(
    buy_q: CoarseQuote,
    sell_q: CoarseQuote,
    buy_eff: float,
    mappings: Sequence[VenueAssetMapping],
) -> tuple[RouteType, str | None, str | None] | None:
    """Determine route_type and validate transfer chain + wallet/contract alignment."""
    canonical_id = buy_q.canonical_id

    if buy_q.venue_type == "CEX" and sell_q.venue_type == "CEX":
        if buy_q.withdraw_ok is False or sell_q.deposit_ok is False:
            return None
        buy_maps = [
            m
            for m in mappings
            if m.canonical_id == canonical_id
            and m.venue_type == "CEX"
            and m.venue_name == buy_q.venue_name
            and m.withdraw_enabled
            and m.contract_address.strip()
        ]
        sell_maps = [
            m
            for m in mappings
            if m.canonical_id == canonical_id
            and m.venue_type == "CEX"
            and m.venue_name == sell_q.venue_name
            and m.deposit_enabled
            and m.contract_address.strip()
        ]
        shared: list[tuple[float, str]] = []
        for bm in buy_maps:
            b_addr = normalize_contract_address(bm.chain_id, bm.contract_address)
            for sm in sell_maps:
                if bm.chain_id != sm.chain_id:
                    continue
                if normalize_contract_address(sm.chain_id, sm.contract_address) == b_addr:
                    shared.append((bm.withdraw_fee_tokens * buy_eff, bm.chain_id))
        if not shared:
            return None
        _, best_chain = min(shared, key=lambda item: (item[0], item[1]))
        return ("CEX_CEX", best_chain, best_chain)

    if buy_q.venue_type == "CEX" and sell_q.venue_type == "DEX":
        if buy_q.withdraw_ok is False or not sell_q.chain_id:
            return None
        target_chain = sell_q.chain_id
        dex_addrs = _dex_contract_set(mappings, canonical_id, sell_q.venue_name, target_chain)
        for bm in mappings:
            if (
                bm.canonical_id == canonical_id
                and bm.venue_type == "CEX"
                and bm.venue_name == buy_q.venue_name
                and bm.chain_id == target_chain
                and bm.withdraw_enabled
                and bm.contract_address.strip()
            ):
                b_addr = normalize_contract_address(target_chain, bm.contract_address)
                if not dex_addrs or b_addr in dex_addrs:
                    return ("CEX_DEX", target_chain, target_chain)
        return None

    if buy_q.venue_type == "DEX" and sell_q.venue_type == "CEX":
        if sell_q.deposit_ok is False or not buy_q.chain_id:
            return None
        source_chain = buy_q.chain_id
        dex_addrs = _dex_contract_set(mappings, canonical_id, buy_q.venue_name, source_chain)
        for sm in mappings:
            if (
                sm.canonical_id == canonical_id
                and sm.venue_type == "CEX"
                and sm.venue_name == sell_q.venue_name
                and sm.chain_id == source_chain
                and sm.deposit_enabled
                and sm.contract_address.strip()
            ):
                s_addr = normalize_contract_address(source_chain, sm.contract_address)
                if not dex_addrs or s_addr in dex_addrs:
                    return ("DEX_CEX", source_chain, source_chain)
        return None

    # DEX -> DEX
    if not buy_q.chain_id or not sell_q.chain_id:
        return None
    if buy_q.chain_id == sell_q.chain_id:
        return None
    return ("DEX_DEX_CROSSCHAIN", buy_q.chain_id, sell_q.chain_id)


def scan_coarse_candidates(
    quotes: Sequence[CoarseQuote],
    mappings: Sequence[VenueAssetMapping],
    *,
    min_raw_spread_pct: float = 0.15,
    min_dex_liquidity_usd: float = 5000.0,
    min_volume_24h_usd: float = 10000.0,
) -> list[RawSpreadCandidate]:
    """Identify cross-venue spread candidates passing liquidity, wallet, and chain filters."""
    grouped = _collapse_quotes_by_venue(
        quotes,
        min_dex_liquidity_usd=min_dex_liquidity_usd,
        min_volume_24h_usd=min_volume_24h_usd,
    )
    candidates: list[RawSpreadCandidate] = []

    for canonical_id, venue_quotes in grouped.items():
        for buy_q in venue_quotes:
            buy_vkey = _effective_venue_key(buy_q)
            buy_eff = buy_q.ask_usd if (buy_q.ask_usd is not None and buy_q.ask_usd > 0.0) else buy_q.price_usd
            if buy_eff <= 0.0:
                continue

            for sell_q in venue_quotes:
                if buy_vkey == _effective_venue_key(sell_q):
                    continue
                sell_eff = (
                    sell_q.bid_usd if (sell_q.bid_usd is not None and sell_q.bid_usd > 0.0) else sell_q.price_usd
                )
                raw_spread_pct = (sell_eff - buy_eff) / buy_eff
                if raw_spread_pct < min_raw_spread_pct:
                    continue

                route = _resolve_route(buy_q, sell_q, buy_eff, mappings)
                if route is None:
                    continue
                route_type, transfer_chain_id, dest_chain_id = route
                candidates.append(
                    RawSpreadCandidate(
                        ts=max(_ensure_utc(buy_q.ts), _ensure_utc(sell_q.ts)),
                        canonical_id=canonical_id,
                        symbol=buy_q.symbol,
                        buy_quote=buy_q,
                        sell_quote=sell_q,
                        route_type=route_type,
                        transfer_chain_id=transfer_chain_id,
                        dest_chain_id=dest_chain_id,
                        raw_spread_pct=raw_spread_pct,
                    )
                )

    candidates.sort(key=lambda c: c.raw_spread_pct, reverse=True)
    return candidates
