"""Deterministic price-dislocation / split quarantine and static MEV exposure heuristics."""

import math
import statistics
from collections import defaultdict
from collections.abc import Sequence

from arb_monitor.models.handoff import MEVExposureLevel
from arb_monitor.models.market import CoarseQuote

_CANONICAL_SPLIT_FACTORS = (2, 3, 4, 5, 6, 8, 10, 12, 16, 20, 25, 50, 100, 1000, 10000)


def detect_price_dislocation_suspect(
    buy_price_usd: float,
    sell_price_usd: float,
    *,
    canonical_id: str,
    wallet_status_verified: bool,
    sell_vol_15m_usd: float,
) -> list[str]:
    """Flag corporate-action / split anomalies and extreme unverified price outliers."""
    if buy_price_usd <= 0.0 or sell_price_usd <= 0.0:
        return ["EXTREME_UNVERIFIED_OUTLIER"] if not wallet_status_verified else []

    ratio = max(buy_price_usd, sell_price_usd) / min(buy_price_usd, sell_price_usd)
    flags: list[str] = []
    is_tokenized_stock = "tokenized-stock" in canonical_id.lower()

    is_split_multiple = any(
        abs(ratio - factor) / factor <= 0.06 for factor in _CANONICAL_SPLIT_FACTORS
    )
    # A near-exact split multiple of 5x or more is quarantined regardless of wallet status.
    # A verified withdrawal path only proves the transfer channel exists, not that the DEX quote
    # is real: SNDKB on 2026-11-27 traded at $80.34 on Binance (BEP20 withdrawals enabled) against
    # $640.55 on PancakeSwap, so verification exempted an 8x unit mismatch straight into TIER_A.
    if is_split_multiple and (
        ratio >= 5.0
        or not wallet_status_verified
        or is_tokenized_stock
        or sell_vol_15m_usd <= 0.0
    ):
        flags.append("CORP_ACTION_SPLIT_SUSPECT")

    if ratio >= 5.0 and not wallet_status_verified:
        flags.append("EXTREME_UNVERIFIED_OUTLIER")

    # Bid/ask snapshots drift the ratio off an exact split multiple (SNDKB measured 7.4x-8.0x
    # across cycles), so a tokenized stock showing a >=5x CEX/DEX gap is a unit/transfer
    # mismatch until proven otherwise — never a face-value arbitrage.
    if is_tokenized_stock and ratio >= 5.0:
        flags.append("TOKENIZED_STOCK_UNIT_MISMATCH")

    # Closes the drift gap: a >=5x gap that lands outside every split band (e.g. 5.5x) but is
    # still backed by a verified wallet and a human-readable id. Such a gap is not executable
    # face value either, so it is quarantined rather than promoted.
    if ratio >= 5.0 and not flags:
        flags.append("EXTREME_PRICE_DISLOCATION")

    return flags


def estimate_mev_exposure(
    *,
    capital_usd: float,
    dex_pool_liquidity_usd: float | None,
    price_impact_pct: float,
    chain_public_mempool: bool,
    has_dex_leg: bool,
) -> tuple[MEVExposureLevel, list[str]]:
    """Classify static sandwich/MEV exposure level and emit operator/downstream notes."""
    if not has_dex_leg:
        return "NONE", []

    liq_ratio = (
        capital_usd / dex_pool_liquidity_usd
        if (dex_pool_liquidity_usd is not None and dex_pool_liquidity_usd > 0.0)
        else 0.0
    )

    high_reasons: list[str] = []
    if price_impact_pct >= 0.02:
        high_reasons.append(f"high_dex_price_impact:{price_impact_pct:.4f}")
    if liq_ratio >= 0.05:
        high_reasons.append(f"high_pool_share:{liq_ratio:.4f}")
    if chain_public_mempool and capital_usd >= 1000.0 and price_impact_pct >= 0.01:
        high_reasons.append("public_mempool_large_order_impact")
    if high_reasons:
        return "HIGH", high_reasons

    med_reasons: list[str] = []
    if chain_public_mempool:
        med_reasons.append("public_mempool_dex_leg")
    if price_impact_pct >= 0.005:
        med_reasons.append(f"moderate_dex_price_impact:{price_impact_pct:.4f}")
    if med_reasons:
        return "MEDIUM", med_reasons

    return "LOW", ["low_impact_or_l2_sequencer"]


def filter_noisy_stage1_quotes(
    quotes: Sequence[CoarseQuote],
    *,
    min_sane_price_usd: float = 1e-12,
    max_dex_cex_price_ratio: float = 100.0,
    symbol_denylist: Sequence[str] = (),
    canonical_id_denylist: Sequence[str] = (),
) -> tuple[list[CoarseQuote], int]:
    """Filter denylisted, broken/dust Stage 1 quotes and extreme DEX outliers against CEX medians."""
    norm_symbols = {s.strip().upper() for s in symbol_denylist if s and s.strip()}
    norm_cids = {c.strip().lower() for c in canonical_id_denylist if c and c.strip()}
    sane_quotes: list[CoarseQuote] = []
    cex_prices_by_cid: dict[str, list[float]] = defaultdict(list)
    dropped = 0

    for quote in quotes:
        if (
            quote.symbol.strip().upper() in norm_symbols
            or quote.canonical_id.strip().lower() in norm_cids
        ):
            dropped += 1
            continue
        if not math.isfinite(quote.price_usd) or quote.price_usd < min_sane_price_usd:
            dropped += 1
            continue
        sane_quotes.append(quote)
        if quote.venue_type == "CEX":
            cex_prices_by_cid[quote.canonical_id].append(quote.price_usd)

    cex_median_by_cid = {
        cid: statistics.median(prices)
        for cid, prices in cex_prices_by_cid.items()
        if prices
    }

    clean_quotes: list[CoarseQuote] = []
    for quote in sane_quotes:
        if quote.venue_type == "DEX" and quote.canonical_id in cex_median_by_cid:
            cex_med = cex_median_by_cid[quote.canonical_id]
            if cex_med > 0.0:
                ratio = max(quote.price_usd / cex_med, cex_med / quote.price_usd)
                if ratio > max_dex_cex_price_ratio:
                    dropped += 1
                    continue
        clean_quotes.append(quote)

    return clean_quotes, dropped
