"""Deterministic price-dislocation / split quarantine and static MEV exposure heuristics."""

import math
import statistics
from collections import defaultdict, deque
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone

from arb_monitor.models.handoff import MEVExposureLevel
from arb_monitor.models.market import CoarseQuote

_CANONICAL_SPLIT_FACTORS = (2, 3, 4, 5, 6, 8, 10, 12, 16, 20, 25, 50, 100, 1000, 10000, 1_000_000)


def detect_price_dislocation_suspect(
    buy_price_usd: float,
    sell_price_usd: float,
    *,
    canonical_id: str,
    wallet_status_verified: bool,
    sell_vol_15m_usd: float,
    has_dex_leg: bool = False,
    max_dex_dislocation_ratio: float = 1.80,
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

    # Stale or thin DEX pools (e.g. 2026-12-02 uniswap MEME/PEPE 2.05x vs Binance) can pass
    # wallet verification and liquidity thresholds while quoting phantom 80%+ spreads.
    if has_dex_leg and max_dex_dislocation_ratio > 1.0 and ratio >= max_dex_dislocation_ratio:
        if "EXTREME_DEX_DISLOCATION_SUSPECT" not in flags:
            flags.append("EXTREME_DEX_DISLOCATION_SUSPECT")

    # Cross-CEX >=2.0x gaps (e.g. OKX vs Binance 0.481x/2.08x false mappings) are quarantined
    # when either unverified or landing on a split factor, while 15%-80% black swans stay open.
    if not has_dex_leg and ratio >= 2.0 and (not wallet_status_verified or is_split_multiple):
        if "CEX_CEX_FALSE_MAPPING_SUSPECT" not in flags:
            flags.append("CEX_CEX_FALSE_MAPPING_SUSPECT")

    return flags


def detect_quote_consistency_discrepancy(
    ref_buy_price_usd: float,
    ref_sell_price_usd: float,
    sim_gross_spread_pct: float,
    *,
    max_abs_diff_pct: float = 0.03,
) -> list[str]:
    """Flag severe divergence between displayed buy/sell reference spread and multi-hop gross spread."""
    if ref_buy_price_usd <= 0.0 or ref_sell_price_usd <= 0.0 or max_abs_diff_pct <= 0.0:
        return []
    ref_gross = (ref_sell_price_usd - ref_buy_price_usd) / ref_buy_price_usd
    if abs(sim_gross_spread_pct - ref_gross) > max_abs_diff_pct:
        return ["QUOTE_CONSISTENCY_MISMATCH"]
    return []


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
    pool_denylist: Sequence[str] = (),
) -> tuple[list[CoarseQuote], int]:
    """Filter denylisted, broken/dust Stage 1 quotes and extreme DEX outliers against CEX medians."""
    norm_symbols = {s.strip().upper() for s in symbol_denylist if s and s.strip()}
    norm_cids = {c.strip().lower() for c in canonical_id_denylist if c and c.strip()}
    norm_pools = {p.strip().lower() for p in pool_denylist if p and p.strip()}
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
        if norm_pools and quote.venue_type == "DEX":
            v_low = quote.venue_name.strip().lower()
            c_low = (quote.chain_id or "").strip().lower()
            p_low = quote.pool_or_pair.strip().lower()
            pool_keys = {p_low, f"{v_low}:{p_low}"}
            if c_low:
                pool_keys.add(f"{v_low}:{c_low}:{p_low}")
            if pool_keys & norm_pools:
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


class PoolPriceStabilityTracker:
    """Tracks rolling DEX pool prices to detect V-shaped thin-pool quote bounces."""

    def __init__(self, *, max_points_per_pool: int = 20) -> None:
        self._max_points_per_pool = max(3, int(max_points_per_pool))
        self._history: dict[tuple[str, str, str], deque[tuple[datetime, float]]] = {}

    def record_and_detect_unstable(
        self,
        quotes: Sequence[CoarseQuote],
        *,
        now_ts: datetime,
        window_s: float = 360.0,
        reversal_pct: float = 0.20,
        exempt_liquidity_usd: float = 100_000.0,
    ) -> set[tuple[str, str, str]]:
        """Record current DEX pool quotes and return keys showing non-monotonic V-bounces."""
        ts = now_ts if now_ts.tzinfo is not None else now_ts.replace(tzinfo=timezone.utc)
        cutoff = ts - timedelta(seconds=max(0.0, window_s))
        unstable: set[tuple[str, str, str]] = set()

        for quote in quotes:
            if (
                quote.venue_type != "DEX"
                or not quote.chain_id
                or not math.isfinite(quote.price_usd)
                or quote.price_usd <= 0.0
            ):
                continue

            key = (quote.chain_id, quote.venue_name.lower(), quote.pool_or_pair.lower())
            dq = self._history.get(key)
            if dq is None:
                dq = deque(maxlen=self._max_points_per_pool)
                self._history[key] = dq

            while dq and dq[0][0] < cutoff:
                dq.popleft()

            if dq and dq[-1][0] == ts:
                dq[-1] = (ts, float(quote.price_usd))
            else:
                dq.append((ts, float(quote.price_usd)))

            if (
                quote.liquidity_usd is not None
                and quote.liquidity_usd >= exempt_liquidity_usd
            ):
                continue

            if len(dq) < 3:
                continue

            prices = [p for _, p in dq]
            for idx in range(len(prices) - 2):
                p0, p1, p2 = prices[idx], prices[idx + 1], prices[idx + 2]
                if p0 <= 0.0 or p1 <= 0.0:
                    continue
                r1 = (p1 - p0) / p0
                r2 = (p2 - p1) / p1
                if r1 * r2 < 0.0 and abs(r1) >= reversal_pct and abs(r2) >= reversal_pct:
                    unstable.add(key)
                    break

        return unstable
