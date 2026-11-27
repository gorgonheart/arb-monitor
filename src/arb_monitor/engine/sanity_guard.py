"""Deterministic price-dislocation / split quarantine and static MEV exposure heuristics."""

from arb_monitor.models.handoff import MEVExposureLevel

_CANONICAL_SPLIT_FACTORS = (4, 5, 10, 20, 25, 50, 100, 1000, 10000)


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

    is_split_multiple = any(
        abs(ratio - factor) / factor <= 0.06 for factor in _CANONICAL_SPLIT_FACTORS
    )
    if is_split_multiple and (
        not wallet_status_verified
        or "tokenized-stock" in canonical_id.lower()
        or sell_vol_15m_usd <= 0.0
    ):
        flags.append("CORP_ACTION_SPLIT_SUSPECT")

    if ratio >= 5.0 and not wallet_status_verified:
        flags.append("EXTREME_UNVERIFIED_OUTLIER")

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
