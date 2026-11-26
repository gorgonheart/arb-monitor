"""Pure USD quote and orderbook normalization with unit_multiplier scaling."""

from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal

from arb_monitor.models.market import CoarseQuote, OrderBookLevel, OrderBookSnapshot


def normalize_cex_ticker_to_coarse_quote(
    *,
    ts: datetime,
    canonical_id: str,
    base_symbol: str,
    venue_name: str,
    pair_symbol: str,
    quote_currency: str,
    last_price: float | None,
    bid_price: float | None,
    ask_price: float | None,
    quote_volume_24h: float | None,
    base_volume_24h: float | None,
    quote_usd_rates: dict[str, float],
    unit_multiplier: Decimal = Decimal("1"),
    deposit_ok: bool | None = True,
    withdraw_ok: bool | None = True,
) -> CoarseQuote | None:
    """Normalize a CEX ticker into a per-canonical-token USD CoarseQuote."""
    quote_rate = quote_usd_rates.get(quote_currency.upper())
    if quote_rate is None or quote_rate <= 0.0:
        return None
    if last_price is None or last_price <= 0.0:
        return None
    mult = float(unit_multiplier)
    if mult <= 0.0:
        return None

    scale = quote_rate / mult
    price_usd = last_price * scale
    bid_usd = (bid_price * scale) if (bid_price is not None and bid_price > 0.0) else None
    ask_usd = (ask_price * scale) if (ask_price is not None and ask_price > 0.0) else None

    if quote_volume_24h is not None and quote_volume_24h > 0.0:
        volume_24h_usd = quote_volume_24h * quote_rate
    elif base_volume_24h is not None and base_volume_24h > 0.0:
        volume_24h_usd = (base_volume_24h * mult) * price_usd
    else:
        volume_24h_usd = 0.0

    return CoarseQuote(
        ts=ts,
        canonical_id=canonical_id,
        symbol=base_symbol,
        venue_type="CEX",
        venue_name=venue_name,
        venue_key=venue_name,
        chain_id=None,
        pool_or_pair=pair_symbol,
        price_usd=price_usd,
        bid_usd=bid_usd,
        ask_usd=ask_usd,
        volume_24h_usd=volume_24h_usd,
        deposit_ok=deposit_ok,
        withdraw_ok=withdraw_ok,
    )


def normalize_orderbook_snapshot(
    *,
    ts: datetime,
    venue_name: str,
    symbol: str,
    raw_bids: Sequence[tuple[float, float]],
    raw_asks: Sequence[tuple[float, float]],
    quote_usd_rate: float,
    unit_multiplier: Decimal = Decimal("1"),
) -> OrderBookSnapshot:
    """Convert raw CEX L2 bids/asks to sorted USD-per-canonical-token levels."""
    mult = float(unit_multiplier)
    if quote_usd_rate <= 0.0 or mult <= 0.0:
        return OrderBookSnapshot(
            ts=ts,
            venue_name=venue_name,
            symbol=symbol,
            bids=[],
            asks=[],
        )

    price_scale = quote_usd_rate / mult

    def _convert(levels: Sequence[tuple[float, float]], reverse: bool) -> list[OrderBookLevel]:
        converted: list[OrderBookLevel] = []
        for raw_price, raw_qty in levels:
            price_usd = raw_price * price_scale
            qty = raw_qty * mult
            if price_usd > 0.0 and qty > 0.0:
                converted.append(OrderBookLevel(price_usd=price_usd, qty=qty))
        converted.sort(key=lambda lvl: lvl.price_usd, reverse=reverse)
        return converted

    return OrderBookSnapshot(
        ts=ts,
        venue_name=venue_name,
        symbol=symbol,
        bids=_convert(raw_bids, reverse=True),
        asks=_convert(raw_asks, reverse=False),
    )
