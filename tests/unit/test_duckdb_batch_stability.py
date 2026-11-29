from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from arb_monitor.models.market import CoarseQuote
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

NOW = datetime(2026, 11, 29, 12, 30, tzinfo=timezone.utc)


def _q(
    ts: datetime,
    cid: str,
    sym: str,
    vkey: str,
    price: float,
    *,
    bid: float | None = None,
    ask: float | None = None,
    vol15m: float = 20_000.0,
) -> CoarseQuote:
    vtype = "DEX" if ":" in vkey else "CEX"
    vname, chain_id = (vkey.split(":", 1) if ":" in vkey else (vkey, None))
    return CoarseQuote(
        ts=ts,
        canonical_id=cid,
        symbol=sym,
        venue_type=vtype,  # type: ignore[arg-type]
        venue_name=vname,
        venue_key=vkey,
        chain_id=chain_id,
        pool_or_pair=f"{sym}/USDT" if vtype == "CEX" else f"pool_{cid}",
        price_usd=price,
        bid_usd=bid if bid is not None else price,
        ask_usd=ask if ask is not None else price,
        volume_24h_usd=100_000.0,
        vol_15m_usd=vol15m,
        liquidity_usd=50_000.0 if vtype == "DEX" else None,
    )


@pytest.mark.asyncio
async def test_query_route_stability_batch_opens_one_connection_and_matches_single_queries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=10_000)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)

    # Flushed Parquet partition (earlier minutes)
    flushed_quotes: list[CoarseQuote] = []
    for m_ago in (12, 11, 10, 9, 8, 7, 6):
        ts = NOW - timedelta(minutes=m_ago)
        # 1. Persistent route: steady +0.40% spread
        flushed_quotes.append(_q(ts, "tok-persist", "PER", "binance", 10.0, vol15m=50_000.0))
        flushed_quotes.append(_q(ts, "tok-persist", "PER", "raydium:solana:mainnet", 10.40, vol15m=40_000.0))
        # 2. Decaying route: 0.60% -> 0.10%
        decay_px = 10.06 - (12 - m_ago) * 0.004
        flushed_quotes.append(_q(ts, "tok-decay", "DEC", "binance", 10.0, vol15m=30_000.0))
        flushed_quotes.append(_q(ts, "tok-decay", "DEC", "uniswap_v3:eip155:1", decay_px, vol15m=25_000.0))
        # 3. Gapped route: observed minutes with gap at m_ago == 9, 8, 7 (no tok-gap quotes)
        if m_ago in (12, 11, 10):
            flushed_quotes.append(_q(ts, "tok-gap", "GAP", "binance", 5.0, vol15m=10_000.0))
            flushed_quotes.append(_q(ts, "tok-gap", "GAP", "pancakeswap:eip155:56", 5.05, vol15m=8_000.0))

    await sink.enqueue_coarse_quotes(flushed_quotes)
    await sink.flush_all()

    # In-memory buffered rows (most recent minutes)
    buffered_quotes: list[CoarseQuote] = []
    for m_ago in (5, 4, 3, 2, 1, 0):
        ts = NOW - timedelta(minutes=m_ago)
        buffered_quotes.append(_q(ts, "tok-persist", "PER", "binance", 10.0, vol15m=55_000.0))
        buffered_quotes.append(_q(ts, "tok-persist", "PER", "raydium:solana:mainnet", 10.40, vol15m=45_000.0))
        decay_px = 10.06 - (12 - m_ago) * 0.004
        buffered_quotes.append(_q(ts, "tok-decay", "DEC", "binance", 10.0, vol15m=32_000.0))
        buffered_quotes.append(_q(ts, "tok-decay", "DEC", "uniswap_v3:eip155:1", decay_px, vol15m=26_000.0))
        if m_ago in (1, 0):
            buffered_quotes.append(_q(ts, "tok-gap", "GAP", "binance", 5.0, vol15m=12_000.0))
            buffered_quotes.append(_q(ts, "tok-gap", "GAP", "pancakeswap:eip155:56", 5.05, vol15m=9_000.0))
    await sink.enqueue_coarse_quotes(buffered_quotes)

    routes = [
        ("tok-persist", "binance", "raydium:solana:mainnet", 500.0),
        ("tok-decay", "binance", "uniswap_v3:eip155:1", 1000.0),
        ("tok-gap", "binance", "pancakeswap:eip155:56", 500.0),
        ("tok-missing", "binance", "aerodrome:eip155:8453", 500.0),
    ]

    orig_open = repo._open_table_connection
    open_calls = 0

    def _spy_open(*args, **kwargs):  # type: ignore[no-untyped-def]
        nonlocal open_calls
        open_calls += 1
        return orig_open(*args, **kwargs)

    monkeypatch.setattr(repo, "_open_table_connection", _spy_open)

    assert repo.query_route_stability_batch([], now_ts=NOW) == {}
    assert open_calls == 0

    batch_res = repo.query_route_stability_batch(
        routes,
        now_ts=NOW,
        coarse_threshold_pct=0.15,
        max_cycle_gap_s=300.0,
    )
    assert open_calls == 1

    for cid, buy_v, sell_v, opt_usd in routes:
        single = repo.query_route_stability(
            cid,
            buy_v,
            sell_v,
            NOW,
            opt_usd,
            coarse_threshold_pct=0.15,
            max_cycle_gap_s=300.0,
        )
        assert batch_res[(cid, buy_v, sell_v)] == single


@pytest.mark.asyncio
async def test_query_route_stability_batch_list_preserves_distinct_optimal_sizes_for_same_route(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=10_000)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    quotes = [
        _q(NOW - timedelta(minutes=2), "tok-dup", "DUP", "binance", 10.0, vol15m=10_000.0),
        _q(NOW - timedelta(minutes=2), "tok-dup", "DUP", "raydium:solana:mainnet", 10.4, vol15m=1_000.0),
        _q(NOW - timedelta(minutes=1), "tok-dup", "DUP", "binance", 10.0, vol15m=10_000.0),
        _q(NOW - timedelta(minutes=1), "tok-dup", "DUP", "raydium:solana:mainnet", 10.4, vol15m=1_000.0),
    ]
    await sink.enqueue_coarse_quotes(quotes)

    orig_open = repo._open_table_connection
    open_calls = 0

    def _spy_open(*args, **kwargs):  # type: ignore[no-untyped-def]
        nonlocal open_calls
        open_calls += 1
        return orig_open(*args, **kwargs)

    monkeypatch.setattr(repo, "_open_table_connection", _spy_open)

    routes = [
        ("tok-dup", "binance", "raydium:solana:mainnet", 5000.0),
        ("tok-dup", "binance", "raydium:solana:mainnet", 0.0),
    ]
    res = repo.query_route_stability_batch_list(
        routes,
        now_ts=NOW,
        coarse_threshold_pct=0.15,
        max_cycle_gap_s=300.0,
    )
    assert open_calls == 1
    assert len(res) == 2
    assert res[0].low_sell_turnover_warning is True
    assert res[1].low_sell_turnover_warning is False
