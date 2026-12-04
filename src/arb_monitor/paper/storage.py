"""Atomic Hive-partitioned Parquet sink and DuckDB reader for M3 paper_trades."""

from __future__ import annotations

import asyncio
import math
import os
import time
from collections import defaultdict
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

import structlog

from arb_monitor.paper.models import PaperDecisionEvent, PaperTradeRecord
from arb_monitor.storage.repository import (
    _list_pruned_parquet_files,
    _missing_field_projection,
    _present_field_projection,
)

PAPER_TRADES_ARROW_SCHEMA = pa.schema(
    [
        pa.field("trade_id", pa.string(), nullable=False),
        pa.field("candidate_id", pa.string(), nullable=False),
        pa.field("path_signature", pa.string(), nullable=False),
        pa.field("route_type", pa.string(), nullable=False),
        pa.field("target_canonical_id", pa.string(), nullable=False),
        pa.field("target_symbol", pa.string(), nullable=False),
        pa.field("handoff_tier", pa.string(), nullable=False),
        pa.field("capital_mode", pa.string(), nullable=False),
        pa.field("t0_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("t_exit_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("simulated_transit_s", pa.float64(), nullable=False),
        pa.field("capital_usd", pa.float64(), nullable=False),
        pa.field("predicted_net_spread_pct", pa.float64(), nullable=False),
        pa.field("predicted_net_profit_usd", pa.float64(), nullable=False),
        pa.field("realized_v_out_usd", pa.float64(), nullable=False),
        pa.field("realized_net_spread_pct", pa.float64(), nullable=False),
        pa.field("realized_net_profit_usd", pa.float64(), nullable=False),
        pa.field("drift_usd", pa.float64(), nullable=False),
        pa.field("drift_bps", pa.float64(), nullable=False),
        pa.field("exit_quote_rtt_ms", pa.float64(), nullable=False),
        pa.field("exit_feasible", pa.bool_(), nullable=False),
        pa.field("exit_infeasible_reason", pa.string(), nullable=True),
        pa.field("win", pa.bool_(), nullable=False),
        pa.field("wallet_status_verified", pa.bool_(), nullable=True),
        pa.field("ai_verdict", pa.string(), nullable=True),
        pa.field("downsized_from_usd", pa.float64(), nullable=True),
        pa.field("total_trading_fee_usd", pa.float64(), nullable=True),
        pa.field("total_gas_fee_usd", pa.float64(), nullable=True),
        pa.field("total_slippage_usd", pa.float64(), nullable=True),
        pa.field("legs_json", pa.string(), nullable=False),
    ]
)


def _normalize_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _record_to_row(record: PaperTradeRecord) -> dict[str, Any]:
    return {
        "trade_id": record.trade_id,
        "candidate_id": record.candidate_id,
        "path_signature": record.path_signature,
        "route_type": record.route_type,
        "target_canonical_id": record.target_canonical_id,
        "target_symbol": record.target_symbol,
        "handoff_tier": record.handoff_tier,
        "capital_mode": record.capital_mode,
        "t0_ts": _normalize_utc(record.t0_ts),
        "t_exit_ts": _normalize_utc(record.t_exit_ts),
        "simulated_transit_s": float(record.simulated_transit_s),
        "capital_usd": float(record.capital_usd),
        "predicted_net_spread_pct": float(record.predicted_net_spread_pct),
        "predicted_net_profit_usd": float(record.predicted_net_profit_usd),
        "realized_v_out_usd": float(record.realized_v_out_usd),
        "realized_net_spread_pct": float(record.realized_net_spread_pct),
        "realized_net_profit_usd": float(record.realized_net_profit_usd),
        "drift_usd": float(record.drift_usd),
        "drift_bps": float(record.drift_bps),
        "exit_quote_rtt_ms": float(record.exit_quote_rtt_ms),
        "exit_feasible": bool(record.exit_feasible),
        "exit_infeasible_reason": record.exit_infeasible_reason,
        "win": bool(record.win),
        "wallet_status_verified": record.wallet_status_verified,
        "ai_verdict": record.ai_verdict,
        "downsized_from_usd": record.downsized_from_usd,
        "total_trading_fee_usd": float(record.total_trading_fee_usd),
        "total_gas_fee_usd": float(record.total_gas_fee_usd),
        "total_slippage_usd": float(record.total_slippage_usd),
        "legs_json": record.legs_json,
    }


class PaperTradeSink:
    """Atomic Hive-partitioned Parquet writer for M3 paper_trades."""

    def __init__(self, base_dir: Path) -> None:
        self.base_dir = Path(base_dir)
        self._lock = asyncio.Lock()
        self._seq = 0

    def write_records(self, records: Sequence[PaperTradeRecord]) -> list[Path]:
        """Atomically persist one or more PaperTradeRecord rows into dt=YYYY-MM-DD partitions."""
        if not records:
            return []
        partitions: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for rec in records:
            row = _record_to_row(rec)
            dt = row["t0_ts"].strftime("%Y-%m-%d")
            partitions[dt].append(row)

        written: list[Path] = []
        epoch_ms = int(time.time() * 1000)
        for dt, part_rows in sorted(partitions.items()):
            part_dir = self.base_dir / "timeseries" / "paper_trades" / f"dt={dt}"
            part_dir.mkdir(parents=True, exist_ok=True)
            self._seq += 1
            final_path = part_dir / f"part-{epoch_ms}-{self._seq}.parquet"
            tmp_path = part_dir / f".part-{epoch_ms}-{self._seq}.parquet.tmp"
            table = pa.Table.from_pylist(part_rows, schema=PAPER_TRADES_ARROW_SCHEMA)
            pq.write_table(table, tmp_path)
            os.replace(tmp_path, final_path)
            written.append(final_path)
        return written

    async def write_trade(self, record: PaperTradeRecord) -> list[Path]:
        """Coroutine-safe wrapper persisting a single PaperTradeRecord."""
        async with self._lock:
            return self.write_records([record])


def query_paper_trades(
    base_dir: Path,
    *,
    hours: float | None = None,
    now_ts: datetime | None = None,
    since_ts: datetime | None = None,
    anchor_mode: str = "now",
) -> pl.DataFrame:
    """Query Hive-partitioned paper_trades via DuckDB ordered by t0_ts ASC.

    Defaults to anchoring ``hours`` against ``now_ts`` (current UTC time) so idle
    supply droughts never silently pull older historical trades into the window.
    """
    table_dir = Path(base_dir) / "timeseries" / "paper_trades"
    anchor_now = _normalize_utc(now_ts) if now_ts is not None else datetime.now(timezone.utc)
    norm_since = _normalize_utc(since_ts) if since_ts is not None else None

    min_dt: date | None = None
    if norm_since is not None:
        min_dt = (norm_since - timedelta(days=1)).date()
    elif hours is not None and hours > 0.0 and table_dir.exists():
        if anchor_mode == "latest_trade":
            dates: list[date] = []
            for entry in table_dir.iterdir():
                if entry.is_dir() and entry.name.startswith("dt="):
                    try:
                        dates.append(date.fromisoformat(entry.name[3:]))
                    except ValueError:
                        continue
            if dates:
                min_dt = max(dates) - timedelta(days=math.ceil(hours / 24.0) + 1)
        else:
            min_dt = (anchor_now - timedelta(hours=hours) - timedelta(days=1)).date()

    parquet_files = _list_pruned_parquet_files(table_dir, min_dt=min_dt)
    if not parquet_files:
        return pl.from_arrow(pa.Table.from_pylist([], schema=PAPER_TRADES_ARROW_SCHEMA))

    conn = duckdb.connect(":memory:")
    conn.execute("SET TimeZone = 'UTC'")
    try:
        file_paths = [p.as_posix() for p in parquet_files]
        conn.read_parquet(
            file_paths, hive_partitioning=True, union_by_name=True
        ).create_view("paper_trades")
        disk_cols = {
            str(row[0])
            for row in conn.execute("DESCRIBE paper_trades").fetchall()
        }
        select_cols = ", ".join(
            _present_field_projection(field)
            if field.name in disk_cols
            else _missing_field_projection(field)
            for field in PAPER_TRADES_ARROW_SCHEMA
        )
        if norm_since is not None:
            if now_ts is not None:
                return conn.sql(
                    f"SELECT {select_cols} FROM paper_trades WHERE t0_ts >= ? AND t0_ts <= ? ORDER BY t0_ts ASC",
                    params=[norm_since, anchor_now],
                ).pl()
            return conn.sql(
                f"SELECT {select_cols} FROM paper_trades WHERE t0_ts >= ? ORDER BY t0_ts ASC",
                params=[norm_since],
            ).pl()
        if hours is not None and hours > 0.0:
            if anchor_mode == "latest_trade":
                max_rows = conn.execute("SELECT MAX(t0_ts) FROM paper_trades").fetchall()
                max_ts = max_rows[0][0] if max_rows else None
                if max_ts is None:
                    return pl.from_arrow(pa.Table.from_pylist([], schema=PAPER_TRADES_ARROW_SCHEMA))
                cutoff = _normalize_utc(max_ts) - timedelta(hours=hours)
                return conn.sql(
                    f"SELECT {select_cols} FROM paper_trades WHERE t0_ts >= ? ORDER BY t0_ts ASC",
                    params=[cutoff],
                ).pl()
            cutoff = anchor_now - timedelta(hours=hours)
            return conn.sql(
                f"SELECT {select_cols} FROM paper_trades WHERE t0_ts >= ? AND t0_ts <= ? ORDER BY t0_ts ASC",
                params=[cutoff, anchor_now],
            ).pl()
        return conn.sql(
            f"SELECT {select_cols} FROM paper_trades ORDER BY t0_ts ASC"
        ).pl()
    finally:
        conn.close()


def append_paper_decision(base_dir: Path, event: PaperDecisionEvent) -> None:
    """Append one structured PaperDecisionEvent JSON line to <base_dir>/paper_decisions.jsonl."""
    try:
        out_dir = Path(base_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        path = out_dir / "paper_decisions.jsonl"
        line = event.model_dump_json() + "\n"
        with path.open("a", encoding="utf-8") as fh:
            fh.write(line)
    except Exception as exc:
        structlog.get_logger().warning("paper_decision_log_write_failed", error=str(exc))


def query_paper_decisions(
    base_dir: Path,
    *,
    hours: float = 168.0,
    now_ts: datetime | None = None,
    since_ts: datetime | None = None,
) -> list[PaperDecisionEvent]:
    """Load PaperDecisionEvent rows within the trailing window from paper_decisions.jsonl."""
    path = Path(base_dir) / "paper_decisions.jsonl"
    if not path.exists():
        return []
    anchor = _normalize_utc(now_ts) if now_ts is not None else datetime.now(timezone.utc)
    cutoff = (
        _normalize_utc(since_ts)
        if since_ts is not None
        else anchor - timedelta(hours=max(0.0, float(hours)))
    )
    events: list[PaperDecisionEvent] = []
    try:
        with path.open("r", encoding="utf-8") as fh:
            for raw in fh:
                line = raw.strip()
                if not line:
                    continue
                try:
                    ev = PaperDecisionEvent.model_validate_json(line)
                except Exception:
                    continue
                if _normalize_utc(ev.ts) >= cutoff:
                    events.append(ev)
    except Exception:
        return []
    return events
