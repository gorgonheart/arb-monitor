"""Single-writer buffered Hive-partitioned Parquet sink with atomic file replacement."""

from __future__ import annotations

import asyncio
import os
import time
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from arb_monitor.models.analysis import VerifiedSpreadRecord
from arb_monitor.models.handoff import (
    CycleTelemetryRecord,
    ExecutionCandidatePacket,
    HandoffCycleSnapshot,
)
from arb_monitor.models.market import CoarseQuote

COARSE_QUOTES_ARROW_SCHEMA = pa.schema(
    [
        pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("canonical_id", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("venue_type", pa.string(), nullable=False),
        pa.field("venue_name", pa.string(), nullable=False),
        pa.field("venue_key", pa.string(), nullable=False),
        pa.field("chain_id", pa.string(), nullable=True),
        pa.field("pool_or_pair", pa.string(), nullable=False),
        pa.field("price_usd", pa.float64(), nullable=False),
        pa.field("bid_usd", pa.float64(), nullable=True),
        pa.field("ask_usd", pa.float64(), nullable=True),
        pa.field("volume_24h_usd", pa.float64(), nullable=False),
        pa.field("vol_15m_usd", pa.float64(), nullable=False),
        pa.field("liquidity_usd", pa.float64(), nullable=True),
        pa.field("deposit_ok", pa.bool_(), nullable=True),
        pa.field("withdraw_ok", pa.bool_(), nullable=True),
    ]
)

VERIFIED_ANOMALIES_ARROW_SCHEMA = pa.schema(
    [
        pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("canonical_id", pa.string(), nullable=False),
        pa.field("buy_venue", pa.string(), nullable=False),
        pa.field("sell_venue", pa.string(), nullable=False),
        pa.field("route_type", pa.string(), nullable=False),
        pa.field("raw_spread_pct", pa.float64(), nullable=False),
        pa.field("net_spread_500_pct", pa.float64(), nullable=True),
        pa.field("optimal_size_usd", pa.float64(), nullable=False),
        pa.field("max_single_profit_usd", pa.float64(), nullable=False),
        pa.field("consecutive_duration_min", pa.int32(), nullable=False),
        pa.field("decay_slope_10m", pa.float64(), nullable=False),
        pa.field("sell_venue_vol_15m_usd", pa.float64(), nullable=False),
        pa.field("goplus_risk_flags", pa.string(), nullable=False),
        pa.field("ai_verdict", pa.string(), nullable=False),
        pa.field("ai_report_json", pa.string(), nullable=False),
    ]
)

CANDIDATE_PACKETS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("candidate_id", pa.string(), nullable=False),
        pa.field("rank", pa.int32(), nullable=False),
        pa.field("handoff_tier", pa.string(), nullable=False),
        pa.field("actionability_score", pa.float64(), nullable=False),
        pa.field("target_canonical_id", pa.string(), nullable=False),
        pa.field("target_symbol", pa.string(), nullable=False),
        pa.field("route_type", pa.string(), nullable=False),
        pa.field("path_summary", pa.string(), nullable=False),
        pa.field("hop_count", pa.int32(), nullable=False),
        pa.field("leg_count", pa.int32(), nullable=False),
        pa.field("estimated_total_duration_s", pa.int32(), nullable=False),
        pa.field("optimal_capital_usd", pa.float64(), nullable=False),
        pa.field("expected_net_spread_pct", pa.float64(), nullable=False),
        pa.field("expected_net_profit_usd", pa.float64(), nullable=False),
        pa.field("projected_arrival_spread_pct", pa.float64(), nullable=False),
        pa.field("ai_verdict", pa.string(), nullable=False),
        pa.field("packet_json", pa.string(), nullable=False),
    ]
)

CYCLE_TELEMETRY_ARROW_SCHEMA = pa.schema(
    [
        pa.field("ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("cycle_number", pa.int32(), nullable=False),
        pa.field("cycle_duration_s", pa.float64(), nullable=False),
        pa.field("is_discovery_cycle", pa.bool_(), nullable=False),
        pa.field("coarse_quotes_count", pa.int32(), nullable=False),
        pa.field("stage1_noise_pools_filtered", pa.int32(), nullable=False),
        pa.field("stage1_paths_count", pa.int32(), nullable=False),
        pa.field("stage2_evaluated_count", pa.int32(), nullable=False),
        pa.field("edge_cache_hits", pa.int32(), nullable=False),
        pa.field("edge_cache_misses", pa.int32(), nullable=False),
        pa.field("edge_cache_hit_rate", pa.float64(), nullable=False),
        pa.field("tier_a_count", pa.int32(), nullable=False),
        pa.field("tier_b_count", pa.int32(), nullable=False),
        pa.field("watchlist_count", pa.int32(), nullable=False),
        pa.field("quarantined_count", pa.int32(), nullable=False),
        pa.field("rejected_count", pa.int32(), nullable=False),
        pa.field("ai_calls_count", pa.int32(), nullable=False),
        pa.field("alerts_dispatched", pa.int32(), nullable=False),
        pa.field("collector_error_count", pa.int32(), nullable=False),
        pa.field("collector_429_count", pa.int32(), nullable=False),
        pa.field("collector_cooldown_count", pa.int32(), nullable=False),
        pa.field("collector_call_failed_count", pa.int32(), nullable=False),
        pa.field("rate_limited_edge_count", pa.int32(), nullable=False),
        pa.field("wallet_verified_json", pa.string(), nullable=False),
    ]
)


def write_handoff_snapshot(base_dir: Path, snapshot: HandoffCycleSnapshot) -> Path:
    """Atomically write latest_candidates.json via temporary file + os.replace."""
    handoff_dir = Path(base_dir) / "handoff"
    handoff_dir.mkdir(parents=True, exist_ok=True)
    final_path = handoff_dir / "latest_candidates.json"
    tmp_path = handoff_dir / "latest_candidates.json.tmp"
    tmp_path.write_text(snapshot.model_dump_json(indent=2), encoding="utf-8")
    os.replace(tmp_path, final_path)
    return final_path


def _normalize_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


class BufferedParquetSink:
    """Coroutine-safe buffered writer flushing Hive-partitioned Parquet files atomically."""

    def __init__(
        self,
        base_dir: Path,
        max_rows: int = 5000,
        flush_interval_s: float = 300.0,
    ) -> None:
        self.base_dir = Path(base_dir)
        self.max_rows = max(1, max_rows)
        self.flush_interval_s = max(0.0, flush_interval_s)
        self._lock = asyncio.Lock()
        self._coarse_buffer: list[dict[str, Any]] = []
        self._anomaly_buffer: list[dict[str, Any]] = []
        self._candidate_packet_buffer: list[dict[str, Any]] = []
        self._cycle_telemetry_buffer: list[dict[str, Any]] = []
        self._last_flush_mono = time.monotonic()
        self._seq = 0

    def _should_auto_flush(self) -> bool:
        total_rows = (
            len(self._coarse_buffer)
            + len(self._anomaly_buffer)
            + len(self._candidate_packet_buffer)
            + len(self._cycle_telemetry_buffer)
        )
        if total_rows == 0:
            return False
        if total_rows >= self.max_rows:
            return True
        return (time.monotonic() - self._last_flush_mono) >= self.flush_interval_s

    async def enqueue_coarse_quotes(self, quotes: Sequence[CoarseQuote]) -> None:
        """Buffer CoarseQuote records and flush automatically if thresholds are exceeded."""
        if not quotes:
            return
        rows = [
            {
                "ts": _normalize_utc(q.ts),
                "canonical_id": q.canonical_id,
                "symbol": q.symbol,
                "venue_type": q.venue_type,
                "venue_name": q.venue_name,
                "venue_key": q.venue_key,
                "chain_id": q.chain_id,
                "pool_or_pair": q.pool_or_pair,
                "price_usd": float(q.price_usd),
                "bid_usd": float(q.bid_usd) if q.bid_usd is not None else None,
                "ask_usd": float(q.ask_usd) if q.ask_usd is not None else None,
                "volume_24h_usd": float(q.volume_24h_usd),
                "vol_15m_usd": float(q.vol_15m_usd),
                "liquidity_usd": float(q.liquidity_usd) if q.liquidity_usd is not None else None,
                "deposit_ok": q.deposit_ok,
                "withdraw_ok": q.withdraw_ok,
            }
            for q in quotes
        ]
        async with self._lock:
            self._coarse_buffer.extend(rows)
            if self._should_auto_flush():
                await self._flush_locked()

    async def enqueue_verified_anomaly(self, record: VerifiedSpreadRecord) -> None:
        """Buffer a VerifiedSpreadRecord audit row and flush automatically if thresholds hit."""
        row = {
            "ts": _normalize_utc(record.ts),
            "canonical_id": record.canonical_id,
            "buy_venue": record.buy_venue,
            "sell_venue": record.sell_venue,
            "route_type": record.route_type,
            "raw_spread_pct": float(record.raw_spread_pct),
            "net_spread_500_pct": (
                float(record.net_spread_500_pct) if record.net_spread_500_pct is not None else None
            ),
            "optimal_size_usd": float(record.optimal_size_usd),
            "max_single_profit_usd": float(record.max_single_profit_usd),
            "consecutive_duration_min": int(record.consecutive_duration_min),
            "decay_slope_10m": float(record.decay_slope_10m),
            "sell_venue_vol_15m_usd": float(record.sell_venue_vol_15m_usd),
            "goplus_risk_flags": record.goplus_risk_flags,
            "ai_verdict": record.ai_verdict,
            "ai_report_json": record.ai_report_json,
        }
        async with self._lock:
            self._anomaly_buffer.append(row)
            if self._should_auto_flush():
                await self._flush_locked()

    async def enqueue_candidate_packets(
        self, packets: Sequence[ExecutionCandidatePacket]
    ) -> None:
        """Buffer ExecutionCandidatePacket records and flush if thresholds are exceeded."""
        if not packets:
            return
        rows = [
            {
                "ts": _normalize_utc(pkt.ts),
                "candidate_id": pkt.candidate_id,
                "rank": int(pkt.rank),
                "handoff_tier": pkt.handoff_tier,
                "actionability_score": float(pkt.actionability_score),
                "target_canonical_id": pkt.target_canonical_id,
                "target_symbol": pkt.target_symbol,
                "route_type": pkt.route_type,
                "path_summary": pkt.path_summary,
                "hop_count": int(pkt.hop_count),
                "leg_count": int(pkt.leg_count),
                "estimated_total_duration_s": int(pkt.estimated_total_duration_s),
                "optimal_capital_usd": float(pkt.optimal_capital_usd),
                "expected_net_spread_pct": float(pkt.expected_net_spread_pct),
                "expected_net_profit_usd": float(pkt.expected_net_profit_usd),
                "projected_arrival_spread_pct": float(pkt.projected_arrival_spread_pct),
                "ai_verdict": pkt.ai_verdict,
                "packet_json": pkt.model_dump_json(),
            }
            for pkt in packets
        ]
        async with self._lock:
            self._candidate_packet_buffer.extend(rows)
            if self._should_auto_flush():
                await self._flush_locked()

    async def enqueue_cycle_telemetry(self, record: CycleTelemetryRecord) -> None:
        """Buffer a CycleTelemetryRecord row and flush automatically if thresholds hit."""
        row = {
            "ts": _normalize_utc(record.ts),
            "cycle_number": int(record.cycle_number),
            "cycle_duration_s": float(record.cycle_duration_s),
            "is_discovery_cycle": bool(record.is_discovery_cycle),
            "coarse_quotes_count": int(record.coarse_quotes_count),
            "stage1_noise_pools_filtered": int(record.stage1_noise_pools_filtered),
            "stage1_paths_count": int(record.stage1_paths_count),
            "stage2_evaluated_count": int(record.stage2_evaluated_count),
            "edge_cache_hits": int(record.edge_cache_hits),
            "edge_cache_misses": int(record.edge_cache_misses),
            "edge_cache_hit_rate": float(record.edge_cache_hit_rate),
            "tier_a_count": int(record.tier_a_count),
            "tier_b_count": int(record.tier_b_count),
            "watchlist_count": int(record.watchlist_count),
            "quarantined_count": int(record.quarantined_count),
            "rejected_count": int(record.rejected_count),
            "ai_calls_count": int(record.ai_calls_count),
            "alerts_dispatched": int(record.alerts_dispatched),
            "collector_error_count": int(record.collector_error_count),
            "collector_429_count": int(record.collector_429_count),
            "collector_cooldown_count": int(record.collector_cooldown_count),
            "collector_call_failed_count": int(record.collector_call_failed_count),
            "rate_limited_edge_count": int(record.rate_limited_edge_count),
            "wallet_verified_json": record.wallet_verified_json,
        }
        async with self._lock:
            self._cycle_telemetry_buffer.append(row)
            if self._should_auto_flush():
                await self._flush_locked()

    def peek_coarse_quotes(self) -> list[dict[str, Any]]:
        """Return a shallow snapshot of unflushed coarse quote rows."""
        return list(self._coarse_buffer)

    def peek_verified_anomalies(self) -> list[dict[str, Any]]:
        """Return a shallow snapshot of unflushed verified anomaly rows."""
        return list(self._anomaly_buffer)

    def peek_candidate_packets(self) -> list[dict[str, Any]]:
        """Return a shallow snapshot of unflushed candidate packet rows."""
        return list(self._candidate_packet_buffer)

    def peek_cycle_telemetry(self) -> list[dict[str, Any]]:
        """Return a shallow snapshot of unflushed cycle telemetry rows."""
        return list(self._cycle_telemetry_buffer)

    def _write_partitioned_table(
        self,
        table_name: str,
        rows: list[dict[str, Any]],
        schema: pa.Schema,
    ) -> list[Path]:
        if not rows:
            return []

        partitions: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            dt = row["ts"].strftime("%Y-%m-%d")
            partitions[dt].append(row)

        written: list[Path] = []
        epoch_ms = int(time.time() * 1000)

        for dt, part_rows in sorted(partitions.items()):
            part_dir = self.base_dir / "timeseries" / table_name / f"dt={dt}"
            part_dir.mkdir(parents=True, exist_ok=True)
            self._seq += 1
            final_path = part_dir / f"part-{epoch_ms}-{self._seq}.parquet"
            tmp_path = part_dir / f"part-{epoch_ms}-{self._seq}.parquet.tmp"

            arrow_table = pa.Table.from_pylist(part_rows, schema=schema)
            pq.write_table(arrow_table, tmp_path, compression="snappy")
            os.replace(tmp_path, final_path)
            written.append(final_path)

        return written

    async def _flush_locked(self) -> list[Path]:
        coarse_rows = self._coarse_buffer
        anomaly_rows = self._anomaly_buffer
        packet_rows = self._candidate_packet_buffer
        telemetry_rows = self._cycle_telemetry_buffer

        written: list[Path] = []
        if coarse_rows:
            written.extend(
                self._write_partitioned_table(
                    "coarse_quotes", coarse_rows, COARSE_QUOTES_ARROW_SCHEMA
                )
            )
            self._coarse_buffer = []
        if anomaly_rows:
            written.extend(
                self._write_partitioned_table(
                    "verified_anomalies", anomaly_rows, VERIFIED_ANOMALIES_ARROW_SCHEMA
                )
            )
            self._anomaly_buffer = []
        if packet_rows:
            written.extend(
                self._write_partitioned_table(
                    "candidate_packets", packet_rows, CANDIDATE_PACKETS_ARROW_SCHEMA
                )
            )
            self._candidate_packet_buffer = []
        if telemetry_rows:
            written.extend(
                self._write_partitioned_table(
                    "cycle_telemetry", telemetry_rows, CYCLE_TELEMETRY_ARROW_SCHEMA
                )
            )
            self._cycle_telemetry_buffer = []

        self._last_flush_mono = time.monotonic()
        return written

    async def flush_all(self) -> list[Path]:
        """Atomically flush all buffered coarse_quotes and verified_anomalies to Hive Parquet."""
        async with self._lock:
            return await self._flush_locked()
