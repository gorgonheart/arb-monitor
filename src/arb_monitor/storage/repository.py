"""Stateless DuckDB analytical repository unioning flushed Hive Parquet and live sink buffers."""

from __future__ import annotations

import math
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import polars as pl
import pyarrow as pa

from arb_monitor.engine.stability_calc import compute_stability_metrics
from arb_monitor.models.analysis import StabilityMetrics
from arb_monitor.storage.sink import (
    CANDIDATE_PACKETS_ARROW_SCHEMA,
    COARSE_QUOTES_ARROW_SCHEMA,
    CYCLE_TELEMETRY_ARROW_SCHEMA,
    VERIFIED_ANOMALIES_ARROW_SCHEMA,
    BufferedParquetSink,
)


def _normalize_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def _parse_hive_dt(name: str) -> date | None:
    if not name.startswith("dt="):
        return None
    try:
        return date.fromisoformat(name[3:])
    except ValueError:
        return None


def _list_pruned_parquet_files(
    table_dir: Path,
    *,
    min_dt: date | None = None,
    max_dt: date | None = None,
) -> list[Path]:
    """List Parquet files under table_dir while pruning Hive dt=YYYY-MM-DD directories."""
    if not table_dir.exists():
        return []
    files: list[Path] = []
    for entry in table_dir.iterdir():
        if entry.is_dir():
            part_dt = _parse_hive_dt(entry.name)
            if part_dt is not None:
                if (min_dt is not None and part_dt < min_dt) or (
                    max_dt is not None and part_dt > max_dt
                ):
                    continue
            files.extend(entry.rglob("*.parquet"))
        elif entry.is_file() and entry.suffix == ".parquet":
            files.append(entry)
    return sorted(files)


def _latest_partition_date(table_dir: Path) -> date | None:
    if not table_dir.exists():
        return None
    dates = [
        part_dt
        for entry in table_dir.iterdir()
        if entry.is_dir() and (part_dt := _parse_hive_dt(entry.name)) is not None
    ]
    return max(dates) if dates else None


def _arrow_type_to_duckdb(arrow_type: pa.DataType) -> str:
    if pa.types.is_int64(arrow_type):
        return "BIGINT"
    if pa.types.is_integer(arrow_type):
        return "INTEGER"
    if pa.types.is_floating(arrow_type):
        return "DOUBLE"
    if pa.types.is_boolean(arrow_type):
        return "BOOLEAN"
    if pa.types.is_timestamp(arrow_type):
        return "TIMESTAMPTZ"
    return "VARCHAR"


def _present_field_projection(field: pa.Field) -> str:
    if not field.nullable:
        sql_type = _arrow_type_to_duckdb(field.type)
        if pa.types.is_integer(field.type):
            return f"COALESCE(CAST({field.name} AS {sql_type}), 0) AS {field.name}"
        if pa.types.is_floating(field.type):
            return f"COALESCE(CAST({field.name} AS {sql_type}), 0.0) AS {field.name}"
        if pa.types.is_boolean(field.type):
            return f"COALESCE(CAST({field.name} AS BOOLEAN), FALSE) AS {field.name}"
        if pa.types.is_string(field.type):
            return f"COALESCE(CAST({field.name} AS VARCHAR), '') AS {field.name}"
    return field.name


def _missing_field_projection(field: pa.Field) -> str:
    sql_type = _arrow_type_to_duckdb(field.type)
    if not field.nullable:
        if pa.types.is_integer(field.type):
            return f"CAST(0 AS {sql_type}) AS {field.name}"
        if pa.types.is_floating(field.type):
            return f"CAST(0.0 AS {sql_type}) AS {field.name}"
        if pa.types.is_boolean(field.type):
            return f"CAST(FALSE AS BOOLEAN) AS {field.name}"
        if pa.types.is_string(field.type):
            return f"'' AS {field.name}"
    return f"CAST(NULL AS {sql_type}) AS {field.name}"


class DuckDBRepository:
    """Ephemeral in-memory DuckDB query runner across Parquet partitions and memory buffers."""

    def __init__(self, base_dir: Path, sink: BufferedParquetSink | None = None) -> None:
        self.base_dir = Path(base_dir)
        self.sink = sink

    def _open_table_connection(
        self,
        table_name: str,
        schema: pa.Schema,
        buffer_rows: list[dict[str, Any]],
        *,
        min_dt: date | None = None,
        max_dt: date | None = None,
    ) -> duckdb.DuckDBPyConnection | None:
        table_dir = self.base_dir / "timeseries" / table_name
        parquet_files = _list_pruned_parquet_files(
            table_dir, min_dt=min_dt, max_dt=max_dt
        )

        if not parquet_files and not buffer_rows:
            return None

        conn = duckdb.connect(":memory:")
        conn.execute("SET TimeZone = 'UTC'")
        select_cols = ", ".join(field.name for field in schema)

        sources: list[str] = []
        if parquet_files:
            file_paths = [p.as_posix() for p in parquet_files]
            conn.read_parquet(
                file_paths, hive_partitioning=True, union_by_name=True
            ).create_view(f"disk_{table_name}")
            disk_cols = {
                str(row[0])
                for row in conn.execute(f"DESCRIBE disk_{table_name}").fetchall()
            }
            disk_select_cols = ", ".join(
                _present_field_projection(field)
                if field.name in disk_cols
                else _missing_field_projection(field)
                for field in schema
            )
            sources.append(f"SELECT {disk_select_cols} FROM disk_{table_name}")

        if buffer_rows:
            mem_table = pa.Table.from_pylist(buffer_rows, schema=schema)
            conn.register(f"mem_{table_name}", mem_table)
            sources.append(f"SELECT {select_cols} FROM mem_{table_name}")

        union_sql = " UNION ALL ".join(sources)
        conn.execute(f"CREATE TEMP VIEW {table_name} AS {union_sql}")
        return conn

    def query_route_stability(
        self,
        canonical_id: str,
        buy_venue: str,
        sell_venue: str,
        now_ts: datetime,
        optimal_size_usd: float,
        coarse_threshold_pct: float = 0.15,
        max_cycle_gap_s: float = 180.0,
    ) -> StabilityMetrics:
        """Compute rolling 60m duration, 10m decay slope, and 15m bilateral turnover."""
        now_utc = _normalize_utc(now_ts)
        buffer_rows = self.sink.peek_coarse_quotes() if self.sink is not None else []
        conn = self._open_table_connection(
            "coarse_quotes",
            COARSE_QUOTES_ARROW_SCHEMA,
            buffer_rows,
            min_dt=(now_utc - timedelta(hours=2)).date(),
            max_dt=(now_utc + timedelta(days=1)).date(),
        )
        if conn is None:
            return compute_stability_metrics(
                spread_series=[],
                now_ts=now_utc,
                buy_vol_15m_usd=0.0,
                sell_vol_15m_usd=0.0,
                optimal_size_usd=optimal_size_usd,
                coarse_threshold_pct=coarse_threshold_pct,
                max_cycle_gap_s=max_cycle_gap_s,
            )

        try:
            window_60m = now_utc - timedelta(minutes=60)
            window_15m = now_utc - timedelta(minutes=15)

            spread_rows = conn.execute(
                """
                WITH bucketed AS (
                    SELECT
                        date_trunc('minute', ts) AS bucket_ts,
                        venue_key,
                        arg_max(COALESCE(NULLIF(ask_usd, 0.0), price_usd),
                                COALESCE(liquidity_usd, volume_24h_usd, 0.0)) AS eff_buy,
                        arg_max(COALESCE(NULLIF(bid_usd, 0.0), price_usd),
                                COALESCE(liquidity_usd, volume_24h_usd, 0.0)) AS eff_sell
                    FROM coarse_quotes
                    WHERE canonical_id = ?
                      AND venue_key IN (?, ?)
                      AND ts >= ?
                      AND ts <= ?
                    GROUP BY 1, 2
                )
                SELECT
                    b.bucket_ts,
                    (s.eff_sell - b.eff_buy) / b.eff_buy AS raw_spread_pct
                FROM bucketed b
                INNER JOIN bucketed s ON b.bucket_ts = s.bucket_ts
                WHERE b.venue_key = ?
                  AND s.venue_key = ?
                  AND b.eff_buy > 0
                ORDER BY b.bucket_ts ASC
                """,
                [canonical_id, buy_venue, sell_venue, window_60m, now_utc, buy_venue, sell_venue],
            ).fetchall()

            vol_rows = conn.execute(
                """
                SELECT
                    venue_key,
                    arg_max(COALESCE(vol_15m_usd, 0.0), ts) AS latest_vol_15m
                FROM coarse_quotes
                WHERE canonical_id = ?
                  AND venue_key IN (?, ?)
                  AND ts >= ?
                  AND ts <= ?
                GROUP BY venue_key
                """,
                [canonical_id, buy_venue, sell_venue, window_15m, now_utc],
            ).fetchall()

            observed_rows = conn.execute(
                """
                SELECT DISTINCT date_trunc('minute', ts) AS bucket_ts
                FROM coarse_quotes
                WHERE ts >= ?
                  AND ts <= ?
                ORDER BY bucket_ts ASC
                """,
                [window_60m, now_utc],
            ).fetchall()
        finally:
            conn.close()

        vol_map = {str(venue): float(vol or 0.0) for venue, vol in vol_rows}
        spread_series = [(_normalize_utc(ts_val), float(spread)) for ts_val, spread in spread_rows]
        observed_buckets = [_normalize_utc(row[0]) for row in observed_rows if row[0] is not None]

        return compute_stability_metrics(
            spread_series=spread_series,
            now_ts=now_utc,
            buy_vol_15m_usd=vol_map.get(buy_venue, 0.0),
            sell_vol_15m_usd=vol_map.get(sell_venue, 0.0),
            optimal_size_usd=optimal_size_usd,
            coarse_threshold_pct=coarse_threshold_pct,
            observed_buckets=observed_buckets,
            max_cycle_gap_s=max_cycle_gap_s,
        )

    def query_route_stability_batch_list(
        self,
        routes: Sequence[tuple[str, str, str, float]],
        now_ts: datetime,
        *,
        coarse_threshold_pct: float = 0.15,
        max_cycle_gap_s: float = 300.0,
    ) -> list[StabilityMetrics]:
        """Compute rolling 60m stability metrics per route tuple in exact input order."""
        if not routes:
            return []
        now_utc = _normalize_utc(now_ts)
        buffer_rows = self.sink.peek_coarse_quotes() if self.sink is not None else []
        conn = self._open_table_connection(
            "coarse_quotes",
            COARSE_QUOTES_ARROW_SCHEMA,
            buffer_rows,
            min_dt=(now_utc - timedelta(hours=2)).date(),
            max_dt=(now_utc + timedelta(days=1)).date(),
        )
        if conn is None:
            return [
                compute_stability_metrics(
                    spread_series=[],
                    now_ts=now_utc,
                    buy_vol_15m_usd=0.0,
                    sell_vol_15m_usd=0.0,
                    optimal_size_usd=opt_usd,
                    coarse_threshold_pct=coarse_threshold_pct,
                    max_cycle_gap_s=max_cycle_gap_s,
                )
                for _cid, _buy_v, _sell_v, opt_usd in routes
            ]

        cids = sorted({cid for cid, _, _, _ in routes})
        venues = sorted({v for _, b, s, _ in routes for v in (b, s)})
        cid_placeholders = ", ".join("?" for _ in cids)
        venue_placeholders = ", ".join("?" for _ in venues)
        window_60m = now_utc - timedelta(minutes=60)
        window_15m = now_utc - timedelta(minutes=15)

        try:
            bucket_rows = conn.execute(
                f"""
                SELECT
                    canonical_id,
                    venue_key,
                    date_trunc('minute', ts) AS bucket_ts,
                    arg_max(COALESCE(NULLIF(ask_usd, 0.0), price_usd),
                            COALESCE(liquidity_usd, volume_24h_usd, 0.0)) AS eff_buy,
                    arg_max(COALESCE(NULLIF(bid_usd, 0.0), price_usd),
                            COALESCE(liquidity_usd, volume_24h_usd, 0.0)) AS eff_sell
                FROM coarse_quotes
                WHERE canonical_id IN ({cid_placeholders})
                  AND venue_key IN ({venue_placeholders})
                  AND ts >= ?
                  AND ts <= ?
                GROUP BY 1, 2, 3
                """,
                [*cids, *venues, window_60m, now_utc],
            ).fetchall()

            vol_rows = conn.execute(
                f"""
                SELECT
                    canonical_id,
                    venue_key,
                    arg_max(COALESCE(vol_15m_usd, 0.0), ts) AS latest_vol_15m
                FROM coarse_quotes
                WHERE canonical_id IN ({cid_placeholders})
                  AND venue_key IN ({venue_placeholders})
                  AND ts >= ?
                  AND ts <= ?
                GROUP BY 1, 2
                """,
                [*cids, *venues, window_15m, now_utc],
            ).fetchall()

            observed_rows = conn.execute(
                """
                SELECT DISTINCT date_trunc('minute', ts) AS bucket_ts
                FROM coarse_quotes
                WHERE ts >= ?
                  AND ts <= ?
                ORDER BY bucket_ts ASC
                """,
                [window_60m, now_utc],
            ).fetchall()
        finally:
            conn.close()

        eff_by_key: dict[tuple[str, str], dict[datetime, tuple[float, float]]] = {}
        for cid, vkey, bucket_ts, eff_buy, eff_sell in bucket_rows:
            if bucket_ts is None or eff_buy is None or eff_sell is None:
                continue
            bts = _normalize_utc(bucket_ts)
            eff_by_key.setdefault((str(cid), str(vkey)), {})[bts] = (
                float(eff_buy),
                float(eff_sell),
            )

        vol_map: dict[tuple[str, str], float] = {
            (str(cid), str(vkey)): float(vol or 0.0) for cid, vkey, vol in vol_rows
        }
        observed_buckets = [_normalize_utc(row[0]) for row in observed_rows if row[0] is not None]

        results: list[StabilityMetrics] = []
        for cid, buy_v, sell_v, opt_usd in routes:
            buy_map = eff_by_key.get((cid, buy_v), {})
            sell_map = eff_by_key.get((cid, sell_v), {})
            spread_series = [
                (bts, (sell_map[bts][1] - buy_map[bts][0]) / buy_map[bts][0])
                for bts in sorted(buy_map.keys() & sell_map.keys())
                if buy_map[bts][0] > 0.0
            ]
            results.append(
                compute_stability_metrics(
                    spread_series=spread_series,
                    now_ts=now_utc,
                    buy_vol_15m_usd=vol_map.get((cid, buy_v), 0.0),
                    sell_vol_15m_usd=vol_map.get((cid, sell_v), 0.0),
                    optimal_size_usd=opt_usd,
                    coarse_threshold_pct=coarse_threshold_pct,
                    observed_buckets=observed_buckets,
                    max_cycle_gap_s=max_cycle_gap_s,
                )
            )
        return results

    def query_route_stability_batch(
        self,
        routes: Sequence[tuple[str, str, str, float]],
        now_ts: datetime,
        *,
        coarse_threshold_pct: float = 0.15,
        max_cycle_gap_s: float = 300.0,
    ) -> dict[tuple[str, str, str], StabilityMetrics]:
        """Compute rolling 60m stability metrics for candidate routes keyed by (cid, buy, sell)."""
        metrics_list = self.query_route_stability_batch_list(
            routes,
            now_ts,
            coarse_threshold_pct=coarse_threshold_pct,
            max_cycle_gap_s=max_cycle_gap_s,
        )
        return {
            (cid, buy_v, sell_v): metric
            for (cid, buy_v, sell_v, _opt_usd), metric in zip(routes, metrics_list)
        }

    def query_recent_price_trajectory(
        self,
        canonical_id: str,
        buy_venue: str,
        sell_venue: str,
        now_ts: datetime,
        window_minutes: int = 15,
    ) -> list[dict[str, Any]]:
        """Return minute-bucketed price & raw spread trajectory for Stage 3 AI context."""
        now_utc = _normalize_utc(now_ts)
        buffer_rows = self.sink.peek_coarse_quotes() if self.sink is not None else []
        conn = self._open_table_connection(
            "coarse_quotes",
            COARSE_QUOTES_ARROW_SCHEMA,
            buffer_rows,
            min_dt=(now_utc - timedelta(minutes=max(60, window_minutes * 2))).date(),
            max_dt=(now_utc + timedelta(days=1)).date(),
        )
        if conn is None:
            return []

        try:
            window_start = now_utc - timedelta(minutes=max(1, window_minutes))
            rows = conn.execute(
                """
                WITH bucketed AS (
                    SELECT
                        date_trunc('minute', ts) AS bucket_ts,
                        venue_key,
                        arg_max(COALESCE(NULLIF(ask_usd, 0.0), price_usd),
                                COALESCE(liquidity_usd, volume_24h_usd, 0.0)) AS eff_buy,
                        arg_max(COALESCE(NULLIF(bid_usd, 0.0), price_usd),
                                COALESCE(liquidity_usd, volume_24h_usd, 0.0)) AS eff_sell
                    FROM coarse_quotes
                    WHERE canonical_id = ?
                      AND venue_key IN (?, ?)
                      AND ts >= ?
                      AND ts <= ?
                    GROUP BY 1, 2
                ),
                buy_series AS (
                    SELECT bucket_ts, eff_buy FROM bucketed WHERE venue_key = ?
                ),
                sell_series AS (
                    SELECT bucket_ts, eff_sell FROM bucketed WHERE venue_key = ?
                )
                SELECT
                    COALESCE(b.bucket_ts, s.bucket_ts) AS bucket_ts,
                    b.eff_buy AS buy_price_usd,
                    s.eff_sell AS sell_price_usd
                FROM buy_series b
                FULL OUTER JOIN sell_series s ON b.bucket_ts = s.bucket_ts
                ORDER BY bucket_ts ASC
                """,
                [canonical_id, buy_venue, sell_venue, window_start, now_utc, buy_venue, sell_venue],
            ).fetchall()
        finally:
            conn.close()

        trajectory: list[dict[str, Any]] = []
        for bucket_ts, buy_price, sell_price in rows:
            ts_iso = _normalize_utc(bucket_ts).isoformat()
            raw_spread: float | None = None
            if buy_price is not None and sell_price is not None and buy_price > 0.0:
                raw_spread = float((sell_price - buy_price) / buy_price)
            trajectory.append(
                {
                    "ts": ts_iso,
                    "buy_price_usd": float(buy_price) if buy_price is not None else None,
                    "sell_price_usd": float(sell_price) if sell_price is not None else None,
                    "raw_spread_pct": raw_spread,
                }
            )
        return trajectory

    def query_verified_anomalies(self, limit: int = 100) -> pl.DataFrame:
        """Query recent Stage 2 verified_anomalies across Parquet partitions and memory buffer."""
        buffer_rows = self.sink.peek_verified_anomalies() if self.sink is not None else []
        conn = self._open_table_connection(
            "verified_anomalies", VERIFIED_ANOMALIES_ARROW_SCHEMA, buffer_rows
        )
        if conn is None:
            return pl.from_arrow(pa.Table.from_pylist([], schema=VERIFIED_ANOMALIES_ARROW_SCHEMA))

        try:
            return conn.sql(
                "SELECT * FROM verified_anomalies ORDER BY ts DESC LIMIT ?",
                params=[max(1, limit)],
            ).pl()
        finally:
            conn.close()

    def query_candidate_packets(self, limit: int = 100) -> pl.DataFrame:
        """Query recent Phase 2 candidate_packets across Parquet partitions and memory buffer."""
        buffer_rows = self.sink.peek_candidate_packets() if self.sink is not None else []
        conn = self._open_table_connection(
            "candidate_packets", CANDIDATE_PACKETS_ARROW_SCHEMA, buffer_rows
        )
        if conn is None:
            return pl.from_arrow(pa.Table.from_pylist([], schema=CANDIDATE_PACKETS_ARROW_SCHEMA))

        try:
            return conn.sql(
                "SELECT * FROM candidate_packets ORDER BY ts DESC, rank ASC LIMIT ?",
                params=[max(1, limit)],
            ).pl()
        finally:
            conn.close()

    def query_cycle_telemetry(
        self,
        hours: float = 72.0,
        limit: int = 10000,
        *,
        boundary_padding_s: float = 0.0,
    ) -> pl.DataFrame:
        """Query recent per-cycle telemetry across Parquet partitions and memory buffer."""
        pad_s = max(0.0, float(boundary_padding_s))
        buffer_rows = self.sink.peek_cycle_telemetry() if self.sink is not None else []
        latest_dt = _latest_partition_date(self.base_dir / "timeseries" / "cycle_telemetry")
        min_dt = (
            latest_dt - timedelta(days=math.ceil((hours + pad_s / 3600.0) / 24.0) + 1)
            if (hours > 0.0 and latest_dt is not None)
            else None
        )
        conn = self._open_table_connection(
            "cycle_telemetry",
            CYCLE_TELEMETRY_ARROW_SCHEMA,
            buffer_rows,
            min_dt=min_dt,
        )
        if conn is None:
            return pl.from_arrow(pa.Table.from_pylist([], schema=CYCLE_TELEMETRY_ARROW_SCHEMA))

        try:
            if hours > 0.0:
                max_rows = conn.execute("SELECT MAX(ts) FROM cycle_telemetry").fetchall()
                max_ts = max_rows[0][0] if max_rows else None
                if max_ts is None:
                    return pl.from_arrow(
                        pa.Table.from_pylist([], schema=CYCLE_TELEMETRY_ARROW_SCHEMA)
                    )
                cutoff = _normalize_utc(max_ts) - timedelta(hours=hours, seconds=pad_s)
                return conn.sql(
                    "SELECT * FROM cycle_telemetry WHERE ts >= ? ORDER BY ts DESC LIMIT ?",
                    params=[cutoff, max(1, limit)],
                ).pl()
            return conn.sql(
                "SELECT * FROM cycle_telemetry ORDER BY ts DESC LIMIT ?",
                params=[max(1, limit)],
            ).pl()
        finally:
            conn.close()

    def query_cex_quoted_assets(self, hours: float = 72.0) -> pl.DataFrame:
        """Distinct CEX-quoted (venue_name, canonical_id) pairs inside the trailing window.

        Used to measure *executability* coverage — of the assets a venue actually quotes,
        how many have a verified deposit/withdraw mapping — instead of the full-universe
        mapping ratio, which is dominated by assets that never enter a candidate path.
        """
        latest_dt = _latest_partition_date(self.base_dir / "timeseries" / "coarse_quotes")
        min_dt = (
            latest_dt - timedelta(days=math.ceil(hours / 24.0) + 1)
            if (hours > 0.0 and latest_dt is not None)
            else None
        )
        conn = self._open_table_connection(
            "coarse_quotes",
            COARSE_QUOTES_ARROW_SCHEMA,
            [],
            min_dt=min_dt,
        )
        if conn is None:
            return pl.DataFrame({"venue_name": [], "canonical_id": []})

        try:
            window_sql = "SELECT MAX(ts) FROM coarse_quotes"
            max_rows = conn.execute(window_sql).fetchall()
            max_ts = max_rows[0][0] if max_rows else None
            if max_ts is None:
                return pl.DataFrame({"venue_name": [], "canonical_id": []})
            cutoff = _normalize_utc(max_ts) - timedelta(hours=hours) if hours > 0.0 else None
            if cutoff is None:
                return conn.sql(
                    "SELECT DISTINCT venue_name, canonical_id FROM coarse_quotes "
                    "WHERE venue_type = 'CEX'"
                ).pl()
            return conn.sql(
                "SELECT DISTINCT venue_name, canonical_id FROM coarse_quotes "
                "WHERE venue_type = 'CEX' AND ts >= ?",
                params=[cutoff],
            ).pl()
        finally:
            conn.close()
