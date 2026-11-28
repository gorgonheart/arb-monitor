from __future__ import annotations

import json
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arb_monitor.models.market import CoarseQuote
from arb_monitor.storage.compaction import CompactionResult, compact_completed_partitions
from arb_monitor.storage.repository import DuckDBRepository, _list_pruned_parquet_files
from arb_monitor.storage.sink import BufferedParquetSink

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_list_pruned_parquet_files_filters_hive_dt_partitions(tmp_path: Path) -> None:
    table_dir = tmp_path / "timeseries" / "coarse_quotes"
    for dt_str in ("2026-11-20", "2026-11-27", "2026-11-28"):
        part_dir = table_dir / f"dt={dt_str}"
        part_dir.mkdir(parents=True, exist_ok=True)
        (part_dir / "part-1.parquet").write_bytes(b"")

    selected = _list_pruned_parquet_files(
        table_dir,
        min_dt=date(2026, 11, 27),
        max_dt=date(2026, 11, 29),
    )
    rels = [p.relative_to(table_dir).as_posix() for p in selected]
    assert rels == [
        "dt=2026-11-27/part-1.parquet",
        "dt=2026-11-28/part-1.parquet",
    ]


@pytest.mark.asyncio
async def test_query_route_stability_bridges_utc_midnight_and_prunes_old_partitions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    old_ts = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
    prev_ts = datetime(2026, 11, 27, 23, 59, tzinfo=timezone.utc)
    curr_ts = datetime(2026, 11, 28, 0, 15, tzinfo=timezone.utc)

    def _pair(ts: datetime) -> list[CoarseQuote]:
        return [
            CoarseQuote(
                ts=ts,
                canonical_id="tok-1",
                symbol="TOK1",
                venue_type="CEX",
                venue_name="binance",
                venue_key="binance",
                pool_or_pair="TOK1/USDT",
                price_usd=1.0,
                ask_usd=1.0,
                bid_usd=1.0,
                volume_24h_usd=100_000.0,
                vol_15m_usd=10_000.0,
            ),
            CoarseQuote(
                ts=ts,
                canonical_id="tok-1",
                symbol="TOK1",
                venue_type="DEX",
                venue_name="raydium",
                venue_key="raydium:solana:mainnet",
                chain_id="solana:mainnet",
                pool_or_pair="TOK1/USDC",
                price_usd=1.3,
                ask_usd=1.3,
                bid_usd=1.3,
                volume_24h_usd=100_000.0,
                vol_15m_usd=10_000.0,
                liquidity_usd=50_000.0,
            ),
        ]

    await sink.enqueue_coarse_quotes([*_pair(old_ts), *_pair(prev_ts), *_pair(curr_ts)])
    await sink.flush_all()

    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    captured_ranges: list[tuple[date | None, date | None]] = []
    orig_open = repo._open_table_connection

    def _spy_open(table_name, schema, buffer_rows, *, min_dt=None, max_dt=None):
        captured_ranges.append((min_dt, max_dt))
        files = _list_pruned_parquet_files(
            tmp_path / "timeseries" / table_name, min_dt=min_dt, max_dt=max_dt
        )
        assert not any("dt=2026-11-20" in f.as_posix() for f in files)
        return orig_open(table_name, schema, buffer_rows, min_dt=min_dt, max_dt=max_dt)

    monkeypatch.setattr(repo, "_open_table_connection", _spy_open)

    metrics = repo.query_route_stability(
        canonical_id="tok-1",
        buy_venue="binance",
        sell_venue="raydium:solana:mainnet",
        now_ts=curr_ts,
        optimal_size_usd=500.0,
    )
    assert captured_ranges == [(date(2026, 11, 27), date(2026, 11, 29))]
    assert metrics.consecutive_duration_min >= 1


@pytest.mark.asyncio
async def test_compact_completed_partitions_preserves_rows_and_skips_active_day(
    tmp_path: Path,
) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    for idx in range(4):
        q = CoarseQuote(
            ts=datetime(2026, 11, 27, idx, 0, tzinfo=timezone.utc),
            canonical_id=f"tok-{idx}",
            symbol=f"T{idx}",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair=f"T{idx}/USDT",
            price_usd=float(idx + 1),
        )
        await sink.enqueue_coarse_quotes([q])
        await sink.flush_all()

    for idx in range(3):
        q = CoarseQuote(
            ts=datetime(2026, 11, 28, idx, 0, tzinfo=timezone.utc),
            canonical_id=f"live-{idx}",
            symbol=f"L{idx}",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair=f"L{idx}/USDT",
            price_usd=float(idx + 10),
        )
        await sink.enqueue_coarse_quotes([q])
        await sink.flush_all()

    past_dir = tmp_path / "timeseries" / "coarse_quotes" / "dt=2026-11-27"
    today_dir = tmp_path / "timeseries" / "coarse_quotes" / "dt=2026-11-28"
    assert len(list(past_dir.glob("*.parquet"))) == 4
    assert len(list(today_dir.glob("*.parquet"))) == 3

    dry_results = compact_completed_partitions(
        tmp_path, today_utc=date(2026, 11, 28), dry_run=True
    )
    assert len(dry_results) == 1
    assert isinstance(dry_results[0], CompactionResult)
    assert dry_results[0].input_files == 4
    assert dry_results[0].rows_written == 4
    assert len(list(past_dir.glob("*.parquet"))) == 4

    results = compact_completed_partitions(
        tmp_path, today_utc=date(2026, 11, 28), dry_run=False
    )
    assert len(results) == 1
    compacted_files = list(past_dir.glob("*.parquet"))
    assert len(compacted_files) == 1
    assert compacted_files[0].name.startswith("compact-2026-11-27-")
    table = pq.read_table(compacted_files[0])
    assert table.num_rows == 4
    assert sorted(table.column("canonical_id").to_pylist()) == [
        "tok-0",
        "tok-1",
        "tok-2",
        "tok-3",
    ]
    assert len(list(today_dir.glob("*.parquet"))) == 3


def test_compaction_cli_dry_run_emits_valid_json(tmp_path: Path) -> None:
    part_dir = tmp_path / "timeseries" / "cycle_telemetry" / "dt=2020-01-01"
    part_dir.mkdir(parents=True, exist_ok=True)
    t1 = pa.table({"a": [1, 2]})
    t2 = pa.table({"a": [3]})
    pq.write_table(t1, part_dir / "part-1.parquet")
    pq.write_table(t2, part_dir / "part-2.parquet")

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "arb_monitor.storage.compaction",
            "--data-dir",
            str(tmp_path),
            "--dry-run",
            "--json",
        ],
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
        env={"PYTHONPATH": str(REPO_ROOT / "src"), "SYSTEMROOT": "C:\\Windows"},
        timeout=60,
    )
    assert proc.returncode == 0, proc.stderr
    parsed = json.loads(proc.stdout)
    assert isinstance(parsed, list)
    assert len(parsed) == 1
    assert parsed[0]["table_name"] == "cycle_telemetry"
    assert parsed[0]["input_files"] == 2
    assert parsed[0]["rows_written"] == 3
