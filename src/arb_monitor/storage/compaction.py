"""Atomic daily Parquet compaction for completed Hive dt=YYYY-MM-DD partitions."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections.abc import Sequence
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel

DEFAULT_COMPACTION_TABLES: tuple[str, ...] = (
    "coarse_quotes",
    "verified_anomalies",
    "candidate_packets",
    "cycle_telemetry",
)


class CompactionResult(BaseModel):
    """Summary of one compacted (or dry-run eligible) Hive date partition."""

    table_name: str
    dt: str
    input_files: int
    rows_written: int
    output_path: str


def compact_completed_partitions(
    base_dir: Path,
    *,
    tables: Sequence[str] = DEFAULT_COMPACTION_TABLES,
    today_utc: date | None = None,
    min_files_to_compact: int = 2,
    dry_run: bool = False,
) -> list[CompactionResult]:
    """Merge multi-part Parquet files in completed past dt= partitions atomically.

    Active-day and future partitions (`part_dt >= effective_today`) are never touched.
    """
    effective_today = today_utc or datetime.now(timezone.utc).date()
    threshold = max(2, int(min_files_to_compact))
    results: list[CompactionResult] = []
    root = Path(base_dir) / "timeseries"

    for table_name in tables:
        table_dir = root / table_name
        if not table_dir.exists():
            continue
        for part_dir in sorted(table_dir.iterdir()):
            if not part_dir.is_dir() or not part_dir.name.startswith("dt="):
                continue
            dt_str = part_dir.name[3:]
            try:
                part_dt = date.fromisoformat(dt_str)
            except ValueError:
                continue
            if part_dt >= effective_today:
                continue

            part_files = sorted(
                f for f in part_dir.iterdir() if f.is_file() and f.suffix == ".parquet"
            )
            if len(part_files) < threshold:
                continue

            loaded = [pq.read_table(f) for f in part_files]
            combined = pa.concat_tables(loaded, promote_options="default")
            rows_written = int(combined.num_rows)
            epoch_ms = int(time.time() * 1000)
            out_path = part_dir / f"compact-{dt_str}-{epoch_ms}.parquet"

            if not dry_run:
                tmp_path = part_dir / f"compact-{dt_str}-{epoch_ms}.parquet.tmp"
                pq.write_table(combined, tmp_path, compression="snappy")
                os.replace(tmp_path, out_path)
                for old_file in part_files:
                    if old_file != out_path and old_file.exists():
                        old_file.unlink()

            results.append(
                CompactionResult(
                    table_name=table_name,
                    dt=dt_str,
                    input_files=len(part_files),
                    rows_written=rows_written,
                    output_path=str(out_path),
                )
            )

    return results


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-monitor-compact",
        description="Atomically compact completed Hive Parquet partitions.",
    )
    parser.add_argument("--data-dir", default="data", help="Base data directory (default: data).")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Report eligible partitions without mutating Parquet files on disk.",
    )
    parser.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON output.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    results = compact_completed_partitions(Path(args.data_dir), dry_run=args.dry_run)
    if args.as_json:
        print(json.dumps([r.model_dump() for r in results], indent=2))
    else:
        for r in results:
            prefix = "[dry-run] " if args.dry_run else ""
            print(
                f"{prefix}{r.table_name}/dt={r.dt}: "
                f"{r.input_files} files -> {r.rows_written} rows ({r.output_path})"
            )
        if not results:
            print("No completed partitions eligible for compaction.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
