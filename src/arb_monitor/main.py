"""CLI entrypoint and async scheduler for the read-only Web3 arbitrage monitor."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from arb_monitor.config import AppSettings
from arb_monitor.pipeline import FixturePipelineFactory, MonitorPipeline


def build_arg_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser for arb_monitor."""
    parser = argparse.ArgumentParser(
        prog="arb-monitor",
        description="Read-only cross-venue Web3 arbitrage monitor & AI anomaly analyst.",
    )
    parser.add_argument(
        "--config",
        default="config/settings.example.yaml",
        help="Path to YAML settings file (default: config/settings.example.yaml).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single pass (or all recorded frames in --dry-run) and exit.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Replay recorded offline market bundle with zero live network calls.",
    )
    parser.add_argument(
        "--fixture-bundle",
        default=None,
        help="Optional custom path to recorded market bundle JSON for --dry-run.",
    )
    parser.add_argument(
        "--max-cycles",
        type=int,
        default=None,
        help="Optional maximum number of polling cycles before graceful shutdown.",
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Optional override for storage.data_dir.",
    )
    return parser


def _resolve_repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


async def async_main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments, run the monitor pipeline, print alert cards, and flush on exit."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    args = build_arg_parser().parse_args(argv)
    repo_root = _resolve_repo_root()

    config_path = Path(args.config)
    if not config_path.is_absolute() and not config_path.exists():
        candidate = repo_root / config_path
        if candidate.exists():
            config_path = candidate

    settings = AppSettings.from_yaml(config_path)
    if args.data_dir is not None:
        settings.storage.data_dir = args.data_dir

    if args.dry_run:
        bundle_path = (
            Path(args.fixture_bundle)
            if args.fixture_bundle
            else (repo_root / "tests" / "fixtures" / "recorded_market_bundle.json")
        )
        pipeline = FixturePipelineFactory.build(
            settings=settings,
            bundle_path=bundle_path,
            repo_root=repo_root,
        )
        if args.once and args.max_cycles is None:
            bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
            frame_count = max(1, len(bundle.get("frames", [])))
            summaries = []
            try:
                for _ in range(frame_count):
                    summaries.append(await pipeline.run_cycle())
            finally:
                await pipeline.close()
        else:
            max_cycles = args.max_cycles if args.max_cycles is not None else 1
            try:
                summaries = await pipeline.run_loop(max_cycles=max_cycles)
            finally:
                await pipeline.close()
    else:
        pipeline = MonitorPipeline.from_settings(settings, repo_root=repo_root)
        max_cycles = 1 if (args.once and args.max_cycles is None) else args.max_cycles
        try:
            summaries = await pipeline.run_loop(max_cycles=max_cycles)
        finally:
            await pipeline.close()

    for summary in summaries:
        for card in summary.rendered_cards:
            print(card)
            print()

    return 0


def configure_event_loop_policy() -> None:
    """Use SelectorEventLoop on Windows so aiohttp/aiodns works in CCXT."""
    if sys.platform == "win32" and hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
        policy = asyncio.get_event_loop_policy()
        if not isinstance(policy, asyncio.WindowsSelectorEventLoopPolicy):
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


if __name__ == "__main__":
    configure_event_loop_policy()
    raise SystemExit(asyncio.run(async_main()))
