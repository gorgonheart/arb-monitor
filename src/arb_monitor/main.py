"""CLI entrypoint and async scheduler for the read-only Web3 arbitrage monitor."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from rich.console import Console
from rich.table import Table

from arb_monitor.config import AppSettings
from arb_monitor.ops import resolve_proxy_routes
from arb_monitor.pipeline import CycleSummary, FixturePipelineFactory, MonitorPipeline
from arb_monitor.runtime import configure_event_loop_policy, load_env_file
from arb_monitor.ui.server import create_console_app

__all__ = ["async_main", "build_arg_parser", "configure_event_loop_policy", "render_rich_summary"]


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
        "--max-duration-s",
        type=float,
        default=None,
        help="Optional wall-clock budget in seconds; stops gracefully once exceeded.",
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Optional override for storage.data_dir.",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Serve the read-only FastAPI Web Console alongside the monitor pipeline.",
    )
    parser.add_argument(
        "--ui-only",
        action="store_true",
        help="Serve only the read-only FastAPI Web Console over existing data_dir.",
    )
    parser.add_argument(
        "--host",
        default=None,
        help="Console HTTP bind host (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=None,
        help="Console HTTP bind port (default: 8787).",
    )
    parser.add_argument(
        "--print-table",
        action="store_true",
        help="Render a Rich ranked multi-hop summary table after each cycle.",
    )
    return parser


def _resolve_repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def render_rich_summary(summary: CycleSummary) -> None:
    """Render a Rich summary table for ranked Phase 2 candidate packets."""
    console = Console()
    table = Table(title=f"arb-monitor Cycle {summary.ts.isoformat()}")
    table.add_column("Rank", justify="right")
    table.add_column("Symbol")
    table.add_column("Tier")
    table.add_column("Score", justify="right")
    table.add_column("Route")
    table.add_column("Hops/Legs", justify="center")
    table.add_column("Dur(s)", justify="right")
    table.add_column("Net Spread", justify="right")
    table.add_column("Opt Profit", justify="right")

    for pkt in summary.top_packets:
        table.add_row(
            f"#{pkt.rank}",
            pkt.target_symbol,
            pkt.handoff_tier,
            f"{pkt.actionability_score:.1f}",
            pkt.route_type,
            f"{pkt.hop_count}/{pkt.leg_count}",
            str(pkt.estimated_total_duration_s),
            f"{pkt.expected_net_spread_pct * 100:.2f}%",
            f"${pkt.expected_net_profit_usd:.2f}",
        )
    console.print(table)


async def _serve_console(data_dir: Path, host: str, port: int, repo=None) -> None:
    import uvicorn

    app = create_console_app(data_dir=data_dir, repo=repo)
    config = uvicorn.Config(app=app, host=host, port=port, log_level="warning")
    server = uvicorn.Server(config)
    await server.serve()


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

    data_dir = Path(settings.storage.data_dir)
    if not data_dir.is_absolute() and not args.data_dir:
        data_dir = repo_root / data_dir

    host = args.host or settings.console.host
    port = args.port or settings.console.port

    if args.ui_only:
        await _serve_console(data_dir=data_dir, host=host, port=port)
        return 0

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
    else:
        resolved_proxies: dict[str, str | None] | None = None
        if settings.proxies.auto_discover and (
            settings.proxies.default == "auto"
            or any(v == "auto" for v in settings.proxies.routes.values())
        ):
            plan = await resolve_proxy_routes(settings)
            resolved_proxies = plan.routes
        pipeline = MonitorPipeline.from_settings(
            settings,
            repo_root=repo_root,
            resolved_proxies=resolved_proxies,
        )

    server_task: asyncio.Task[None] | None = None
    if args.serve or settings.console.enabled:
        import uvicorn

        app = create_console_app(data_dir=Path(pipeline.sink.base_dir), repo=pipeline.repo)
        uvi_cfg = uvicorn.Config(app=app, host=host, port=port, log_level="warning")
        uvi_server = uvicorn.Server(uvi_cfg)
        server_task = asyncio.create_task(uvi_server.serve())
    else:
        uvi_server = None

    try:
        if args.dry_run and args.once and args.max_cycles is None:
            bundle_path = (
                Path(args.fixture_bundle)
                if args.fixture_bundle
                else (repo_root / "tests" / "fixtures" / "recorded_market_bundle.json")
            )
            bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
            frame_count = max(1, len(bundle.get("frames", [])))
            summaries = []
            for _ in range(frame_count):
                summaries.append(await pipeline.run_cycle())
        else:
            max_cycles = 1 if (args.once and args.max_cycles is None) else args.max_cycles
            summaries = await pipeline.run_loop(
                max_cycles=max_cycles, max_duration_s=args.max_duration_s
            )
    finally:
        if server_task is not None and uvi_server is not None:
            uvi_server.should_exit = True
            await asyncio.gather(server_task, return_exceptions=True)
        await pipeline.close()

    for summary in summaries:
        if args.print_table:
            render_rich_summary(summary)
        for card in summary.rendered_cards:
            print(card)
            print()

    return 0


if __name__ == "__main__":
    load_env_file()
    configure_event_loop_policy()
    raise SystemExit(asyncio.run(async_main()))
