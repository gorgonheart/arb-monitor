"""CLI entrypoint for M3 read-only paper-execution drift simulation and reports."""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Literal

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.ops import resolve_proxy_routes
from arb_monitor.paper.report import (
    MIN_M3_TRADES,
    generate_paper_drift_report,
    render_paper_report_markdown,
)
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import PaperTradeSink
from arb_monitor.runtime import configure_event_loop_policy, load_env_file


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-monitor-paper",
        description="Read-only M3 paper-execution drift simulator and report CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser(
        "run",
        help="Run the read-only paper-execution drift simulator against live candidates.",
    )
    run_p.add_argument("--config", default="config/settings.example.yaml", help="YAML settings path.")
    run_p.add_argument("--api-url", default=None, help="Optional monitor console API base URL (e.g. http://127.0.0.1:8790).")
    run_p.add_argument("--handoff-file", default=None, help="Optional path to handoff/latest_candidates.json.")
    run_p.add_argument("--tiers", default="TIER_A_TRIAL_EXEC", help="Comma-separated allowed handoff tiers.")
    run_p.add_argument("--capital-mode", choices=("trial", "optimal"), default="trial", help="Capital sizing mode.")
    run_p.add_argument("--data-dir", default=None, help="Override storage.data_dir for paper_trades.")
    run_p.add_argument("--poll-interval-s", type=float, default=10.0, help="Candidate poll interval in seconds.")
    run_p.add_argument("--min-repeat-interval-s", type=float, default=90.0, help="Cooldown seconds before re-trading the same path_signature (default: 90.0).")
    run_p.add_argument("--max-trades", type=int, default=None, help="Maximum paper trades before exit.")
    run_p.add_argument("--max-duration-hours", type=float, default=None, help="Maximum runtime in hours.")
    run_p.add_argument("--no-precheck-exit", action="store_true", help="Disable entry-side live exit feasibility precheck.")
    run_p.add_argument("--max-per-canonical", type=int, default=1, help="Max concurrent/per-cycle trades per canonical_id (default: 1).")
    run_p.add_argument("--allow-unaudited-tier-b", action="store_true", help="Allow TIER_B_AI_AUDIT_FIRST packets without ai_verdict=OPPORTUNITY.")
    run_p.add_argument("--no-optimal-downsize", action="store_true", help="Disable dynamic ladder downsizing during optimal-mode exit precheck.")
    run_p.add_argument("--min-precheck-spread-pct", type=float, default=None, help="Override minimum live precheck net spread for optimal downsizing.")

    rep_p = sub.add_parser(
        "report",
        help="Generate M3 paper-execution drift report and exit-gate verdict.",
    )
    rep_p.add_argument("--data-dir", default="data", help="Base data directory (default: data).")
    rep_p.add_argument("--hours", type=float, default=168.0, help="Trailing window in hours (default: 168).")
    rep_p.add_argument("--since", default=None, help="Explicit ISO-8601 window start timestamp (overrides --hours).")
    rep_p.add_argument("--anchor-mode", choices=("now", "latest_trade"), default="now", help="Window anchor mode (default: now).")
    rep_p.add_argument("--min-trades", type=int, default=MIN_M3_TRADES, help="Minimum trades for M3 gate.")
    rep_p.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON report.")
    rep_p.add_argument("--output", default=None, help="Optional Markdown output path.")
    return parser


def _build_cex_collectors(
    settings: AppSettings,
    *,
    resolved_proxies: Mapping[str, str | None],
    chain_registry: ChainRegistry | None = None,
) -> dict[str, CEXCollector]:
    """Build enabled CEX collectors with the effective egress proxy from the resolved route map."""

    def _site_proxy(site: str) -> str | None:
        key = site.strip().lower()
        if key in resolved_proxies:
            return resolved_proxies[key]
        return settings.proxies.resolve_static(key)

    collectors: dict[str, CEXCollector] = {}
    for cex_cfg in settings.cexs:
        if not cex_cfg.enabled:
            continue
        effective_proxy = cex_cfg.proxy if cex_cfg.proxy is not None else _site_proxy(cex_cfg.id)
        collectors[cex_cfg.id] = CEXCollector(
            cfg=cex_cfg.model_copy(update={"proxy": effective_proxy}),
            wallet_refresh_s=settings.scheduler.wallet_refresh_s,
            chain_registry=chain_registry,
        )
    return collectors


async def _async_run(args: argparse.Namespace) -> int:
    load_env_file()
    cfg_path = Path(args.config)
    settings = AppSettings.from_yaml(cfg_path)
    plan = await resolve_proxy_routes(settings)
    # resolve_proxy_routes returns a plan object; only its ``routes`` mapping is keyed by site.
    resolved_proxies: dict[str, str | None] = dict(plan.routes or {})

    def _provider_proxy(provider: str) -> str | None:
        key = provider.strip().lower()
        if key in resolved_proxies:
            return resolved_proxies[key]
        if key in settings.proxies.routes:
            return settings.proxies.resolve_static(key)
        if "dex_quote" in resolved_proxies:
            return resolved_proxies["dex_quote"]
        return settings.proxies.resolve_static(key)

    registry_path = Path(settings.scheduler.chain_registry_path)
    if not registry_path.is_absolute():
        repo_root = Path(__file__).resolve().parents[3]
        if (repo_root / registry_path).exists():
            registry_path = repo_root / registry_path
    chain_registry = ChainRegistry.from_yaml(registry_path)

    cex_collectors = _build_cex_collectors(
        settings,
        resolved_proxies=resolved_proxies,
        chain_registry=chain_registry,
    )

    provider_proxies = {
        provider: _provider_proxy(provider)
        for provider in ("jupiter", "kyberswap", "lifi", "trongrid", "zerox", "oneinch")
    }
    dex_quote = DexQuoteCollector(
        jupiter_base_url=settings.aggregators.jupiter_base_url,
        zerox_api_key=settings.aggregators.zerox_api_key,
        zerox_taker_address=settings.aggregators.zerox_taker_address,
        oneinch_api_key=settings.aggregators.oneinch_api_key,
        lifi_api_key=settings.aggregators.lifi_api_key,
        trongrid_api_key=settings.aggregators.trongrid_api_key,
        enable_kyberswap=settings.aggregators.enable_kyberswap,
        kyberswap_disabled_chains=settings.aggregators.kyberswap_disabled_chains,
        enable_zerox=settings.aggregators.enable_zerox,
        provider_rate_limits=settings.aggregators.provider_rate_limits,
        proxy=_provider_proxy("dex_quote")
        or provider_proxies.get("jupiter")
        or provider_proxies.get("lifi"),
        provider_proxies=provider_proxies,
    )

    data_dir = Path(args.data_dir) if args.data_dir else Path(settings.storage.data_dir)
    handoff_file = (
        Path(args.handoff_file)
        if args.handoff_file
        else (None if args.api_url else data_dir / "handoff" / "latest_candidates.json")
    )
    allowed_tiers = [t.strip() for t in str(args.tiers).split(",") if t.strip()]
    cap_mode: Literal["trial", "optimal"] = args.capital_mode

    sim = PaperDriftSimulator(
        settings=settings,
        chain_registry=chain_registry,
        cex_collectors=cex_collectors,
        dex_quote=dex_quote,
        sink=PaperTradeSink(data_dir),
        api_base_url=args.api_url,
        handoff_file=handoff_file,
        allowed_tiers=allowed_tiers,
        capital_mode=cap_mode,
        min_repeat_interval_s=args.min_repeat_interval_s,
        precheck_exit_before_entry=not bool(getattr(args, "no_precheck_exit", False)),
        max_per_canonical_per_cycle=getattr(args, "max_per_canonical", 1),
        require_ai_verdict_for_tier_b=not bool(getattr(args, "allow_unaudited_tier_b", False)),
        enable_optimal_downsizing=not bool(getattr(args, "no_optimal_downsize", False)),
        min_precheck_net_spread_pct=getattr(args, "min_precheck_spread_pct", None),
    )
    try:
        records = await sim.run_loop(
            poll_interval_s=args.poll_interval_s,
            max_trades=args.max_trades,
            max_duration_hours=args.max_duration_hours,
        )
        print(f"Paper simulation finished: trades={len(records)}")
    finally:
        await dex_quote.close()
        for cex_col in cex_collectors.values():
            await cex_col.close()
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "report":
        from datetime import datetime as _dt
        report_dir = Path(args.data_dir)
        trades_dir = report_dir / "timeseries" / "paper_trades"
        if not trades_dir.exists() and report_dir.exists():
            nested = sorted(
                child.name
                for child in report_dir.iterdir()
                if child.is_dir() and (child / "timeseries" / "paper_trades").exists()
            )
            if nested:
                print(
                    f"WARNING: No timeseries/paper_trades under {report_dir}; "
                    f"found nested paper data directories: {', '.join(nested)}. "
                    f"Re-run with --data-dir pointing to each subdirectory.",
                    file=sys.stderr,
                )
        since_dt = _dt.fromisoformat(args.since) if getattr(args, "since", None) else None
        report = generate_paper_drift_report(
            report_dir,
            hours=args.hours,
            min_trades=args.min_trades,
            since_ts=since_dt,
            anchor_mode=getattr(args, "anchor_mode", "now"),
        )
        md = render_paper_report_markdown(report)
        if args.output:
            out_path = Path(args.output)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(md, encoding="utf-8")
        if args.as_json:
            print(report.model_dump_json(indent=2))
        elif args.output:
            print(
                f"Paper drift report written to {args.output} "
                f"(trades={report.total_trades}, exit_gate_passed={report.exit_gate.passed})"
            )
        else:
            print(md)
        return 0

    if args.command == "run":
        configure_event_loop_policy()
        return asyncio.run(_async_run(args))

    return 2
