"""Standalone diagnostic CLI for local proxy discovery and per-site reachability."""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from pathlib import Path

import yaml
from rich.console import Console
from rich.table import Table

from arb_monitor.config import AppSettings
from arb_monitor.ops.proxy_router import (
    ProxyRoutingPlan,
    redact_proxy_url,
    resolve_proxy_routes,
)
from arb_monitor.runtime import configure_event_loop_policy, load_env_file, route_structlog_to_stderr


def build_arg_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser for proxy_probe."""
    parser = argparse.ArgumentParser(
        prog="arb-monitor-proxy-probe",
        description="Discover local proxies and probe per-site direct vs proxy connectivity.",
    )
    parser.add_argument(
        "--config",
        default="config/settings.example.yaml",
        help="Path to YAML settings file.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emit sanitized ProxyRoutingPlan JSON to stdout.",
    )
    parser.add_argument(
        "--export-yaml",
        action="store_true",
        help="Emit a sanitized proxies: YAML block to stdout.",
    )
    parser.add_argument(
        "--all-sites",
        action="store_true",
        help="Probe disabled CEX venues and optional sites as well.",
    )
    return parser


def _redact_plan(plan: ProxyRoutingPlan) -> ProxyRoutingPlan:
    """Return a copy of plan with every proxy URL credential-redacted."""
    return ProxyRoutingPlan(
        discovered_proxies=[redact_proxy_url(p) for p in plan.discovered_proxies],
        routes={
            site: (None if val is None else redact_proxy_url(val))
            for site, val in plan.routes.items()
        },
        decisions={
            site: dec.model_copy(
                update={
                    "policy": (
                        dec.policy
                        if dec.policy in {"direct", "auto"}
                        else redact_proxy_url(dec.policy)
                    ),
                    "selected": (
                        None if dec.selected is None else redact_proxy_url(dec.selected)
                    ),
                }
            )
            for site, dec in plan.decisions.items()
        },
        matrix=[
            item.model_copy(update={"egress": redact_proxy_url(item.egress)})
            for item in plan.matrix
        ],
    )


def _render_yaml(plan: ProxyRoutingPlan, settings: AppSettings) -> str:
    redacted = _redact_plan(plan)
    payload = {
        "proxies": {
            "auto_discover": settings.proxies.auto_discover,
            "default": (
                settings.proxies.default
                if settings.proxies.default in {"direct", "auto"}
                else redact_proxy_url(settings.proxies.default)
            ),
            "routes": {
                site: ("direct" if val is None else val)
                for site, val in sorted(redacted.routes.items())
            },
        }
    }
    return yaml.safe_dump(payload, sort_keys=False)


def _render_rich(plan: ProxyRoutingPlan) -> None:
    redacted = _redact_plan(plan)
    console = Console()
    console.print(
        f"Discovered local proxies: {', '.join(redacted.discovered_proxies) or 'none'}"
    )
    table = Table(title="Per-Site Proxy Routing Decisions")
    table.add_column("Site")
    table.add_column("Policy")
    table.add_column("Selected Egress")
    table.add_column("Reason")
    table.add_column("Latency (ms)", justify="right")

    for site in sorted(redacted.decisions):
        dec = redacted.decisions[site]
        table.add_row(
            site,
            dec.policy,
            dec.selected or "direct",
            dec.reason,
            f"{dec.latency_ms:.1f}" if dec.latency_ms is not None else "-",
        )
    console.print(table)


async def async_main(argv: Sequence[str] | None = None) -> int:
    """Run local proxy discovery and per-site HTTP reachability probes."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    args = build_arg_parser().parse_args(argv)
    config_path = Path(args.config)
    if not config_path.is_absolute() and not config_path.exists():
        candidate = Path(__file__).resolve().parents[3] / config_path
        if candidate.exists():
            config_path = candidate

    settings = AppSettings.from_yaml(config_path)
    plan = await resolve_proxy_routes(
        settings,
        include_all_sites=bool(args.all_sites),
    )

    if args.json:
        print(_redact_plan(plan).model_dump_json(indent=2))
    elif args.export_yaml:
        print(_render_yaml(plan, settings), end="")
    else:
        _render_rich(plan)
    return 0


if __name__ == "__main__":
    load_env_file()
    configure_event_loop_policy()
    route_structlog_to_stderr()
    raise SystemExit(asyncio.run(async_main()))
