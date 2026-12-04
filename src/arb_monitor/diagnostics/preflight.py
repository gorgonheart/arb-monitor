"""Read-only preflight validator for CEX credentials, proxies, LLM, and webhooks."""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field
from rich.console import Console
from rich.table import Table

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.hybrid_dex_networks import enrich_hybrid_dex_networks
from arb_monitor.mapping.sources import parse_ccxt_currencies
from arb_monitor.ops import redact_proxy_url, resolve_proxy_routes
from arb_monitor.runtime import configure_event_loop_policy, load_env_file, route_structlog_to_stderr


class VenuePreflightStatus(BaseModel):
    """Sanitized per-CEX or Hybrid DEX preflight readiness and optional live currency check."""

    venue_id: str
    venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"
    requires_auth: bool = True
    enabled: bool
    has_api_key: bool
    has_api_secret: bool
    has_password: bool
    proxy_configured: bool
    live_currencies_verified: int | None = None
    error: str | None = None


class PreflightReport(BaseModel):
    """Sanitized read-only preflight report (never contains secret strings)."""

    config_path: str
    observation_only: bool = True
    venues: list[VenuePreflightStatus] = Field(default_factory=list)
    llm_ready: bool = False
    search_ready: bool = False
    webhook_ready: bool = False
    proxy_routes: dict[str, str] = Field(default_factory=dict)
    warnings: list[str] = Field(default_factory=list)


def _resolve_chain_registry(settings: AppSettings, config_path: Path) -> ChainRegistry | None:
    reg_path = Path(settings.scheduler.chain_registry_path)
    candidates = [reg_path]
    if not reg_path.is_absolute():
        candidates.extend(
            [
                Path.cwd() / reg_path,
                config_path.resolve().parent.parent / reg_path,
                Path(__file__).resolve().parents[3] / reg_path,
            ]
        )
    for cand in candidates:
        if cand.exists():
            return ChainRegistry.from_yaml(cand)
    return None


async def run_preflight(
    settings: AppSettings,
    *,
    config_path: Path,
    offline: bool = False,
) -> PreflightReport:
    """Validate read-only credentials, proxies, and downstream config without exposing secrets."""
    resolved_routes: dict[str, str | None] = {}
    if (
        not offline
        and settings.proxies.auto_discover
        and (
            settings.proxies.default == "auto"
            or any(v == "auto" for v in settings.proxies.routes.values())
        )
    ):
        plan = await resolve_proxy_routes(settings)
        resolved_routes = plan.routes

    chain_registry = None if offline else _resolve_chain_registry(settings, config_path)
    warnings: list[str] = []
    venues: list[VenuePreflightStatus] = []

    for cex in settings.cexs:
        has_key = bool(cex.api_key and cex.api_key.strip())
        has_secret = bool(cex.api_secret and cex.api_secret.strip())
        has_password = bool(cex.password and cex.password.strip())
        cex_key = cex.id.strip().lower()
        eff_proxy = (
            cex.proxy
            if cex.proxy is not None
            else (
                resolved_routes[cex_key]
                if cex_key in resolved_routes
                else settings.proxies.resolve_static(cex_key)
            )
        )
        proxy_configured = bool(eff_proxy and eff_proxy.strip())

        if cex.enabled and cex.requires_auth and (not has_key or not has_secret):
            warnings.append(
                f"CEX '{cex.id}' is enabled without read-only API key/secret; "
                "wallet verification coverage may rely on public fallbacks."
            )

        live_verified: int | None = None
        err_msg: str | None = None
        if not offline and cex.enabled:
            collector = CEXCollector(
                cfg=cex.model_copy(update={"proxy": eff_proxy}),
                wallet_refresh_s=settings.scheduler.wallet_refresh_s,
                chain_registry=chain_registry,
            )
            try:
                cur_res = await collector.fetch_currencies_guarded()
                mkts_res = await collector.load_markets_guarded()
                parsed_count = 0
                if isinstance(cur_res, dict) and chain_registry is not None:
                    parsed_count += len(parse_ccxt_currencies(cex.id, cur_res, chain_registry))
                elif isinstance(cur_res, dict):
                    parsed_count += len(cur_res)

                if cex.venue_class == "HYBRID_DEX" and chain_registry is not None:
                    enriched = enrich_hybrid_dex_networks(
                        cex.id,
                        cex.ccxt_id,
                        cur_res if isinstance(cur_res, dict) else None,
                        mkts_res if isinstance(mkts_res, dict) else None,
                        chain_registry,
                    )
                    parsed_count += len(enriched)

                if parsed_count == 0 and isinstance(cur_res, dict):
                    parsed_count = len(cur_res)

                if parsed_count == 0 and not cex.requires_auth and isinstance(mkts_res, dict):
                    parsed_count = sum(
                        1
                        for sym, market in mkts_res.items()
                        if isinstance(market, dict)
                        and market.get("spot") is not False
                        and ":" not in str(sym)
                        and market.get("active") is not False
                    )

                live_verified = parsed_count
                if live_verified == 0:
                    warnings.append(
                        f"CEX '{cex.id}' fetch_currencies returned empty/unsupported response."
                    )
            except Exception as exc:
                err_msg = type(exc).__name__
                warnings.append(f"CEX '{cex.id}' live preflight failed ({err_msg}).")
            finally:
                await collector.close()

        venues.append(
            VenuePreflightStatus(
                venue_id=cex.id,
                venue_class=cex.venue_class,
                requires_auth=cex.requires_auth,
                enabled=cex.enabled,
                has_api_key=has_key,
                has_api_secret=has_secret,
                has_password=has_password,
                proxy_configured=proxy_configured,
                live_currencies_verified=live_verified,
                error=err_msg,
            )
        )

    llm_ready = bool(settings.llm.enabled and settings.llm.api_key and settings.llm.api_key.strip())
    search_ready = bool(
        (settings.llm.search_api_key and settings.llm.search_api_key.strip())
        or settings.llm.native_search_enabled
    )
    webhook_ready = bool(
        (
            settings.webhook.telegram_bot_token
            and settings.webhook.telegram_bot_token.strip()
            and settings.webhook.telegram_chat_id
            and settings.webhook.telegram_chat_id.strip()
        )
        or (
            settings.webhook.feishu_webhook_url
            and settings.webhook.feishu_webhook_url.strip()
        )
        or (
            settings.webhook.wecom_webhook_url
            and settings.webhook.wecom_webhook_url.strip()
        )
    )

    if settings.llm.enabled and not llm_ready:
        warnings.append("LLM is enabled in config but ARB_MONITOR__LLM__API_KEY is not set.")
    if not webhook_ready:
        warnings.append("No Telegram, Feishu, or WeCom webhook credentials configured.")

    if resolved_routes:
        redacted_routes = {
            site: redact_proxy_url(url) for site, url in sorted(resolved_routes.items())
        }
    else:
        redacted_routes = {
            cex.id: redact_proxy_url(
                cex.proxy
                if cex.proxy is not None
                else settings.proxies.resolve_static(cex.id)
            )
            for cex in settings.cexs
            if cex.enabled
        }

    return PreflightReport(
        config_path=str(config_path),
        observation_only=True,
        venues=venues,
        llm_ready=llm_ready,
        search_ready=search_ready,
        webhook_ready=webhook_ready,
        proxy_routes=redacted_routes,
        warnings=warnings,
    )


def _venue_strict_ok(v: VenuePreflightStatus, *, offline: bool) -> bool:
    if not v.enabled or v.error is not None:
        return False
    if v.requires_auth and (not v.has_api_key or not v.has_api_secret):
        return False
    if not offline and (v.live_currencies_verified or 0) <= 0:
        return False
    return True


def _strict_passed(
    report: PreflightReport,
    *,
    offline: bool,
    required_venues: Sequence[str] | None = None,
) -> bool:
    if required_venues:
        req_list = [v.strip().lower() for v in required_venues if v and v.strip()]
        if req_list:
            by_id = {v.venue_id.lower(): v for v in report.venues}
            return all(
                (v := by_id.get(req_id)) is not None and _venue_strict_ok(v, offline=offline)
                for req_id in req_list
            )

    return all(
        _venue_strict_ok(v, offline=offline) for v in report.venues if v.enabled
    )


def _render_rich(report: PreflightReport) -> None:
    console = Console()
    table = Table(title=f"arb-monitor Read-Only Preflight ({report.config_path})")
    table.add_column("Venue")
    table.add_column("Class", justify="center")
    table.add_column("Enabled", justify="center")
    table.add_column("API Key", justify="center")
    table.add_column("Secret", justify="center")
    table.add_column("Passphrase", justify="center")
    table.add_column("Proxy", justify="center")
    table.add_column("Live Verified", justify="right")
    table.add_column("Status")

    for v in report.venues:
        table.add_row(
            v.venue_id,
            v.venue_class,
            "yes" if v.enabled else "no",
            "set" if v.has_api_key else ("n/a" if not v.requires_auth else "-"),
            "set" if v.has_api_secret else ("n/a" if not v.requires_auth else "-"),
            "set" if v.has_password else ("n/a" if not v.requires_auth else "-"),
            "yes" if v.proxy_configured else "no",
            str(v.live_currencies_verified) if v.live_currencies_verified is not None else "-",
            v.error or "ok",
        )
    console.print(table)
    console.print(
        f"observation_only={report.observation_only} | "
        f"llm_ready={report.llm_ready} | search_ready={report.search_ready} | "
        f"webhook_ready={report.webhook_ready}"
    )
    for w in report.warnings:
        console.print(f"[yellow]WARN:[/yellow] {w}")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-monitor-preflight",
        description="Read-only preflight validator for arb-monitor shadow runs.",
    )
    parser.add_argument("--config", default="config/settings.example.yaml", help="YAML config path.")
    parser.add_argument("--offline", action="store_true", help="Skip live network checks.")
    parser.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON output.")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit with code 2 if any enabled CEX fails readiness checks.",
    )
    parser.add_argument(
        "--required-venues",
        default=None,
        help="Optional comma-separated venue IDs checked by --strict (defaults to all enabled venues).",
    )
    return parser


async def async_main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    if args.as_json:
        route_structlog_to_stderr()
    config_path = Path(args.config)
    settings = AppSettings.from_yaml(config_path)
    report = await run_preflight(settings, config_path=config_path, offline=args.offline)

    if args.as_json:
        print(report.model_dump_json(indent=2))
    else:
        _render_rich(report)

    req_venues = (
        [v.strip() for v in args.required_venues.split(",") if v.strip()]
        if args.required_venues is not None
        else None
    )
    if args.strict and not _strict_passed(report, offline=args.offline, required_venues=req_venues):
        return 2
    return 0


def main() -> None:
    load_env_file()
    configure_event_loop_policy()
    raise SystemExit(asyncio.run(async_main(sys.argv[1:])))


if __name__ == "__main__":
    main()
