"""Read-only preflight validator for CEX credentials, proxies, LLM, and webhooks."""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence
from pathlib import Path

from pydantic import BaseModel, Field
from rich.console import Console
from rich.table import Table

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.sources import parse_ccxt_currencies


class VenuePreflightStatus(BaseModel):
    """Sanitized per-CEX preflight readiness and optional live currency check."""

    venue_id: str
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
    default_proxy = settings.proxies.get("default")
    chain_registry = None if offline else _resolve_chain_registry(settings, config_path)
    warnings: list[str] = []
    venues: list[VenuePreflightStatus] = []

    for cex in settings.cexs:
        has_key = bool(cex.api_key and cex.api_key.strip())
        has_secret = bool(cex.api_secret and cex.api_secret.strip())
        has_password = bool(cex.password and cex.password.strip())
        eff_proxy = cex.proxy if cex.proxy is not None else (settings.proxies.get(cex.id) or default_proxy)
        proxy_configured = bool(eff_proxy and eff_proxy.strip())

        if cex.enabled and (not has_key or not has_secret):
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
                if cur_res is None:
                    live_verified = 0
                    warnings.append(
                        f"CEX '{cex.id}' fetch_currencies returned empty/unsupported response."
                    )
                elif chain_registry is not None:
                    parsed = parse_ccxt_currencies(cex.id, cur_res, chain_registry)
                    live_verified = len(parsed) if parsed else len(cur_res)
                else:
                    live_verified = len(cur_res)
            except Exception as exc:
                err_msg = type(exc).__name__
                warnings.append(f"CEX '{cex.id}' live preflight failed ({err_msg}).")
            finally:
                await collector.close()

        venues.append(
            VenuePreflightStatus(
                venue_id=cex.id,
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
    search_ready = bool(settings.llm.search_api_key and settings.llm.search_api_key.strip())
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
    )

    if settings.llm.enabled and not llm_ready:
        warnings.append("LLM is enabled in config but ARB_MONITOR__LLM__API_KEY is not set.")
    if not webhook_ready:
        warnings.append("No Telegram or Feishu webhook credentials configured.")

    return PreflightReport(
        config_path=str(config_path),
        observation_only=True,
        venues=venues,
        llm_ready=llm_ready,
        search_ready=search_ready,
        webhook_ready=webhook_ready,
        warnings=warnings,
    )


def _strict_passed(report: PreflightReport, *, offline: bool) -> bool:
    for v in report.venues:
        if not v.enabled:
            continue
        if v.error is not None:
            return False
        if not v.has_api_key or not v.has_api_secret:
            return False
        if not offline and (v.live_currencies_verified or 0) <= 0:
            return False
    return True


def _render_rich(report: PreflightReport) -> None:
    console = Console()
    table = Table(title=f"arb-monitor Read-Only Preflight ({report.config_path})")
    table.add_column("Venue")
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
            "yes" if v.enabled else "no",
            "set" if v.has_api_key else "-",
            "set" if v.has_api_secret else "-",
            "set" if v.has_password else "-",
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
    return parser


async def async_main(argv: Sequence[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    config_path = Path(args.config)
    settings = AppSettings.from_yaml(config_path)
    report = await run_preflight(settings, config_path=config_path, offline=args.offline)

    if args.as_json:
        print(report.model_dump_json(indent=2))
    else:
        _render_rich(report)

    if args.strict and not _strict_passed(report, offline=args.offline):
        return 2
    return 0


def main() -> None:
    raise SystemExit(asyncio.run(async_main(sys.argv[1:])))


if __name__ == "__main__":
    main()
