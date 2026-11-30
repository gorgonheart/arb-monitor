"""Local proxy discovery and concurrent per-site connectivity routing."""

from __future__ import annotations

import asyncio
import importlib.util
import math
import os
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx
import structlog
from pydantic import BaseModel, Field

from arb_monitor.config import AppSettings, ProxiesConfig

_ENV_PROXY_KEYS = (
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "ALL_PROXY",
    "all_proxy",
)
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "0.0.0.0"})
_NON_CEX_CORE_SITES = (
    "dexscreener",
    "jupiter",
    "kyberswap",
    "lifi",
    "goplus",
    "trongrid",
    "coingecko",
)


@dataclass(frozen=True)
class _SiteProbeSpec:
    site: str
    url: str
    accept_statuses: frozenset[int]
    method: str = "GET"
    json_body: dict[str, Any] | None = None


class ProbeResult(BaseModel):
    """Result of probing a single site over direct or a specific proxy egress."""

    site: str
    egress: str
    ok: bool
    status_code: int | None = None
    latency_ms: float | None = None
    error: str | None = None


class RouteDecision(BaseModel):
    """Final routing decision for one site."""

    site: str
    policy: str
    selected: str | None = None
    reason: str
    latency_ms: float | None = None


class ProxyRoutingPlan(BaseModel):
    """Complete proxy discovery and per-site routing output."""

    discovered_proxies: list[str] = Field(default_factory=list)
    routes: dict[str, str | None] = Field(default_factory=dict)
    decisions: dict[str, RouteDecision] = Field(default_factory=dict)
    matrix: list[ProbeResult] = Field(default_factory=list)


def redact_proxy_url(url: str | None) -> str:
    """Mask embedded credentials in proxy URLs while preserving scheme, host, and port."""
    if url is None:
        return "direct"
    raw = str(url).strip()
    if not raw or raw.lower() == "direct":
        return "direct"
    parsed = urlsplit(raw)
    if parsed.username is not None or parsed.password is not None:
        host = parsed.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port_part = f":{parsed.port}" if parsed.port is not None else ""
        netloc = f"***@{host}{port_part}"
        return urlunsplit((parsed.scheme, netloc, parsed.path, parsed.query, parsed.fragment))
    return raw


def _normalize_proxy_candidate(raw: str | None) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or text.lower() in {"direct", "auto", "none", "null"}:
        return None
    if "://" not in text:
        text = f"http://{text}"
    parsed = urlsplit(text)
    if not parsed.scheme or not parsed.hostname:
        return None
    path = "" if parsed.path == "/" else parsed.path
    return urlunsplit((parsed.scheme.lower(), parsed.netloc, path, parsed.query, parsed.fragment))


def _is_socks_proxy(url: str) -> bool:
    return urlsplit(url).scheme.lower().startswith("socks")


async def _default_tcp_probe(host: str, port: int, timeout_s: float = 0.4) -> bool:
    try:
        _, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=timeout_s)
    except Exception:
        return False
    try:
        writer.close()
        await writer.wait_closed()
    except Exception:
        pass
    return True


async def discover_local_proxies(
    config: ProxiesConfig,
    *,
    environ: Mapping[str, str] | None = None,
    tcp_probe_fn: Callable[[str, int], Awaitable[bool]] | None = None,
) -> list[str]:
    """Discover and deduplicate live local proxies from config candidates, env vars, and ports."""
    if not config.auto_discover:
        return []

    env = os.environ if environ is None else environ
    tcp_probe = tcp_probe_fn or _default_tcp_probe
    socksio_available = importlib.util.find_spec("socksio") is not None

    ordered_entries: list[tuple[str, bool]] = []
    seen: set[str] = set()

    def _add_candidate(raw_val: str | None, *, from_port_scan: bool) -> None:
        norm = _normalize_proxy_candidate(raw_val)
        if norm is None or norm in seen:
            return
        if _is_socks_proxy(norm) and not socksio_available:
            return
        seen.add(norm)
        ordered_entries.append((norm, from_port_scan))

    for cand in config.candidates:
        _add_candidate(cand, from_port_scan=False)
    for key in _ENV_PROXY_KEYS:
        _add_candidate(env.get(key), from_port_scan=False)
    for port in config.discover_ports:
        if isinstance(port, int) and 1 <= port <= 65535:
            _add_candidate(f"http://127.0.0.1:{port}", from_port_scan=True)

    async def _check_entry(url: str, from_port_scan: bool) -> str | None:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").lower()
        port = parsed.port
        should_probe = from_port_scan or (host in _LOOPBACK_HOSTS and port is not None)
        if should_probe:
            if port is None:
                return None
            ok = await tcp_probe(host, port)
            return url if ok else None
        return url

    checked = await asyncio.gather(
        *(_check_entry(url, from_scan) for url, from_scan in ordered_entries)
    )
    return [url for url in checked if url is not None]


def _build_site_probe_specs(settings: AppSettings) -> dict[str, _SiteProbeSpec]:
    jup_base = settings.aggregators.jupiter_base_url.rstrip("/")
    specs: dict[str, _SiteProbeSpec] = {
        "binance": _SiteProbeSpec(
            site="binance",
            url="https://api.binance.com/api/v3/ping",
            accept_statuses=frozenset({200}),
        ),
        "okx": _SiteProbeSpec(
            site="okx",
            url="https://www.okx.com/api/v5/public/time",
            accept_statuses=frozenset({200}),
        ),
        "gate": _SiteProbeSpec(
            site="gate",
            url="https://api.gateio.ws/api/v4/spot/time",
            accept_statuses=frozenset({200}),
        ),
        "mexc": _SiteProbeSpec(
            site="mexc",
            url="https://api.mexc.com/api/v3/ping",
            accept_statuses=frozenset({200}),
        ),
        "hyperliquid": _SiteProbeSpec(
            site="hyperliquid",
            url="https://api.hyperliquid.xyz/info",
            accept_statuses=frozenset({200}),
            method="POST",
            json_body={"type": "meta"},
        ),
        "aster": _SiteProbeSpec(
            site="aster",
            url="https://sapi.asterdex.com/api/v1/ping",
            accept_statuses=frozenset({200, 400, 404}),
        ),
        "backpack": _SiteProbeSpec(
            site="backpack",
            url="https://api.backpack.exchange/api/v1/time",
            accept_statuses=frozenset({200}),
        ),
        "dexscreener": _SiteProbeSpec(
            site="dexscreener",
            url="https://api.dexscreener.com/tokens/v1/solana/So11111111111111111111111111111111111111112",
            accept_statuses=frozenset({200}),
        ),
        "jupiter": _SiteProbeSpec(
            site="jupiter",
            url=(
                f"{jup_base}/quote"
                "?inputMint=So11111111111111111111111111111111111111112"
                "&outputMint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
                "&amount=1000000"
            ),
            accept_statuses=frozenset({200, 400}),
        ),
        "kyberswap": _SiteProbeSpec(
            site="kyberswap",
            url="https://aggregator-api.kyberswap.com/ethereum/api/v1/routes",
            accept_statuses=frozenset({200, 400}),
        ),
        "lifi": _SiteProbeSpec(
            site="lifi",
            url="https://li.quest/v1/quote",
            accept_statuses=frozenset({200, 400}),
        ),
        "goplus": _SiteProbeSpec(
            site="goplus",
            url="https://api.gopluslabs.io/api/v1/supported_chains",
            accept_statuses=frozenset({200}),
        ),
        "trongrid": _SiteProbeSpec(
            site="trongrid",
            url="https://api.trongrid.io/wallet/getnowblock",
            accept_statuses=frozenset({200}),
        ),
        "coingecko": _SiteProbeSpec(
            site="coingecko",
            url="https://api.coingecko.com/api/v3/ping",
            accept_statuses=frozenset({200}),
        ),
    }

    if settings.llm.enabled and settings.llm.api_key and settings.llm.api_key.strip():
        specs["llm"] = _SiteProbeSpec(
            site="llm",
            url=f"{settings.llm.base_url.rstrip('/')}/models",
            accept_statuses=frozenset({200, 401, 404, 405}),
        )

    if settings.webhook.telegram_bot_token and settings.webhook.telegram_bot_token.strip():
        specs["webhook"] = _SiteProbeSpec(
            site="webhook",
            url="https://api.telegram.org",
            accept_statuses=frozenset({200, 404}),
        )
    elif settings.webhook.feishu_webhook_url and settings.webhook.feishu_webhook_url.strip():
        specs["webhook"] = _SiteProbeSpec(
            site="webhook",
            url=settings.webhook.feishu_webhook_url.strip(),
            accept_statuses=frozenset({200, 400, 405}),
        )

    return specs


def _is_status_ok(site: str, status_code: int | None, specs: Mapping[str, _SiteProbeSpec]) -> bool:
    if status_code is None:
        return False
    spec = specs.get(site)
    accept = spec.accept_statuses if spec is not None else frozenset({200})
    return status_code in accept


async def _default_http_probe(
    spec: _SiteProbeSpec,
    proxy: str | None,
    timeout_s: float,
) -> tuple[int, float]:
    started = time.perf_counter()
    async with httpx.AsyncClient(
        proxy=proxy,
        timeout=timeout_s,
        trust_env=False,
    ) as client:
        if spec.method.upper() == "POST":
            resp = await client.post(spec.url, json=spec.json_body)
        else:
            resp = await client.get(spec.url)
    latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
    return resp.status_code, latency_ms


async def _run_single_probe(
    spec: _SiteProbeSpec,
    proxy: str | None,
    timeout_s: float,
    specs: Mapping[str, _SiteProbeSpec],
    http_probe_fn: Callable[[str, str, str | None], Awaitable[Any]] | None,
) -> tuple[str | None, ProbeResult]:
    egress_label = redact_proxy_url(proxy)
    try:
        if http_probe_fn is not None:
            raw_res = await http_probe_fn(spec.site, spec.url, proxy)
        else:
            raw_res = await _default_http_probe(spec, proxy, timeout_s)

        if isinstance(raw_res, ProbeResult):
            ok = raw_res.ok and (
                _is_status_ok(spec.site, raw_res.status_code, specs)
                if raw_res.status_code is not None
                else True
            )
            return proxy, raw_res.model_copy(
                update={
                    "site": spec.site,
                    "egress": egress_label,
                    "ok": ok,
                }
            )

        status_code, latency_ms = raw_res
        status_int = int(status_code) if status_code is not None else None
        lat_val = float(latency_ms) if latency_ms is not None else None
        ok = _is_status_ok(spec.site, status_int, specs)
        return proxy, ProbeResult(
            site=spec.site,
            egress=egress_label,
            ok=ok,
            status_code=status_int,
            latency_ms=lat_val,
            error=None if ok else f"HTTP {status_int}",
        )
    except Exception as exc:
        return proxy, ProbeResult(
            site=spec.site,
            egress=egress_label,
            ok=False,
            status_code=None,
            latency_ms=None,
            error=f"{type(exc).__name__}: {exc}",
        )


def _select_best_egress(
    *,
    site: str,
    policy: str,
    probe_pairs: list[tuple[str | None, ProbeResult]],
    prefer_direct_margin_ms: float,
) -> RouteDecision:
    direct_res: ProbeResult | None = None
    ok_proxies: list[tuple[str, ProbeResult]] = []
    for proxy_url, res in probe_pairs:
        if proxy_url is None:
            direct_res = res
        elif res.ok:
            ok_proxies.append((proxy_url, res))

    best_proxy_url: str | None = None
    best_proxy_res: ProbeResult | None = None
    if ok_proxies:
        best_proxy_url, best_proxy_res = min(
            ok_proxies,
            key=lambda item: (
                item[1].latency_ms if item[1].latency_ms is not None else math.inf
            ),
        )

    direct_ok = direct_res is not None and direct_res.ok
    if direct_ok and best_proxy_res is None:
        return RouteDecision(
            site=site,
            policy=policy,
            selected=None,
            reason="auto_direct_only",
            latency_ms=direct_res.latency_ms if direct_res else None,
        )

    if not direct_ok and best_proxy_res is not None and best_proxy_url is not None:
        return RouteDecision(
            site=site,
            policy=policy,
            selected=best_proxy_url,
            reason="auto_proxy_only",
            latency_ms=best_proxy_res.latency_ms,
        )

    if direct_ok and best_proxy_res is not None and best_proxy_url is not None:
        direct_lat = direct_res.latency_ms if direct_res else None
        proxy_lat = best_proxy_res.latency_ms
        if direct_lat is None or proxy_lat is None or direct_lat <= proxy_lat + prefer_direct_margin_ms:
            return RouteDecision(
                site=site,
                policy=policy,
                selected=None,
                reason="auto_prefer_direct",
                latency_ms=direct_lat,
            )
        return RouteDecision(
            site=site,
            policy=policy,
            selected=best_proxy_url,
            reason="auto_fastest_proxy",
            latency_ms=proxy_lat,
        )

    return RouteDecision(
        site=site,
        policy=policy,
        selected=None,
        reason="auto_all_failed",
        latency_ms=None,
    )


async def resolve_proxy_routes(
    settings: AppSettings,
    *,
    include_all_sites: bool = False,
    environ: Mapping[str, str] | None = None,
    tcp_probe_fn: Callable[[str, int], Awaitable[bool]] | None = None,
    http_probe_fn: Callable[[str, str, str | None], Awaitable[Any]] | None = None,
) -> ProxyRoutingPlan:
    """Resolve effective per-site egress routes using static rules and concurrent auto probing."""
    logger = structlog.get_logger().bind(component="proxy_router")
    specs = _build_site_probe_specs(settings)
    proxies_cfg = settings.proxies

    site_policies: dict[str, str] = {}
    for cex in settings.cexs:
        if not cex.enabled and not include_all_sites:
            continue
        site_id = cex.id.strip().lower()
        if cex.proxy is not None:
            site_policies[site_id] = cex.proxy.strip() or "direct"
        else:
            site_policies[site_id] = proxies_cfg.policy_for(site_id)

    for site_id in _NON_CEX_CORE_SITES:
        site_policies.setdefault(site_id, proxies_cfg.policy_for(site_id))

    for optional_site in ("llm", "webhook"):
        if optional_site in specs or include_all_sites:
            site_policies.setdefault(optional_site, proxies_cfg.policy_for(optional_site))

    auto_sites = [
        site_id
        for site_id, policy in site_policies.items()
        if policy == "auto" and site_id in specs
    ]

    discovered_proxies: list[str] = []
    if auto_sites and proxies_cfg.auto_discover:
        discovered_proxies = await discover_local_proxies(
            proxies_cfg,
            environ=environ,
            tcp_probe_fn=tcp_probe_fn,
        )

    routes: dict[str, str | None] = {}
    decisions: dict[str, RouteDecision] = {}
    matrix: list[ProbeResult] = []

    for site_id, policy in site_policies.items():
        if policy == "direct":
            routes[site_id] = None
            decisions[site_id] = RouteDecision(
                site=site_id,
                policy=policy,
                selected=None,
                reason="static_direct",
            )
        elif policy != "auto":
            routes[site_id] = policy
            decisions[site_id] = RouteDecision(
                site=site_id,
                policy=policy,
                selected=policy,
                reason="static_proxy",
            )
        elif site_id not in specs:
            routes[site_id] = None
            decisions[site_id] = RouteDecision(
                site=site_id,
                policy=policy,
                selected=None,
                reason="unconfigured",
            )

    if auto_sites:
        egresses: list[str | None] = [None, *discovered_proxies]
        probe_tasks = [
            _run_single_probe(
                specs[site_id],
                egress,
                proxies_cfg.probe_timeout_s,
                specs,
                http_probe_fn,
            )
            for site_id in auto_sites
            for egress in egresses
        ]
        probe_outputs = await asyncio.gather(*probe_tasks)
        grouped: dict[str, list[tuple[str | None, ProbeResult]]] = {s: [] for s in auto_sites}
        for (site_id, _), output in zip(
            [(s, e) for s in auto_sites for e in egresses],
            probe_outputs,
        ):
            _, result = output
            matrix.append(result)
            grouped[site_id].append(output)

        for site_id in auto_sites:
            decision = _select_best_egress(
                site=site_id,
                policy="auto",
                probe_pairs=grouped[site_id],
                prefer_direct_margin_ms=proxies_cfg.prefer_direct_margin_ms,
            )
            routes[site_id] = decision.selected
            decisions[site_id] = decision

    logger.info(
        "proxy_routes_resolved",
        discovered_proxies=[redact_proxy_url(p) for p in discovered_proxies],
        routes={k: redact_proxy_url(v) for k, v in routes.items()},
    )
    return ProxyRoutingPlan(
        discovered_proxies=discovered_proxies,
        routes=routes,
        decisions=decisions,
        matrix=matrix,
    )
