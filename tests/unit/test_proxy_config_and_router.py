"""Unit tests for three-state ProxiesConfig, local proxy discovery, router, and CLI."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import httpx
import pytest
import yaml

from arb_monitor.config import AppSettings, CEXVenueConfig, ProxiesConfig
from arb_monitor.diagnostics.proxy_probe import async_main as proxy_probe_main
from arb_monitor.ops import (
    discover_local_proxies,
    redact_proxy_url,
    resolve_proxy_routes,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_legacy_flat_proxies_dict_deserializes_with_auto_discover_disabled() -> None:
    settings = AppSettings(
        proxies={"default": None, "binance": "http://127.0.0.1:7890"},
    )
    assert settings.proxies.auto_discover is False
    assert settings.proxies.default == "direct"
    assert settings.proxies.policy_for("binance") == "http://127.0.0.1:7890"
    assert settings.proxies.policy_for("kyberswap") == "direct"
    assert settings.proxies.resolve_static("binance") == "http://127.0.0.1:7890"
    assert settings.proxies.resolve_static("kyberswap") is None
    assert settings.proxies.get("default") is None
    assert settings.proxies.get("binance") == "http://127.0.0.1:7890"


def test_structured_yaml_proxies_config_from_settings_example() -> None:
    settings = AppSettings.from_yaml(REPO_ROOT / "config" / "settings.example.yaml")
    assert settings.proxies.auto_discover is True
    assert settings.proxies.default == "auto"
    assert settings.proxies.policy_for("kyberswap") == "auto"
    assert settings.proxies.resolve_static("kyberswap") is None
    assert settings.proxies.prefer_direct_margin_ms == 300.0


@pytest.mark.asyncio
async def test_discover_local_proxies_dedups_candidates_env_and_live_tcp_ports(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = ProxiesConfig(
        auto_discover=True,
        candidates=[
            "http://127.0.0.1:7897",
            "http://127.0.0.1:9999",  # dead loopback -> dropped
            "socks5://127.0.0.1:1080",  # skipped when socksio unavailable
        ],
        discover_ports=[7897, 7890, 7891, 10808],
    )
    environ = {
        "HTTPS_PROXY": "http://127.0.0.1:7890",
        "HTTP_PROXY": "http://127.0.0.1:7897/",  # duplicate of candidate
        "ALL_PROXY": "socks5h://127.0.0.1:1080",  # skipped when socksio unavailable
    }

    async def fake_tcp_probe(host: str, port: int) -> bool:
        return (host, port) in {
            ("127.0.0.1", 7897),
            ("127.0.0.1", 7890),
            ("127.0.0.1", 1080),
            ("127.0.0.1", 10808),
        }

    orig_find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *args, **kwargs: None if name == "socksio" else orig_find_spec(name, *args, **kwargs),
    )

    discovered = await discover_local_proxies(
        cfg,
        environ=environ,
        tcp_probe_fn=fake_tcp_probe,
    )
    assert discovered == [
        "http://127.0.0.1:7897",
        "http://127.0.0.1:7890",
        "http://127.0.0.1:10808",
    ]


@pytest.mark.asyncio
async def test_resolve_proxy_routes_rejects_451_accepts_400_and_prefers_direct_within_margin() -> None:
    settings = AppSettings(
        cexs=[
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True),
            CEXVenueConfig(id="okx", ccxt_id="okx", enabled=False),
        ],
        proxies=ProxiesConfig(
            auto_discover=True,
            candidates=["http://127.0.0.1:7897"],
            discover_ports=[],
            default="auto",
            prefer_direct_margin_ms=300.0,
        ),
    )

    async def fake_tcp_probe(host: str, port: int) -> bool:
        return (host, port) == ("127.0.0.1", 7897)

    probed_sites: list[tuple[str, str | None]] = []

    async def fake_http_probe(site: str, url: str, proxy: str | None) -> tuple[int, float]:
        probed_sites.append((site, proxy))
        if site == "binance":
            if proxy is None:
                return 451, 50.0
            return 200, 180.0
        if site == "kyberswap":
            if proxy is None:
                return 400, 320.0
            raise httpx.ConnectError("proxy connection refused")
        if site == "lifi":
            if proxy is None:
                return 400, 420.0
            return 400, 250.0
        if site == "dexscreener":
            if proxy is None:
                return 200, 1500.0
            return 200, 200.0
        return 200, 100.0

    plan = await resolve_proxy_routes(
        settings,
        include_all_sites=False,
        environ={},
        tcp_probe_fn=fake_tcp_probe,
        http_probe_fn=fake_http_probe,
    )

    assert plan.routes["binance"] == "http://127.0.0.1:7897"
    assert plan.routes["kyberswap"] is None
    assert plan.routes["lifi"] is None
    assert plan.decisions["lifi"].reason == "auto_prefer_direct"
    assert plan.routes["dexscreener"] == "http://127.0.0.1:7897"
    assert plan.decisions["dexscreener"].reason == "auto_fastest_proxy"
    assert "okx" not in plan.routes
    assert all(site != "okx" for site, _ in probed_sites)

    plan_all = await resolve_proxy_routes(
        settings,
        include_all_sites=True,
        environ={},
        tcp_probe_fn=fake_tcp_probe,
        http_probe_fn=fake_http_probe,
    )
    assert "okx" in plan_all.routes
    assert any(site == "okx" for site, _ in probed_sites)


@pytest.mark.asyncio
async def test_redact_proxy_url_masks_credentials_and_proxy_probe_cli_exports_yaml_and_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert redact_proxy_url("http://alice:supersecret@127.0.0.1:7890") == "http://***@127.0.0.1:7890"
    assert redact_proxy_url("http://127.0.0.1:7890") == "http://127.0.0.1:7890"
    assert redact_proxy_url(None) == "direct"

    cfg_path = tmp_path / "settings.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "cexs": [{"id": "binance", "ccxt_id": "binance", "enabled": True}],
                "proxies": {
                    "auto_discover": True,
                    "candidates": ["http://alice:supersecret@127.0.0.1:7890"],
                    "discover_ports": [],
                    "default": "auto",
                },
            }
        ),
        encoding="utf-8",
    )

    from arb_monitor.ops.proxy_router import ProxyRoutingPlan, RouteDecision, ProbeResult

    fake_plan = ProxyRoutingPlan(
        discovered_proxies=["http://alice:supersecret@127.0.0.1:7890"],
        routes={"binance": "http://alice:supersecret@127.0.0.1:7890", "kyberswap": None},
        decisions={
            "binance": RouteDecision(
                site="binance",
                policy="auto",
                selected="http://alice:supersecret@127.0.0.1:7890",
                reason="auto_proxy_only",
                latency_ms=120.0,
            ),
            "kyberswap": RouteDecision(
                site="kyberswap",
                policy="auto",
                selected=None,
                reason="auto_prefer_direct",
                latency_ms=150.0,
            ),
        },
        matrix=[
            ProbeResult(
                site="binance",
                egress="http://alice:supersecret@127.0.0.1:7890",
                ok=True,
                status_code=200,
                latency_ms=120.0,
            )
        ],
    )

    async def fake_resolve(*args, **kwargs):
        return fake_plan

    monkeypatch.setattr("arb_monitor.diagnostics.proxy_probe.resolve_proxy_routes", fake_resolve)

    rc_json = await proxy_probe_main(["--config", str(cfg_path), "--json"])
    assert rc_json == 0
    out_json = capsys.readouterr().out
    assert "supersecret" not in out_json
    assert "alice" not in out_json
    parsed_json = json.loads(out_json)
    assert parsed_json["routes"]["binance"] == "http://***@127.0.0.1:7890"
    assert parsed_json["discovered_proxies"] == ["http://***@127.0.0.1:7890"]

    rc_yaml = await proxy_probe_main(["--config", str(cfg_path), "--export-yaml"])
    assert rc_yaml == 0
    out_yaml = capsys.readouterr().out
    assert "supersecret" not in out_yaml
    assert "alice" not in out_yaml
    parsed_yaml = yaml.safe_load(out_yaml)
    assert parsed_yaml["proxies"]["routes"]["binance"] == "http://***@127.0.0.1:7890"
    assert parsed_yaml["proxies"]["routes"]["kyberswap"] == "direct"
