"""Unit tests for trust_env=False isolation and multi-egress pooling in collectors."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings, CEXVenueConfig, ProxiesConfig
from arb_monitor.diagnostics import preflight as preflight_mod
from arb_monitor import main as main_mod
from arb_monitor.pipeline import MonitorPipeline

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.asyncio
async def test_collectors_enforce_trust_env_false_against_shell_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9999")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9999")

    base_collector = AbstractBaseCollector(name="direct_test", proxy=None)
    client = base_collector.create_httpx_client()
    try:
        assert client._trust_env is False
    finally:
        await client.aclose()

    ccxt_client = CEXCollector._build_ccxt_client(
        CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, proxy=None)
    )
    try:
        assert ccxt_client.aiohttp_trust_env is False
    finally:
        await ccxt_client.close()


@pytest.mark.asyncio
async def test_dex_quote_collector_multiplexes_clients_by_egress_and_closes_all() -> None:
    collector = DexQuoteCollector(
        provider_proxies={
            "jupiter": "http://127.0.0.1:7897",
            "kyberswap": None,
            "lifi": None,
        },
        enable_kyberswap=True,
    )
    jup_client = await collector._ensure_client_for_provider("jupiter")
    kyber_client = await collector._ensure_client_for_provider("kyberswap")
    lifi_client = await collector._ensure_client_for_provider("lifi")

    assert jup_client is not kyber_client
    assert kyber_client is lifi_client
    assert len(collector._clients_by_proxy) == 2
    assert jup_client._trust_env is False
    assert kyber_client._trust_env is False
    assert collector.proxy_for_provider("jupiter") == "http://127.0.0.1:7897"
    assert collector.proxy_for_provider("kyberswap") is None
    assert len(jup_client._mounts) > 0
    assert len(kyber_client._mounts) == 0

    await collector.close()
    assert jup_client.is_closed is True
    assert kyber_client.is_closed is True
    assert len(collector._clients_by_proxy) == 0


@pytest.mark.asyncio
async def test_monitor_pipeline_from_settings_wires_resolved_proxies_and_stage0_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = AppSettings(
        cexs=[
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True),
            CEXVenueConfig(
                id="okx",
                ccxt_id="okx",
                enabled=True,
                proxy="http://127.0.0.1:9999",
            ),
        ],
        enabled_chains=["eip155:1", "solana:mainnet"],
        proxies=ProxiesConfig(auto_discover=True, default="auto"),
    )
    settings.scheduler.chain_registry_path = str(REPO_ROOT / "config" / "chain_registry.yaml")
    settings.storage.data_dir = str(tmp_path)

    resolved = {
        "binance": "http://127.0.0.1:7897",
        "okx": "http://127.0.0.1:7897",  # explicit CEXVenueConfig.proxy must win
        "dexscreener": None,
        "jupiter": "http://127.0.0.1:7897",
        "kyberswap": None,
        "lifi": None,
        "coingecko": "http://127.0.0.1:7897",
        "goplus": None,
        "llm": "http://127.0.0.1:7897",
        "webhook": None,
    }

    pipeline = MonitorPipeline.from_settings(
        settings,
        repo_root=REPO_ROOT,
        resolved_proxies=resolved,
    )
    try:
        cex_proxies = {c.cfg.id: c.cfg.proxy for c in pipeline.cex_collectors}
        assert cex_proxies == {
            "binance": "http://127.0.0.1:7897",
            "okx": "http://127.0.0.1:9999",
        }
        assert pipeline.dex_screener.proxy is None
        assert pipeline.dex_quote.proxy_for_provider("jupiter") == "http://127.0.0.1:7897"
        assert pipeline.dex_quote.proxy_for_provider("kyberswap") is None
        assert pipeline.dex_quote.proxy_for_provider("lifi") is None
        assert pipeline.bridge_collector.proxy is None
        assert pipeline.goplus_collector.proxy is None
        assert pipeline.ai_analyst.proxy == "http://127.0.0.1:7897"
        assert pipeline.webhook_notifier.proxy is None

        created_clients: list[dict[str, Any]] = []
        orig_async_client = httpx.AsyncClient

        class _RecordingAsyncClient:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                created_clients.append(
                    {
                        "proxy": kwargs.get("proxy"),
                        "trust_env": kwargs.get("trust_env"),
                    }
                )
                self._inner = orig_async_client(*args, **kwargs)

            async def __aenter__(self) -> "_RecordingAsyncClient":
                return self

            async def __aexit__(self, *args: Any) -> None:
                await self._inner.aclose()

        async def _fake_cg_coins(*args: Any, **kwargs: Any) -> list[Any]:
            return []

        async def _fake_cg_tickers(*args: Any, **kwargs: Any) -> list[Any]:
            return []

        async def _fake_lifi_tokens(*args: Any, **kwargs: Any) -> list[Any]:
            return []

        async def _fake_currencies(self) -> None:
            return None

        async def _fake_markets(self) -> dict[str, Any]:
            return {}

        monkeypatch.setattr("arb_monitor.pipeline.httpx.AsyncClient", _RecordingAsyncClient)
        monkeypatch.setattr("arb_monitor.pipeline.fetch_coingecko_coins_list", _fake_cg_coins)
        monkeypatch.setattr("arb_monitor.pipeline.fetch_coingecko_exchange_tickers", _fake_cg_tickers)
        monkeypatch.setattr("arb_monitor.pipeline.fetch_lifi_tokens", _fake_lifi_tokens)
        monkeypatch.setattr(CEXCollector, "fetch_currencies_guarded", _fake_currencies)
        monkeypatch.setattr(CEXCollector, "load_markets_guarded", _fake_markets)

        await pipeline._fetch_live_mappings()
        assert created_clients == [
            {"proxy": "http://127.0.0.1:7897", "trust_env": False},
            {"proxy": None, "trust_env": False},
        ]
    finally:
        await pipeline.close()


@pytest.mark.asyncio
async def test_dry_run_and_offline_preflight_skip_live_proxy_probing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _boom(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("resolve_proxy_routes must not be called in dry-run or offline mode")

    monkeypatch.setattr(main_mod, "resolve_proxy_routes", _boom, raising=False)
    monkeypatch.setattr(preflight_mod, "resolve_proxy_routes", _boom, raising=False)

    cfg_path = REPO_ROOT / "config" / "settings.example.yaml"
    bundle_path = REPO_ROOT / "tests" / "fixtures" / "recorded_multihop_bundle.json"

    rc = await main_mod.async_main(
        [
            "--config",
            str(cfg_path),
            "--once",
            "--dry-run",
            "--fixture-bundle",
            str(bundle_path),
            "--data-dir",
            str(tmp_path),
        ]
    )
    assert rc == 0

    settings = AppSettings.from_yaml(cfg_path)
    report = await preflight_mod.run_preflight(settings, config_path=cfg_path, offline=True)
    assert report.observation_only is True
