from __future__ import annotations

import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.ai import AIAnalyst
from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.collectors.dex_screener import DexScreenerCollector
from arb_monitor.collectors.security_goplus import GoPlusSecurityCollector
from arb_monitor.collectors.bridge_lifi import LifiBridgeCollector
from arb_monitor.config import (
    AppSettings,
    CEXVenueConfig,
    LLMConfig,
    OpsHealthConfig,
    WebhookConfig,
)
from arb_monitor.diagnostics.report import generate_shadow_run_report
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.notifier import WebhookNotifier
from arb_monitor.ops.connectivity import ConnectivityGuard, is_global_network_outage
from arb_monitor.pipeline import MonitorPipeline
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


def test_is_global_network_outage_distinguishes_dex_only_outage_from_full_disconnect() -> None:
    assert (
        is_global_network_outage(
            total_quotes=120,
            transport_failed_sources=["dexscreener", "hyperliquid"],
        )
        is False
    )
    assert (
        is_global_network_outage(
            total_quotes=0,
            transport_failed_sources=["dexscreener"],
        )
        is False
    )
    assert (
        is_global_network_outage(
            total_quotes=0,
            transport_failed_sources=["dexscreener:eip155:1", "dexscreener:eip155:56"],
        )
        is True
    )
    assert (
        is_global_network_outage(
            total_quotes=0,
            transport_failed_sources=["binance", "dexscreener"],
        )
        is True
    )


@pytest.mark.asyncio
async def test_connectivity_guard_wait_until_online_backs_off_and_stops_on_success() -> None:
    sleeps: list[float] = []
    probes: list[str] = []
    probe_results = [False, False, False, False, True]

    async def _probe(url: str) -> bool:
        probes.append(url)
        return probe_results.pop(0)

    async def _sleep(secs: float) -> None:
        sleeps.append(secs)

    guard = ConnectivityGuard(
        OpsHealthConfig(
            network_probe_urls=["https://probe1.invalid", "https://probe2.invalid"],
            offline_backoff_initial_s=5.0,
            offline_backoff_max_s=15.0,
        ),
        probe_fn=_probe,
        sleep_fn=_sleep,
    )
    paused = await guard.wait_until_online()
    assert paused >= 0.0
    # Attempt 1: probe1=F, probe2=F -> sleep 5s; Attempt 2: probe1=F, probe2=F -> sleep 10s; Attempt 3: probe1=T
    assert sleeps == [5.0, 10.0]
    assert len(probes) == 5


@pytest.mark.asyncio
async def test_connectivity_guard_uses_per_site_proxy_and_trust_env_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9999")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9999")

    seen_calls: list[tuple[str, str | None, bool | None]] = []

    class _MockClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self._proxy = kwargs.get("proxy")
            self._trust_env = kwargs.get("trust_env")

        async def __aenter__(self) -> "_MockClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def get(self, url: str) -> httpx.Response:
            seen_calls.append((url, self._proxy, self._trust_env))
            return httpx.Response(503 if "binance" in url else 200)

    monkeypatch.setattr("arb_monitor.ops.connectivity.httpx.AsyncClient", _MockClient)

    binance_url = "https://api.binance.com/api/v3/ping"
    dex_url = "https://api.dexscreener.com/tokens/v1/solana/So11111111111111111111111111111111111111112"
    guard = ConnectivityGuard(
        OpsHealthConfig(
            network_probe_urls=[binance_url, dex_url],
            offline_backoff_initial_s=0.1,
            offline_backoff_max_s=0.2,
        ),
        proxy="http://127.0.0.1:8888",
        site_proxies={
            "binance": "http://127.0.0.1:7897",
            "dexscreener": None,
        },
    )

    await guard.wait_until_online()
    assert guard.last_wait_recovered is True
    assert seen_calls == [
        (binance_url, "http://127.0.0.1:7897", False),
        (dex_url, None, False),
    ]


@pytest.mark.asyncio
async def test_pipeline_offline_disconnect_pauses_without_recording_error_telemetry_and_resumes(
    tmp_path: Path,
) -> None:
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=["eip155:8453"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.0
    settings.scheduler.dex_whitelist_mode = "all"
    settings.ops.offline_backoff_initial_s = 1.0
    settings.ops.offline_backoff_max_s = 4.0
    settings.ops.offline_min_failing_sources = 2

    state = {"offline": False}
    tok_addr = "0x1111111111111111111111111111111111111111"

    class _FlakyBinance:
        async def fetch_tickers(self) -> dict[str, Any]:
            if state["offline"]:
                raise httpx.ConnectError("network down")
            return {
                "TOK/USDT": {
                    "symbol": "TOK/USDT",
                    "bid": 1.0,
                    "ask": 1.01,
                    "last": 1.005,
                    "quoteVolume": 100_000.0,
                }
            }

        async def close(self) -> None:
            return None

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        if state["offline"]:
            raise httpx.ConnectError("network down", request=request)
        return httpx.Response(
            200,
            json=[
                {
                    "chainId": "base",
                    "dexId": "aerodrome",
                    "pairAddress": "0xpool1",
                    "baseToken": {"address": tok_addr, "symbol": "TOK"},
                    "priceUsd": "1.005",
                    "liquidity": {"usd": 50_000.0},
                    "volume": {"h24": 100_000.0},
                }
            ],
        )

    probe_outcomes = [False, True]
    probe_calls: list[str] = []
    sleep_calls: list[float] = []

    async def _probe(url: str) -> bool:
        probe_calls.append(url)
        val = probe_outcomes.pop(0)
        if val:
            state["offline"] = False
        return val

    async def _sleep(secs: float) -> None:
        sleep_calls.append(secs)

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    guard = ConnectivityGuard(
        OpsHealthConfig(
            network_probe_urls=["https://probe.invalid"],
            offline_backoff_initial_s=1.0,
            offline_backoff_max_s=4.0,
        ),
        probe_fn=_probe,
        sleep_fn=_sleep,
    )

    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[
            CEXCollector(
                settings.cexs[0],
                exchange_client=_FlakyBinance(),
                max_retries=0,
                failure_threshold=1,
            )
        ],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
            owns_client=True,
            max_retries=0,
            failure_threshold=1,
        ),
        dex_quote=DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
        ),
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"result": {}}))
            ),
            owns_client=True,
        ),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        connectivity_guard=guard,
    )
    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address=tok_addr,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address=tok_addr,
        ),
    ]
    pipeline._last_mapping_refresh = datetime.now(timezone.utc)
    pipeline._last_incremental_refresh = datetime.now(timezone.utc)

    # Hook flips state to offline right before attempt 2 (cycle_idx == 1), then guard restores online
    def _before_cycle(cycle_idx: int, _ts: datetime) -> None:
        if cycle_idx == 1 and not probe_calls:
            state["offline"] = True

    pipeline._before_cycle_hook = _before_cycle

    try:
        summaries = await pipeline.run_loop(max_cycles=2)
    finally:
        await pipeline.close()

    assert len(summaries) == 2
    assert all(not s.offline_paused for s in summaries)
    assert probe_calls == ["https://probe.invalid", "https://probe.invalid"]
    assert sleep_calls == [1.0]
    assert pipeline.cex_collectors[0].circuit_breaker.is_open is False
    assert pipeline.dex_screener.get_open_partitions() == []

    telemetry_df = repo.query_cycle_telemetry(hours=24.0)
    assert telemetry_df.height == 2
    assert telemetry_df["collector_error_count"].to_list() == [0, 0]

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.error_cycles == 0
    assert report.error_cycle_ratio == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_sticky_transport_flag_survives_trailing_404_and_proxy_502_triggers_transport_flag() -> None:
    mode = {"step": "connect_err"}

    def _handler(request: httpx.Request) -> httpx.Response:
        if mode["step"] == "connect_err":
            raise httpx.ConnectError("network down", request=request)
        if mode["step"] == "404":
            return httpx.Response(404, json={"error": "not_found"})
        if mode["step"] == "502":
            return httpx.Response(502, json={"error": "bad_gateway"})
        return httpx.Response(200, json={"ok": True})

    proxied = AbstractBaseCollector(
        name="proxied",
        proxy="http://127.0.0.1:7890",
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=10,
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
    )
    direct = AbstractBaseCollector(
        name="direct",
        proxy=None,
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=10,
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
    )
    try:
        # (a) ConnectError followed by 404 keeps sticky flag True until explicitly reset
        mode["step"] = "connect_err"
        await proxied._get_json("op1", "https://example.invalid/1")
        assert proxied.had_transport_error_since_reset is True
        mode["step"] = "404"
        await proxied._get_json("op2", "https://example.invalid/2")
        assert proxied.last_error_was_transport is False
        assert proxied.had_transport_error_since_reset is True

        proxied.reset_transport_error_flag()
        assert proxied.had_transport_error_since_reset is False

        # (b) Proxy 502 triggers sticky transport flag when proxy is configured
        mode["step"] = "502"
        await proxied._get_json("op3", "https://example.invalid/3")
        assert proxied.had_transport_error_since_reset is True

        # (c) Direct (proxy=None) 502 does NOT trigger connectivity transport flag
        await direct._get_json("op4", "https://example.invalid/4")
        assert direct.had_transport_error_since_reset is False
    finally:
        await proxied.close()
        await direct.close()


@pytest.mark.asyncio
async def test_connectivity_guard_deadline_expiry_sets_last_wait_recovered_false_and_breaks_run_loop(
    tmp_path: Path,
) -> None:
    async def _always_down(_url: str) -> bool:
        return False

    async def _noop_sleep(_secs: float) -> None:
        return None

    guard = ConnectivityGuard(
        OpsHealthConfig(network_probe_urls=["https://probe.invalid"]),
        probe_fn=_always_down,
        sleep_fn=_noop_sleep,
    )
    await guard.wait_until_online(stop_deadline_mono=time.monotonic() - 1.0)
    assert guard.last_wait_recovered is False

    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=["eip155:8453"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.0
    settings.scheduler.dex_whitelist_mode = "all"
    settings.ops.offline_backoff_initial_s = 0.05
    settings.ops.offline_backoff_max_s = 0.05

    class _OfflineBinance:
        async def fetch_tickers(self) -> dict[str, Any]:
            raise httpx.ConnectError("down")

        async def close(self) -> None:
            return None

    def _offline_dex(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down", request=request)

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[CEXCollector(settings.cexs[0], exchange_client=_OfflineBinance(), max_retries=0)],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_offline_dex)),
            owns_client=True,
            max_retries=0,
        ),
        dex_quote=DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
        ),
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"result": {}}))),
            owns_client=True,
        ),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        connectivity_guard=guard,
    )
    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address="0x1111111111111111111111111111111111111111",
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address="0x1111111111111111111111111111111111111111",
        ),
    ]
    pipeline._last_mapping_refresh = datetime.now(timezone.utc)
    pipeline._last_incremental_refresh = datetime.now(timezone.utc)

    try:
        summaries = await pipeline.run_loop(max_duration_s=0.01)
    finally:
        await pipeline.close()

    assert summaries == []
    assert guard.last_wait_recovered is False
