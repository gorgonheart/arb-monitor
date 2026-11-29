from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.ai import AIAnalyst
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
