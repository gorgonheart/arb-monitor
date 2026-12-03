from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import respx

from arb_monitor.ai import AIAnalyst
from arb_monitor.config import AppSettings, CEXVenueConfig, LLMConfig, WebhookConfig
from arb_monitor.mapping import ChainRegistry, fetch_coingecko_coins_list, fetch_coingecko_exchange_tickers, load_mapping_parquet
from arb_monitor.models import VenueAssetMapping
from arb_monitor.notifier import WebhookNotifier
from arb_monitor.pipeline import (
    MonitorPipeline,
    merge_mappings_preserving_missing_venues,
    write_mapping_freshness,
)
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


def _cex_map(venue: str, cid: str, sym: str, addr: str) -> VenueAssetMapping:
    return VenueAssetMapping(
        canonical_id=cid,
        venue_type="CEX",
        venue_name=venue,
        venue_symbol=f"{sym}/USDT",
        base_symbol=sym,
        chain_id="eip155:8453",
        contract_address=addr,
    )


def _dex_map(cid: str, sym: str, addr: str) -> VenueAssetMapping:
    return VenueAssetMapping(
        canonical_id=cid,
        venue_type="DEX",
        venue_name="onchain",
        venue_symbol=sym,
        base_symbol=sym,
        chain_id="eip155:8453",
        contract_address=addr,
    )


def _make_pipeline(tmp_path: Path, fetcher) -> MonitorPipeline:
    settings = AppSettings(
        cexs=[
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True),
            CEXVenueConfig(id="gate", ccxt_id="gateio", enabled=True),
        ],
        enabled_chains=["eip155:8453"],
    )
    settings.storage.data_dir = str(tmp_path)
    sink = BufferedParquetSink(base_dir=tmp_path)
    return MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[],
        dex_screener=None,  # type: ignore[arg-type]
        dex_quote=None,  # type: ignore[arg-type]
        bridge_collector=None,  # type: ignore[arg-type]
        goplus_collector=None,  # type: ignore[arg-type]
        sink=sink,
        repo=DuckDBRepository(base_dir=tmp_path, sink=sink),
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=fetcher,
    )


def test_merge_mappings_preserving_missing_venues() -> None:
    binance_new = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")
    binance_old = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")
    gate_old = _cex_map("gate", "tok-g", "TOKG", "0x2222222222222222222222222222222222222222")
    gate_dex_old = _dex_map("tok-g", "TOKG", "0x2222222222222222222222222222222222222222")

    merged, preserved = merge_mappings_preserving_missing_venues(
        fresh=[binance_new],
        previous=[binance_old, gate_old, gate_dex_old],
        enabled_cex_ids={"binance", "gate"},
    )
    assert preserved == ["gate"]
    assert len(merged) == 3
    venues = {(m.venue_type, m.venue_name, m.canonical_id) for m in merged}
    assert ("CEX", "binance", "tok-a") in venues
    assert ("CEX", "gate", "tok-g") in venues
    assert ("DEX", "onchain", "tok-g") in venues


@pytest.mark.asyncio
async def test_refresh_mappings_preserves_dropped_venue_writes_and_clears_freshness_sidecar(
    tmp_path: Path,
) -> None:
    b_row = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")
    g_row = _cex_map("gate", "tok-g", "TOKG", "0x2222222222222222222222222222222222222222")
    cycle_outputs = [
        [b_row, g_row],
        [b_row],
        [b_row, g_row],
    ]
    call_idx = {"i": 0}

    async def _fetcher() -> list[VenueAssetMapping]:
        out = cycle_outputs[call_idx["i"]]
        call_idx["i"] += 1
        return out

    pipeline = _make_pipeline(tmp_path, _fetcher)
    t0 = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)

    await pipeline.refresh_mappings_if_due(t0)
    assert {m.venue_name for m in pipeline.mappings} == {"binance", "gate"}
    freshness_path = tmp_path / "mapping" / "mapping_freshness.json"
    assert json.loads(freshness_path.read_text(encoding="utf-8"))["stale_venues"] == []

    # Cycle 2 after 25h: gate drops out of fresh -> preserved from previous + sidecar records gate
    t1 = t0 + timedelta(hours=25)
    pipeline._current_cycle_error_count = 0
    await pipeline.refresh_mappings_if_due(t1)
    assert {m.venue_name for m in pipeline.mappings} == {"binance", "gate"}
    persisted = load_mapping_parquet(tmp_path / "mapping" / "asset_mapping.parquet")
    assert {m.venue_name for m in persisted} == {"binance", "gate"}
    assert pipeline._mapping_retry_after == t1 + timedelta(minutes=15)
    assert pipeline._current_cycle_error_count == 0
    sidecar = json.loads(freshness_path.read_text(encoding="utf-8"))
    assert sidecar["stale_venues"] == ["gate"]
    assert "ts" in sidecar
    assert not (tmp_path / "mapping" / "mapping_freshness.json.tmp").exists()

    # Cycle 3 after retry backoff: gate recovers -> sidecar cleared to []
    t2 = t1 + timedelta(minutes=16)
    await pipeline.refresh_mappings_if_due(t2)
    sidecar_after = json.loads(freshness_path.read_text(encoding="utf-8"))
    assert sidecar_after["stale_venues"] == []
    assert pipeline._mapping_retry_after is None


@pytest.mark.asyncio
async def test_cold_start_missing_venue_still_counts_error_and_schedules_retry(
    tmp_path: Path,
) -> None:
    b_row = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")

    async def _fetcher() -> list[VenueAssetMapping]:
        return [b_row]

    pipeline = _make_pipeline(tmp_path, _fetcher)
    t0 = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)
    pipeline._current_cycle_error_count = 0
    await pipeline.refresh_mappings_if_due(t0)

    assert pipeline._current_cycle_error_count == 1
    assert pipeline._mapping_retry_after == t0 + timedelta(minutes=15)


@pytest.mark.asyncio
async def test_coingecko_fetchers_attach_demo_api_key_header() -> None:
    seen_headers: list[str | None] = []
    with respx.mock(assert_all_called=True) as mock:
        def _coins_handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(request.headers.get("x-cg-demo-api-key"))
            return httpx.Response(200, json=[])

        def _tickers_handler(request: httpx.Request) -> httpx.Response:
            seen_headers.append(request.headers.get("x-cg-demo-api-key"))
            return httpx.Response(200, json={"tickers": []})

        mock.get("https://api.coingecko.com/api/v3/coins/list").mock(side_effect=_coins_handler)
        mock.get("https://api.coingecko.com/api/v3/exchanges/binance/tickers").mock(
            side_effect=_tickers_handler
        )
        async with httpx.AsyncClient() as client:
            await fetch_coingecko_coins_list(client, api_key="cg-demo-secret")
            await fetch_coingecko_exchange_tickers(
                client,
                venue_name="binance",
                cg_exchange_id="binance",
                max_pages=1,
                api_key="cg-demo-secret",
            )

    assert seen_headers == ["cg-demo-secret", "cg-demo-secret"]


def test_write_mapping_freshness_sorts_dedupes_and_cleans_tmp(tmp_path: Path) -> None:
    out = tmp_path / "mapping" / "mapping_freshness.json"
    ts = datetime(2026, 11, 28, 1, 2, 3, tzinfo=timezone.utc)
    write_mapping_freshness(out, ["okx", "gate", "OKX"], ts)
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload == {"stale_venues": ["gate", "okx"], "ts": ts.isoformat()}
    assert not (tmp_path / "mapping" / "mapping_freshness.json.tmp").exists()


@pytest.mark.asyncio
async def test_total_stage0_rebuild_failure_marks_fallback_stale_and_schedules_retry(
    tmp_path: Path,
) -> None:
    b_row = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")
    g_row = _cex_map("gate", "tok-g", "TOKG", "0x2222222222222222222222222222222222222222")
    mode = {"behavior": "ok"}

    async def _fetcher() -> list[VenueAssetMapping]:
        if mode["behavior"] == "ok":
            return [b_row, g_row]
        if mode["behavior"] == "empty":
            return []
        raise RuntimeError("coingecko 429 on all endpoints")

    pipeline = _make_pipeline(tmp_path, _fetcher)
    t0 = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)
    await pipeline.refresh_mappings_if_due(t0)

    # Case A: total rebuild returns empty after 25h
    mode["behavior"] = "empty"
    t1 = t0 + timedelta(hours=25)
    pipeline._current_cycle_error_count = 0
    await pipeline.refresh_mappings_if_due(t1)
    assert pipeline._current_cycle_error_count == 1
    assert pipeline._mapping_retry_after == t1 + timedelta(minutes=15)
    freshness = json.loads((tmp_path / "mapping" / "mapping_freshness.json").read_text(encoding="utf-8"))
    assert freshness["stale_venues"] == ["binance", "gate"]

    # Case B: retry after 15m raises exception
    mode["behavior"] = "raise"
    t2 = t1 + timedelta(minutes=16)
    pipeline._current_cycle_error_count = 0
    await pipeline.refresh_mappings_if_due(t2)
    assert pipeline._current_cycle_error_count == 1
    assert pipeline._mapping_retry_after == t2 + timedelta(minutes=15)
    freshness2 = json.loads((tmp_path / "mapping" / "mapping_freshness.json").read_text(encoding="utf-8"))
    assert freshness2["stale_venues"] == ["binance", "gate"]


@pytest.mark.asyncio
async def test_refresh_mappings_uses_freshness_ts_not_incremental_parquet_mtime(
    tmp_path: Path,
) -> None:
    from arb_monitor.mapping import save_mapping_parquet

    b_row = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")
    g_row = _cex_map("gate", "tok-g", "TOKG", "0x2222222222222222222222222222222222222222")
    fresh_row = _cex_map("gate", "tok-new", "NEWG", "0x3333333333333333333333333333333333333333")

    t0 = datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=25)
    # Full rebuild occurred at t0, but incremental wallet refresh rewrote parquet at t1 (fresh mtime).
    mapping_path = tmp_path / "mapping" / "asset_mapping.parquet"
    save_mapping_parquet([b_row, g_row], mapping_path)
    write_mapping_freshness(tmp_path / "mapping" / "mapping_freshness.json", [], t0)

    calls = {"n": 0}

    async def _fetcher() -> list[VenueAssetMapping]:
        calls["n"] += 1
        return [b_row, g_row, fresh_row]

    pipeline = _make_pipeline(tmp_path, _fetcher)
    loaded = await pipeline.refresh_mappings_if_due(t1)

    assert calls["n"] == 1
    assert any(m.canonical_id == "tok-new" for m in loaded)


@pytest.mark.asyncio
async def test_refresh_mappings_forces_rebuild_when_newly_enabled_cex_missing_from_cache(
    tmp_path: Path,
) -> None:
    from arb_monitor.mapping import save_mapping_parquet

    b_row = _cex_map("binance", "tok-a", "TOKA", "0x1111111111111111111111111111111111111111")
    g_row = _cex_map("gate", "tok-g", "TOKG", "0x2222222222222222222222222222222222222222")

    t0 = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    t1 = t0 + timedelta(hours=1)
    # Cache is within 24h TTL, but only contains binance while settings now enable gate as well.
    mapping_path = tmp_path / "mapping" / "asset_mapping.parquet"
    save_mapping_parquet([b_row], mapping_path)
    write_mapping_freshness(tmp_path / "mapping" / "mapping_freshness.json", [], t0)

    calls = {"n": 0}

    async def _fetcher() -> list[VenueAssetMapping]:
        calls["n"] += 1
        return [b_row, g_row]

    pipeline = _make_pipeline(tmp_path, _fetcher)
    loaded = await pipeline.refresh_mappings_if_due(t1)

    assert calls["n"] == 1
    assert {m.venue_name for m in loaded} == {"binance", "gate"}
