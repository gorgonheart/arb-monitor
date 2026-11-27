from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from arb_monitor.config import AppSettings
from arb_monitor.models.handoff import CycleTelemetryRecord
from arb_monitor.pipeline import FixturePipelineFactory, Stage2EdgeCache
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.storage.sink import BufferedParquetSink
from arb_monitor.ui.server import create_console_app

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
MULTIHOP_BUNDLE_PATH = REPO_ROOT / "tests" / "fixtures" / "recorded_multihop_bundle.json"


def test_stage2_edge_cache_hit_rate_handles_zero_and_nonzero_counts() -> None:
    empty_cache = Stage2EdgeCache()
    assert empty_cache.hits == 0
    assert empty_cache.misses == 0
    assert empty_cache.hit_rate == 0.0

    cache = Stage2EdgeCache()
    cache.hits = 3
    cache.misses = 2
    assert cache.hit_rate == pytest.approx(0.6)


@pytest.mark.asyncio
async def test_cycle_telemetry_sink_and_duckdb_union_buffer_and_disk(tmp_path: Path) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)

    t1 = datetime(2026, 11, 27, 10, 0, tzinfo=timezone.utc)
    t2 = t1 + timedelta(minutes=1)

    rec1 = CycleTelemetryRecord(
        ts=t1,
        cycle_number=1,
        cycle_duration_s=2.5,
        is_discovery_cycle=True,
        coarse_quotes_count=120,
        stage1_noise_pools_filtered=3,
        stage1_paths_count=12,
        stage2_evaluated_count=10,
        edge_cache_hits=4,
        edge_cache_misses=8,
        edge_cache_hit_rate=4 / 12,
        tier_a_count=1,
        tier_b_count=2,
        watchlist_count=3,
        quarantined_count=1,
        rejected_count=3,
        ai_calls_count=2,
        alerts_dispatched=1,
        collector_error_count=0,
        wallet_verified_json=json.dumps({"binance": {"verified": 9, "total": 10, "ratio": 0.9}}),
    )
    await sink.enqueue_cycle_telemetry(rec1)
    flushed = await sink.flush_all()
    assert any("cycle_telemetry" in p.as_posix() for p in flushed)

    rec2 = rec1.model_copy(
        update={
            "ts": t2,
            "cycle_number": 2,
            "is_discovery_cycle": False,
            "cycle_duration_s": 1.2,
        }
    )
    await sink.enqueue_cycle_telemetry(rec2)
    assert len(sink.peek_cycle_telemetry()) == 1

    df = repo.query_cycle_telemetry(hours=72.0, limit=100)
    assert df.height == 2
    assert set(df["cycle_number"].to_list()) == {1, 2}


@pytest.mark.asyncio
async def test_multihop_pipeline_persists_cycle_telemetry_and_status_api_without_secrets(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "sk-live-secret-123")
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_SECRET", "sec-live-secret-456")

    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.01

    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=MULTIHOP_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )
    summaries = await pipeline.run_loop(max_cycles=2)
    await pipeline.close()

    assert len(summaries) == 2

    repo = DuckDBRepository(base_dir=tmp_path)
    df = repo.query_cycle_telemetry(hours=72.0, limit=50)
    assert df.height == 2
    assert any(hits >= 1 for hits in df["edge_cache_hits"].to_list())

    app = create_console_app(data_dir=tmp_path, repo=repo)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/api/v1/status")
        assert resp.status_code == 200
        payload = resp.json()
        assert "is_discovery_cycle" in payload
        assert "stage1_noise_pools_filtered" in payload
        assert "edge_cache_hit_rate" in payload
        assert "collector_error_count" in payload
        assert "wallet_verified_by_venue" in payload
        assert len(payload["wallet_verified_by_venue"]) >= 1

        serialized = json.dumps(payload)
        assert "sk-live-secret-123" not in serialized
        assert "sec-live-secret-456" not in serialized

    snapshot_text = (tmp_path / "handoff" / "latest_candidates.json").read_text(encoding="utf-8")
    assert "sk-live-secret-123" not in snapshot_text
    assert "sec-live-secret-456" not in snapshot_text
