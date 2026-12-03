from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from arb_monitor.config import AppSettings
from arb_monitor.engine.edge_cache import GoPlusTTLCache, Stage2EdgeCache
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.pipeline import FixturePipelineFactory
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.ui.server import create_console_app

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
MULTIHOP_BUNDLE_PATH = REPO_ROOT / "tests" / "fixtures" / "recorded_multihop_bundle.json"


def _sec_report(addr: str = "0xabc") -> SecurityReport:
    return SecurityReport(
        chain_id="eip155:8453",
        contract_address=addr,
        buy_tax=0.01,
        sell_tax=0.01,
        transfer_tax=0.0,
    )


def test_goplus_ttl_cache_hits_expires_evicts_and_ignores_none() -> None:
    cache = GoPlusTTLCache(ttl_s=60.0, max_entries=2)
    k1 = ("eip155:8453", "0x1")
    k2 = ("eip155:8453", "0x2")
    k3 = ("eip155:8453", "0x3")
    r1 = _sec_report("0x1")
    r2 = _sec_report("0x2")
    r3 = _sec_report("0x3")

    cache.put(k1, None, now_mono=10.0)
    assert cache.size == 0
    assert cache.get(k1, now_mono=10.0) == (False, None)
    assert cache.misses == 1

    cache.put(k1, r1, now_mono=10.0)
    assert cache.get(k1, now_mono=50.0) == (True, r1)
    assert cache.hits == 1

    # Expired after ttl_s
    assert cache.get(k1, now_mono=71.0) == (False, None)
    assert cache.misses == 2

    # Eviction of oldest when exceeding max_entries
    cache.put(k1, r1, now_mono=100.0)
    cache.put(k2, r2, now_mono=101.0)
    cache.put(k3, r3, now_mono=102.0)
    assert cache.size == 2
    assert cache.get(k1, now_mono=103.0) == (False, None)
    assert cache.get(k2, now_mono=103.0) == (True, r2)
    assert cache.get(k3, now_mono=103.0) == (True, r3)

    assert Stage2EdgeCache().hit_rate == 0.0


@pytest.mark.asyncio
async def test_pipeline_reuses_goplus_ttl_cache_across_cycles_and_records_stage_timings(
    tmp_path: Path,
) -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.01

    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=MULTIHOP_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )

    goplus_calls: dict[tuple[str, str], int] = {}
    goplus_non_none: set[tuple[str, str]] = set()
    orig_fetch = pipeline.goplus_collector.fetch_security_report

    async def _spied_goplus(*, chain_id: str, goplus_chain_id: str, contract_address: str):
        key = (chain_id, contract_address)
        goplus_calls[key] = goplus_calls.get(key, 0) + 1
        res = await orig_fetch(
            chain_id=chain_id,
            goplus_chain_id=goplus_chain_id,
            contract_address=contract_address,
        )
        if res is not None:
            goplus_non_none.add(key)
        return res

    pipeline.goplus_collector.fetch_security_report = _spied_goplus  # type: ignore[method-assign]

    summaries = await pipeline.run_loop(max_cycles=2)
    await pipeline.close()

    assert len(summaries) == 2
    assert goplus_non_none, "Expected at least one non-None GoPlus lookup on Cycle 1"
    for key in goplus_non_none:
        assert goplus_calls[key] == 1, (
            f"Cycle 2 should hit GoPlusTTLCache without extra HTTP calls for {key}: {goplus_calls}"
        )
    assert pipeline._goplus_ttl_cache.hits >= len(goplus_non_none)

    snap = HandoffCycleSnapshot.model_validate_json(
        (tmp_path / "handoff" / "latest_candidates.json").read_text(encoding="utf-8")
    )
    expected_keys = {
        "stage0_s",
        "stage1_s",
        "graph_s",
        "stage2_prefetch_s",
        "stage2_sim_s",
        "stage3_s",
    }
    assert expected_keys.issubset(snap.stage_timings_s.keys())
    assert all(snap.stage_timings_s[k] >= 0.0 for k in expected_keys)

    repo = DuckDBRepository(base_dir=tmp_path)
    app = create_console_app(data_dir=tmp_path, repo=repo)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/api/v1/status")
        assert resp.status_code == 200
        payload = resp.json()
        assert expected_keys.issubset(payload["stage_timings_s"].keys())


def test_settings_example_defaults_for_300s_cycle_gap_and_goplus_ttl() -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    assert settings.thresholds.max_cycle_gap_s == 300.0
    assert settings.scheduler.goplus_cache_ttl_s == 3600.0


@pytest.mark.asyncio
async def test_stage_timings_accounts_for_full_cycle_duration(tmp_path: Path) -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.01
    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=MULTIHOP_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )
    await pipeline.run_loop(max_cycles=1)
    await pipeline.close()

    snap = HandoffCycleSnapshot.model_validate_json(
        (tmp_path / "handoff" / "latest_candidates.json").read_text(encoding="utf-8")
    )
    assert "other_s" in snap.stage_timings_s
    assert snap.stage_timings_s["other_s"] >= 0.0
    total_stages = sum(snap.stage_timings_s.values())
    assert abs(total_stages - snap.cycle_duration_s) <= 0.1
