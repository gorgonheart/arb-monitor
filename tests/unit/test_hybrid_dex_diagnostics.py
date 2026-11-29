from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from arb_monitor.config import AppSettings
from arb_monitor.diagnostics.preflight import _strict_passed, run_preflight
from arb_monitor.diagnostics.report import (
    generate_shadow_run_report,
    render_shadow_report_markdown,
)
from arb_monitor.models.handoff import CycleTelemetryRecord
from arb_monitor.storage.sink import BufferedParquetSink

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"


@pytest.mark.asyncio
async def test_preflight_offline_skips_key_warnings_for_keyless_hybrid_dex(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for venue in ("BINANCE", "OKX", "GATE", "MEXC"):
        monkeypatch.setenv(f"ARB_MONITOR_CEX_{venue}_API_KEY", f"ro-{venue.lower()}-key")
        monkeypatch.setenv(f"ARB_MONITOR_CEX_{venue}_API_SECRET", f"ro-{venue.lower()}-sec")

    settings = AppSettings.from_yaml(CONFIG_PATH)
    report = await run_preflight(settings, config_path=CONFIG_PATH, offline=True)
    by_id = {v.venue_id: v for v in report.venues}

    for hybrid_id in ("hyperliquid", "aster", "backpack"):
        assert by_id[hybrid_id].venue_class == "HYBRID_DEX"
        assert by_id[hybrid_id].requires_auth is False
        assert by_id[hybrid_id].has_api_key is False
        assert not any(hybrid_id in w.lower() for w in report.warnings)

    assert _strict_passed(report, offline=True) is True


@pytest.mark.asyncio
async def test_preflight_offline_warns_only_traditional_cex_without_keys() -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    report = await run_preflight(settings, config_path=CONFIG_PATH, offline=True)

    cex_key_warnings = [w for w in report.warnings if "without read-only API key/secret" in w]
    assert len(cex_key_warnings) == 1
    assert "binance" in cex_key_warnings[0].lower()
    for hybrid_id in ("hyperliquid", "aster", "backpack"):
        assert not any(hybrid_id in w.lower() for w in cex_key_warnings)


@pytest.mark.asyncio
async def test_m1_exit_gate_rejects_when_only_hybrid_dex_venues_verified(tmp_path: Path) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    t0 = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc)
    wallet_payload = {
        "hyperliquid": {"verified": 20, "total": 20, "ratio": 1.0, "venue_class": "HYBRID_DEX"},
        "aster": {"verified": 20, "total": 20, "ratio": 1.0, "venue_class": "HYBRID_DEX"},
        "backpack": {"verified": 20, "total": 20, "ratio": 1.0, "venue_class": "HYBRID_DEX"},
        "binance": {"verified": 0, "total": 20, "ratio": 0.0, "venue_class": "CEX"},
        "okx": {"verified": 10, "total": 20, "ratio": 0.5, "venue_class": "CEX"},
    }
    for idx in range(27):
        ts = t0 + timedelta(hours=idx)
        rec = CycleTelemetryRecord(
            ts=ts,
            cycle_number=idx + 1,
            cycle_duration_s=3.0,
            is_discovery_cycle=(idx == 0),
            coarse_quotes_count=100,
            stage1_noise_pools_filtered=1,
            stage1_paths_count=5,
            stage2_evaluated_count=5,
            edge_cache_hits=3,
            edge_cache_misses=2,
            edge_cache_hit_rate=0.6,
            tier_a_count=0,
            tier_b_count=1,
            watchlist_count=1,
            quarantined_count=0,
            rejected_count=0,
            ai_calls_count=0,
            alerts_dispatched=0,
            collector_error_count=0,
            wallet_verified_json=json.dumps(wallet_payload),
        )
        await sink.enqueue_cycle_telemetry(rec)
    await sink.flush_all()

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.exit_gate.span_hours_ok is True
    assert report.exit_gate.regular_cycle_p95_ok is True
    assert report.exit_gate.zero_fatal_errors_ok is True
    assert report.exit_gate.wallet_coverage_ok is False
    assert report.exit_gate.passed is False

    md = render_shadow_report_markdown(report)
    assert (
        "| Venue | Class | Quoted | Quoted Verified | Executability "
        "| All Mapped | Verified | Map Coverage |"
    ) in md
    assert "| hyperliquid | HYBRID_DEX |" in md
    assert "| binance | CEX |" in md


@pytest.mark.asyncio
async def test_m1_exit_gate_legacy_wallet_json_without_venue_class_defaults_to_cex(
    tmp_path: Path,
) -> None:
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    t0 = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc)
    legacy_payload = {
        "binance": {"verified": 9, "total": 10, "ratio": 0.9},
        "okx": {"verified": 9, "total": 10, "ratio": 0.9},
        "gate": {"verified": 9, "total": 10, "ratio": 0.9},
    }
    for idx in range(27):
        ts = t0 + timedelta(hours=idx)
        rec = CycleTelemetryRecord(
            ts=ts,
            cycle_number=idx + 1,
            cycle_duration_s=3.0,
            is_discovery_cycle=(idx == 0),
            coarse_quotes_count=100,
            stage1_noise_pools_filtered=0,
            stage1_paths_count=5,
            stage2_evaluated_count=5,
            edge_cache_hits=3,
            edge_cache_misses=2,
            edge_cache_hit_rate=0.6,
            tier_a_count=1,
            tier_b_count=0,
            watchlist_count=0,
            quarantined_count=0,
            rejected_count=0,
            ai_calls_count=0,
            alerts_dispatched=0,
            collector_error_count=0,
            wallet_verified_json=json.dumps(legacy_payload),
        )
        await sink.enqueue_cycle_telemetry(rec)
    await sink.flush_all()

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.exit_gate.wallet_coverage_ok is True
    assert report.exit_gate.passed is True
