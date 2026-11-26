from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

from arb_monitor.config import AppSettings
from arb_monitor.mapping.builder import load_mapping_parquet
from arb_monitor.pipeline import FixturePipelineFactory
from arb_monitor.storage.repository import DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
FIXTURE_BUNDLE_PATH = REPO_ROOT / "tests" / "fixtures" / "recorded_market_bundle.json"


def test_cli_once_dry_run_end_to_end(tmp_path: Path) -> None:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT / "src")

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "arb_monitor.main",
            "--once",
            "--dry-run",
            "--config",
            str(CONFIG_PATH),
            "--data-dir",
            str(tmp_path),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"CLI failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "JUP" in proc.stdout
    assert "HIGH_CONFIDENCE_OPPORTUNITY" in proc.stdout

    mapping_path = tmp_path / "mappings" / "asset_mapping.parquet"
    assert mapping_path.exists()
    mappings = load_mapping_parquet(mapping_path)
    fake_pepe_rows = [
        m
        for m in mappings
        if m.chain_id == "eip155:56"
        and m.contract_address.lower() == "0xdeadbeef00000000000000000000000000009999"
    ]
    assert fake_pepe_rows, "Expected FAKE_PEPE_BSC token in DEX asset mapping"
    assert all(m.canonical_id != "pepe" for m in fake_pepe_rows)
    assert not any(
        m.venue_type == "CEX" and m.canonical_id == fake_pepe_rows[0].canonical_id
        for m in mappings
    )

    coarse_parquets = list((tmp_path / "timeseries" / "coarse_quotes").rglob("*.parquet"))
    assert coarse_parquets, "Expected flushed coarse_quotes Hive Parquet files"

    verified_parquets = list((tmp_path / "timeseries" / "verified_anomalies").rglob("*.parquet"))
    assert verified_parquets, "Expected flushed verified_anomalies Hive Parquet files"

    repo = DuckDBRepository(tmp_path)
    df = repo.query_verified_anomalies(limit=500)
    assert df.height >= 2

    honeypot_rows = df.filter(pl.col("canonical_id") == "HONEYPOT_MEME")
    assert honeypot_rows.height >= 1
    assert all(v == "TRAP" for v in honeypot_rows["ai_verdict"].to_list())
    assert any("HONEYPOT" in flags for flags in honeypot_rows["goplus_risk_flags"].to_list())

    jup_opp_rows = df.filter(
        (pl.col("canonical_id") == "jupiter-exchange-solana")
        & (pl.col("ai_verdict") == "OPPORTUNITY")
    )
    assert jup_opp_rows.height == 1
    assert jup_opp_rows["net_spread_500_pct"][0] > 0.20

    # Normal coin, paused coin, and fake ticker coin must never enter verified_anomalies.
    for filtered_id in ("arbitrum", "paused-coin", "pepe", fake_pepe_rows[0].canonical_id):
        assert df.filter(pl.col("canonical_id") == filtered_id).height == 0


@pytest.mark.asyncio
async def test_live_loop_10_cycles_fault_tolerant_and_cooldown_bounded(tmp_path: Path) -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.scheduler.poll_interval_s = 0.01

    pipeline = FixturePipelineFactory.build(
        settings=settings,
        bundle_path=FIXTURE_BUNDLE_PATH,
        repo_root=REPO_ROOT,
    )

    # Inject a hard fault on cycle 4 of one collector (okx).
    okx_collector = next(c for c in pipeline.cex_collectors if c.cfg.id == "okx")
    original_fetch_tickers = okx_collector._exchange.fetch_tickers
    call_counter = {"count": 0}

    async def faulty_fetch_tickers():
        call_counter["count"] += 1
        if call_counter["count"] == 4:
            raise RuntimeError("Simulated exchange outage on cycle 4")
        return await original_fetch_tickers()

    okx_collector._exchange.fetch_tickers = faulty_fetch_tickers

    summaries = await pipeline.run_loop(max_cycles=10)
    await pipeline.close()

    assert len(summaries) == 10
    total_ai_calls = sum(s.ai_calls_count for s in summaries)
    assert total_ai_calls == 1, f"Expected exactly 1 AI call across cycles 2-10, got {total_ai_calls}"
    assert summaries[0].ai_calls_count == 0

    verified_parquets = list((tmp_path / "timeseries" / "verified_anomalies").rglob("*.parquet"))
    assert verified_parquets, "Expected Parquet buffers to flush cleanly on shutdown"
    repo = DuckDBRepository(tmp_path)
    df = repo.query_verified_anomalies(limit=500)
    jup_opp = df.filter(
        (pl.col("canonical_id") == "jupiter-exchange-solana")
        & (pl.col("ai_verdict") == "OPPORTUNITY")
    )
    assert jup_opp.height == 1
