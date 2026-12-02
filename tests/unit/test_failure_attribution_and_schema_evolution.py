from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.diagnostics.report import generate_shadow_run_report
from arb_monitor.engine.multihop_sim import ResolvedEdgeData, simulate_multihop_path
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.handoff import CycleTelemetryRecord
from arb_monitor.models.path import CandidatePath, PathLegSpec
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.storage.sink import CYCLE_TELEMETRY_ARROW_SCHEMA, BufferedParquetSink

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


@pytest.mark.asyncio
async def test_dex_quote_fallthrough_preserves_rate_limited_over_no_route_and_never_clobbers_concurrent_tasks() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    usdt = eth_chain.quote_token.address
    rate_limited_tok = "0x1111111111111111111111111111111111111111"
    healthy_tok = "0x2222222222222222222222222222222222222222"

    def _handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        if host == "api.0x.org":
            buy_tok = request.url.params.get("buyToken", "")
            if buy_tok == healthy_tok:
                amt_in = int(request.url.params["sellAmount"])
                return httpx.Response(200, json={"buyAmount": str(amt_in * 2), "gasCostUsd": "0.10"})
            return httpx.Response(429, json={"message": "too many requests"})
        if host == "aggregator-api.kyberswap.com":
            return httpx.Response(404, json={"message": "no route"})
        if host == "li.quest":
            return httpx.Response(429, json={"message": "Rate limit exceeded, retry in 20 minutes"})
        return httpx.Response(404)

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=5,
        enable_kyberswap=True,
        zerox_api_key="zx-key",
        enable_zerox=True,
    )
    try:
        bad_res, ok_res = await asyncio.gather(
            collector.fetch_pair_ladder_with_reason(
                eth_chain,
                from_token=usdt,
                from_decimals=6,
                to_token=rate_limited_tok,
                to_decimals=6,
                anchor_inputs=[100.0],
                side="BUY",
            ),
            collector.fetch_pair_ladder_with_reason(
                eth_chain,
                from_token=usdt,
                from_decimals=6,
                to_token=healthy_tok,
                to_decimals=6,
                anchor_inputs=[100.0],
                side="BUY",
            ),
        )
    finally:
        await collector.close()

    assert bad_res[0] is None
    assert bad_res[1] == "rate_limited"
    assert ok_res[0] is not None
    assert ok_res[1] is None
    assert collector.cycle_429_count >= 2


def _make_dex_path(in_c: str, out_c: str) -> CandidatePath:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    return CandidatePath(
        ts=now,
        target_canonical_id="tok",
        target_symbol="TOK",
        route_type="DEX_CEX",
        path_signature=f"sig:{in_c}->{out_c}",
        path_summary=f"USDT->TOK",
        legs=[
            PathLegSpec(
                step=0,
                kind="DEX_SWAP",
                venue="kyberswap",
                chain_id="eip155:1",
                pair_or_route="TOK/USDT",
                in_asset_id="usdt",
                out_asset_id="tok",
                in_symbol="USDT",
                out_symbol="TOK",
                in_contract=in_c,
                out_contract=out_c,
                in_decimals=6,
                out_decimals=6,
                coarse_rate=1.0,
                fee_rate=0.003,
            )
        ],
        hop_count=1,
        leg_count=1,
        estimated_total_duration_s=15,
        coarse_net_spread_pct=0.25,
        raw_spread_pct=0.26,
        entry_venue="kyberswap:eip155:1",
        exit_venue="binance",
    )


def _make_bridge_path(from_c: str, to_c: str) -> CandidatePath:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    return CandidatePath(
        ts=now,
        target_canonical_id="tok",
        target_symbol="TOK",
        route_type="DEX_DEX_CROSSCHAIN",
        path_signature=f"bridge:{from_c}->{to_c}",
        path_summary="ETH->ARB",
        legs=[
            PathLegSpec(
                step=0,
                kind="CROSSCHAIN_BRIDGE",
                venue="lifi",
                chain_id="eip155:1",
                dest_chain_id="eip155:42161",
                pair_or_route="ETH->ARB",
                in_asset_id="tok",
                out_asset_id="tok",
                in_symbol="TOK",
                out_symbol="TOK",
                in_contract=from_c,
                out_contract=to_c,
                in_decimals=6,
                out_decimals=6,
                coarse_rate=1.0,
                fee_rate=0.0,
            )
        ],
        hop_count=1,
        leg_count=1,
        estimated_total_duration_s=60,
        coarse_net_spread_pct=0.25,
        raw_spread_pct=0.26,
        entry_venue="kyberswap:eip155:1",
        exit_venue="kyberswap:eip155:42161",
    )


def test_multihop_sim_splits_quote_and_bridge_rate_limited_from_true_illiquidity() -> None:
    in_c = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
    out_c = "0x3333333333333333333333333333333333333333"
    dex_path = _make_dex_path(in_c, out_c)

    sim_429 = simulate_multihop_path(
        100.0,
        dex_path,
        ResolvedEdgeData(dex_ladder_failures={("eip155:1", in_c, out_c): "rate_limited"}),
    )
    assert sim_429.simulation.feasible is False
    assert sim_429.simulation.infeasible_reason == "quote_rate_limited"

    sim_cb = simulate_multihop_path(
        100.0,
        dex_path,
        ResolvedEdgeData(dex_ladder_failures={("eip155:1", in_c, out_c): "circuit_open"}),
    )
    assert sim_cb.simulation.feasible is False
    assert sim_cb.simulation.infeasible_reason == "quote_circuit_open"

    sim_no_route = simulate_multihop_path(
        100.0,
        dex_path,
        ResolvedEdgeData(dex_ladder_failures={("eip155:1", in_c, out_c): "no_route"}),
    )
    assert sim_no_route.simulation.feasible is False
    assert sim_no_route.simulation.infeasible_reason == "insufficient_dex_liquidity"

    br_path = _make_bridge_path(out_c, out_c)
    sim_br_429 = simulate_multihop_path(
        100.0,
        br_path,
        ResolvedEdgeData(
            bridge_ladder_failures={("eip155:1", "eip155:42161", out_c, out_c): "rate_limited"}
        ),
    )
    assert sim_br_429.simulation.feasible is False
    assert sim_br_429.simulation.infeasible_reason == "bridge_rate_limited"

    sim_br_miss = simulate_multihop_path(100.0, br_path, ResolvedEdgeData())
    assert sim_br_miss.simulation.feasible is False
    assert sim_br_miss.simulation.infeasible_reason == "no_bridge_route"


@pytest.mark.asyncio
async def test_duckdb_repository_reads_mixed_old_and_new_cycle_telemetry_schemas_in_same_partition(
    tmp_path: Path,
) -> None:
    part_dir = tmp_path / "timeseries" / "cycle_telemetry" / "dt=2026-11-30"
    part_dir.mkdir(parents=True, exist_ok=True)

    # Write a legacy Parquet file missing the 3 new int32 429/cooldown columns
    new_cols = {
        "collector_429_count",
        "collector_cooldown_count",
        "collector_call_failed_count",
        "rate_limited_edge_count",
    }
    legacy_schema = pa.schema([f for f in CYCLE_TELEMETRY_ARROW_SCHEMA if f.name not in new_cols])
    t_old = datetime(2026, 11, 30, 10, 0, tzinfo=timezone.utc)
    legacy_row = {
        "ts": t_old,
        "cycle_number": 1,
        "cycle_duration_s": 9.5,
        "is_discovery_cycle": False,
        "coarse_quotes_count": 200,
        "stage1_noise_pools_filtered": 2,
        "stage1_paths_count": 10,
        "stage2_evaluated_count": 10,
        "edge_cache_hits": 6,
        "edge_cache_misses": 4,
        "edge_cache_hit_rate": 0.6,
        "tier_a_count": 0,
        "tier_b_count": 0,
        "watchlist_count": 0,
        "quarantined_count": 0,
        "rejected_count": 0,
        "ai_calls_count": 0,
        "alerts_dispatched": 0,
        "collector_error_count": 0,
        "wallet_verified_json": "{}",
    }
    pq.write_table(
        pa.Table.from_pylist([legacy_row], schema=legacy_schema),
        part_dir / "part-0001.parquet",
    )

    # Write a new Parquet file via BufferedParquetSink with collector_429_count=5
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    await sink.enqueue_cycle_telemetry(
        CycleTelemetryRecord(
            ts=datetime(2026, 11, 30, 10, 1, tzinfo=timezone.utc),
            cycle_number=2,
            cycle_duration_s=11.0,
            is_discovery_cycle=False,
            coarse_quotes_count=210,
            stage1_noise_pools_filtered=1,
            stage1_paths_count=10,
            stage2_evaluated_count=10,
            edge_cache_hits=7,
            edge_cache_misses=3,
            edge_cache_hit_rate=0.7,
            tier_a_count=0,
            tier_b_count=0,
            watchlist_count=0,
            quarantined_count=0,
            rejected_count=0,
            ai_calls_count=0,
            alerts_dispatched=0,
            collector_error_count=0,
            collector_429_count=5,
            collector_cooldown_count=2,
            rate_limited_edge_count=1,
            wallet_verified_json="{}",
        )
    )
    await sink.flush_all()

    repo = DuckDBRepository(base_dir=tmp_path)
    df = repo.query_cycle_telemetry(hours=24.0)
    assert len(df) == 2
    rows_by_cycle = {r["cycle_number"]: r for r in df.to_dicts()}
    assert rows_by_cycle[1]["collector_429_count"] == 0
    assert rows_by_cycle[1]["collector_cooldown_count"] == 0
    assert rows_by_cycle[1]["rate_limited_edge_count"] == 0
    assert rows_by_cycle[2]["collector_429_count"] == 5

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.total_cycles == 2
    assert report.total_collector_429_count == 5
    assert report.total_collector_cooldown_count == 2
    assert report.rate_limited_cycles == 1
    assert report.rate_limited_cycle_ratio == pytest.approx(0.5)


def test_classify_exception_maps_httpx_and_ccxt_timeouts_to_timeout() -> None:
    import ccxt
    from arb_monitor.collectors.base import _classify_exception

    assert _classify_exception(httpx.ReadTimeout("read timed out")) == "timeout"
    assert _classify_exception(httpx.ConnectTimeout("connect timed out")) == "timeout"
    assert _classify_exception(ccxt.RequestTimeout("exchange timeout")) == "timeout"
    assert _classify_exception(httpx.ConnectError("connection reset")) == "transport"


def test_d7_packet_persists_capacity_profile_and_deserializes_legacy_json() -> None:
    import json
    from arb_monitor.config import ThresholdsConfig
    from arb_monitor.engine.scoring import build_execution_candidate_packet
    from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
    from arb_monitor.models.handoff import ExecutionCandidatePacket, RiskProfile, ScoreBreakdown

    now = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    path = _make_dex_path(
        "0xdAC17F958D2ee523a2206206994597C13D831ec7",
        "0x3333333333333333333333333333333333333333",
    )
    cap = CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=100.0,
                feasible=True,
                net_spread_pct=0.22,
                net_profit_usd=22.0,
            ),
            SpreadSimulation(
                capital_usd=5000.0,
                feasible=False,
                infeasible_reason="insufficient_dex_liquidity",
            ),
        ],
        optimal_size_usd=100.0,
        max_viable_capital_usd=100.0,
        max_single_profit_usd=22.0,
        sweet_spot_label="MICRO",
    )
    pkt = build_execution_candidate_packet(
        ts=now,
        rank=1,
        path=path,
        capacity=cap,
        optimal_sim=None,
        trial_sim=None,
        stability=StabilityMetrics(
            consecutive_duration_min=3,
            decay_slope_10m=0.0,
            bilateral_turnover_15m_usd=(20_000.0, 20_000.0),
            low_sell_turnover_warning=False,
        ),
        score=78.0,
        score_breakdown=ScoreBreakdown(
            profit_score=20.0,
            liquidity_score=20.0,
            stability_score=18.0,
            trust_score=12.0,
            timeliness_simplicity_score=8.0,
        ),
        handoff_tier="TIER_A_TRIAL_EXEC",
        risk_profile=RiskProfile(hard_reject_passed=True),
        trigger_net_spread_pct=0.22,
        projected_arrival_spread_pct=0.22,
        wallet_status_verified=True,
        thresholds=ThresholdsConfig(),
    )
    raw = pkt.model_dump_json()
    parsed = json.loads(raw)
    assert len(parsed["capacity"]["simulations"]) == 2
    assert parsed["capacity"]["simulations"][0]["capital_usd"] == pytest.approx(100.0)
    assert parsed["capacity"]["simulations"][1]["infeasible_reason"] == "insufficient_dex_liquidity"

    # Legacy JSON lacking capacity key must deserialize cleanly with capacity=None
    del parsed["capacity"]
    legacy_pkt = ExecutionCandidatePacket.model_validate_json(json.dumps(parsed))
    assert legacy_pkt.capacity is None


@pytest.mark.asyncio
async def test_d6_collector_call_failed_telemetry_and_mixed_schema_report(
    tmp_path: Path,
) -> None:
    from arb_monitor.collectors.base import AbstractBaseCollector
    from arb_monitor.diagnostics.report import render_shadow_report_markdown

    def _failing_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "internal server error"})

    collector = AbstractBaseCollector(
        "test_col",
        client=httpx.AsyncClient(transport=httpx.MockTransport(_failing_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
    )
    try:
        res, reason = await collector._get_json_with_reason(
            "fetch_test",
            "https://example.invalid/api",
        )
    finally:
        await collector.close()

    assert res is None
    assert reason == "http_5xx"
    assert collector.cycle_call_failed_count == 1
    collector.reset_cycle_telemetry_counters()
    assert collector.cycle_call_failed_count == 0

    # Mixed legacy Parquet (no collector_call_failed_count) + new Parquet (collector_call_failed_count=1)
    part_dir = tmp_path / "timeseries" / "cycle_telemetry" / "dt=2026-12-01"
    part_dir.mkdir(parents=True, exist_ok=True)
    legacy_schema = pa.schema(
        [f for f in CYCLE_TELEMETRY_ARROW_SCHEMA if f.name != "collector_call_failed_count"]
    )
    legacy_row = {
        "ts": datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc),
        "cycle_number": 1,
        "cycle_duration_s": 9.5,
        "is_discovery_cycle": False,
        "coarse_quotes_count": 200,
        "stage1_noise_pools_filtered": 2,
        "stage1_paths_count": 10,
        "stage2_evaluated_count": 10,
        "edge_cache_hits": 6,
        "edge_cache_misses": 4,
        "edge_cache_hit_rate": 0.6,
        "tier_a_count": 0,
        "tier_b_count": 0,
        "watchlist_count": 0,
        "quarantined_count": 0,
        "rejected_count": 0,
        "ai_calls_count": 0,
        "alerts_dispatched": 0,
        "collector_error_count": 0,
        "collector_429_count": 0,
        "collector_cooldown_count": 0,
        "rate_limited_edge_count": 0,
        "wallet_verified_json": "{}",
    }
    pq.write_table(
        pa.Table.from_pylist([legacy_row], schema=legacy_schema),
        part_dir / "part-0001.parquet",
    )

    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    await sink.enqueue_cycle_telemetry(
        CycleTelemetryRecord(
            ts=datetime(2026, 12, 1, 10, 1, tzinfo=timezone.utc),
            cycle_number=2,
            cycle_duration_s=10.5,
            is_discovery_cycle=False,
            coarse_quotes_count=200,
            stage1_noise_pools_filtered=1,
            stage1_paths_count=10,
            stage2_evaluated_count=10,
            edge_cache_hits=5,
            edge_cache_misses=5,
            edge_cache_hit_rate=0.5,
            tier_a_count=0,
            tier_b_count=0,
            watchlist_count=0,
            quarantined_count=0,
            rejected_count=0,
            ai_calls_count=0,
            alerts_dispatched=0,
            collector_error_count=0,
            collector_call_failed_count=1,
            wallet_verified_json="{}",
        )
    )
    await sink.flush_all()

    repo = DuckDBRepository(base_dir=tmp_path)
    df = repo.query_cycle_telemetry(hours=24.0)
    assert len(df) == 2
    by_cycle = {r["cycle_number"]: r for r in df.to_dicts()}
    assert by_cycle[1]["collector_call_failed_count"] == 0
    assert by_cycle[2]["collector_call_failed_count"] == 1

    report = generate_shadow_run_report(tmp_path, hours=24.0)
    assert report.total_collector_call_failed_count == 1
    assert report.call_failed_cycles == 1
    assert report.error_cycle_ratio == pytest.approx(0.0)
    md = render_shadow_report_markdown(report)
    assert "Total Collector Call Failures" in md
