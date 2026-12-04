from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings, CEXVenueConfig
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import PaperTradeSink, query_paper_trades

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
TOK_ADDR = "0x4444444444444444444444444444444444444444"


def _make_multihop_packet(
    *,
    cid: str = "pkt-1",
    sig: str = "CEX(binance)->WD(eth)->DEX(kyberswap)",
    ts: datetime | None = None,
) -> ExecutionCandidatePacket:
    now = ts or datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    legs = [
        ExecutionLegSpec(
            step=0,
            kind="CEX_SPOT_BUY",
            venue="binance",
            pair_or_route="TOK/USDT",
            in_asset="USDT",
            out_asset="TOK",
            in_amount=100.0,
            expected_out_amount=99.9,
            min_out_amount=98.9,
            fee_usd=0.1,
            estimated_seconds=2,
        ),
        ExecutionLegSpec(
            step=1,
            kind="ONCHAIN_WITHDRAW",
            venue="binance",
            chain_id="eip155:1",
            pair_or_route="binance->eip155:1",
            in_asset="TOK",
            out_asset="TOK",
            in_contract=TOK_ADDR,
            out_contract=TOK_ADDR,
            in_amount=99.9,
            expected_out_amount=98.9,
            min_out_amount=98.9,
            fee_usd=1.0,
            estimated_seconds=60,
        ),
        ExecutionLegSpec(
            step=2,
            kind="DEX_SWAP",
            venue="kyberswap",
            chain_id="eip155:1",
            pair_or_route="TOK->USDT",
            in_asset="TOK",
            out_asset="USDT",
            in_contract=TOK_ADDR,
            out_contract=ETH_USDT,
            in_amount=98.9,
            expected_out_amount=120.0,
            min_out_amount=118.8,
            fee_usd=0.2,
            estimated_seconds=12,
        ),
    ]
    return ExecutionCandidatePacket(
        candidate_id=cid,
        ts=now,
        rank=1,
        handoff_tier="TIER_A_TRIAL_EXEC",
        actionability_score=85.0,
        score_breakdown=ScoreBreakdown(
            profit_score=25.0,
            liquidity_score=20.0,
            stability_score=16.0,
            trust_score=15.0,
            timeliness_simplicity_score=9.0,
        ),
        target_canonical_id="tok",
        target_symbol="TOK",
        route_type="MULTI_HOP",
        path_signature=sig,
        path_summary="USDT->TOK->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=74,
        recommended_trial_capital_usd=100.0,
        optimal_capital_usd=100.0,
        max_viable_capital_usd=100.0,
        raw_spread_pct=0.20,
        net_spread_500_pct=0.18,
        expected_net_spread_pct=0.188,
        expected_net_profit_usd=18.8,
        projected_arrival_spread_pct=0.17,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        ai_verdict="OPPORTUNITY",
        legs=legs,
        trial_legs=legs,
    )


@pytest.mark.asyncio
async def test_multihop_paper_trade_locks_t0_waits_transit_and_measures_negative_exit_drift(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    clock_state = {"now": t0}
    slept: list[float] = []

    async def fake_sleep(sec: float) -> None:
        slept.append(float(sec))
        clock_state["now"] = clock_state["now"] + timedelta(seconds=float(sec))

    # Exit DEX price drops 5% relative to predicted 120.0 -> 114.0 USDT
    def _dex_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "aggregator-api.kyberswap.com"
        amt_in_raw = int(request.url.params["amountIn"])
        # 98.9 tokens (6 decimals = 98_900_000) -> 114_000_000 (114.0 USDT)
        out_raw = int(round(amt_in_raw * (114.0 / 98.9)))
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"routeSummary": {"amountOut": str(out_raw), "gasUsd": "0.20"}},
            },
        )

    settings = AppSettings()
    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sink = PaperTradeSink(tmp_path)
    mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:1",
            contract_address=TOK_ADDR,
            decimals=6,
        )
    ]
    sim = PaperDriftSimulator(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=sink,
        mappings=mappings,
        sleep_fn=fake_sleep,
        clock=lambda: clock_state["now"],
    )
    try:
        pkt = _make_multihop_packet(ts=t0)
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert slept == [60.0]
    assert rec.exit_feasible is True
    assert rec.win is True
    assert rec.realized_v_out_usd == pytest.approx(114.0, abs=1e-4)
    # Fixed costs = 1.0 (withdraw) + 0.2 (dex gas) = 1.2 -> 114.0 - 100.0 - 1.2 = 12.8
    assert rec.realized_net_profit_usd == pytest.approx(12.8, abs=1e-3)
    assert rec.drift_usd == pytest.approx(12.8 - 18.8, abs=1e-3)
    assert rec.drift_bps < 0.0

    df = query_paper_trades(tmp_path)
    assert len(df) == 1
    row = df.to_dicts()[0]
    assert row["trade_id"] == rec.trade_id
    assert row["realized_net_profit_usd"] == pytest.approx(12.8, abs=1e-3)


@pytest.mark.asyncio
async def test_paper_trade_exit_rate_limited_records_infeasible_loss_without_crashing(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"message": "too many requests"})

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sink = PaperTradeSink(tmp_path)
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=sink,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(_make_multihop_packet(ts=t0))
    finally:
        await dex_quote.close()

    assert rec.exit_feasible is False
    assert rec.exit_infeasible_reason == "quote_rate_limited"
    assert rec.win is False
    df = query_paper_trades(tmp_path)
    assert len(df) == 1
    assert df.to_dicts()[0]["exit_infeasible_reason"] == "quote_rate_limited"


@pytest.mark.asyncio
async def test_paper_simulator_deduplicates_inflight_and_cooldown_routes(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    clock_state = {"now": t0}

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "120000000", "gasUsd": "0.1"}}},
        )

    pkt = _make_multihop_packet(ts=t0)

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        return [pkt]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sink = PaperTradeSink(tmp_path)
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=sink,
        min_repeat_interval_s=300.0,
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: clock_state["now"],
    )
    try:
        first = await sim.poll_and_simulate_once()
        clock_state["now"] = t0 + timedelta(seconds=60)
        second = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(first) == 1
    assert len(second) == 0
    assert len(query_paper_trades(tmp_path)) == 1


def test_paper_package_maintains_strict_readonly_boundary() -> None:
    forbidden = {"create_order", "withdraw", "send_raw_transaction", "sign_transaction"}
    paper_dir = REPO_ROOT / "src" / "arb_monitor" / "paper"
    py_files = list(paper_dir.glob("*.py"))
    assert py_files, "Expected python modules under src/arb_monitor/paper/"
    for path in py_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Attribute) and node.func.attr in forbidden:
                    raise AssertionError(f"Forbidden call {node.func.attr} in {path}")
                if isinstance(node.func, ast.Name) and node.func.id in forbidden:
                    raise AssertionError(f"Forbidden call {node.func.id} in {path}")


@pytest.mark.asyncio
async def test_paper_simulator_allows_full_max_concurrent_trades_and_uses_capital_matched_spread_and_tax(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        # Exit quotes 1.25 USD per token
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"routeSummary": {"amountOut": str(int(round(amt * 1.25))), "gasUsd": "1.0"}},
            },
        )

    pkts = [
        _make_multihop_packet(cid=f"pkt-{i}", sig=f"sig-{i}", ts=t0).model_copy(
            update={
                "target_canonical_id": f"tok-{i}",
                "optimal_capital_usd": 5000.0,
                # Deliberately mismatched sim_500 spread (10%) vs optimal $5000 profit ($1,000 = 20%)
                "expected_net_spread_pct": 0.10,
                "expected_net_profit_usd": 1000.0,
            }
        )
        for i in range(3)
    ]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        capital_mode="optimal",
        max_concurrent_trades=3,
        mappings=[
            VenueAssetMapping(
                canonical_id="tok",
                venue_type="DEX",
                venue_name="uniswap",
                venue_symbol="TOK",
                base_symbol="TOK",
                chain_id="eip155:1",
                contract_address=TOK_ADDR,
                decimals=6,
            )
        ],
        security_by_contract={
            ("eip155:1", TOK_ADDR.lower()): SecurityReport(
                chain_id="eip155:1",
                contract_address=TOK_ADDR.lower(),
                sell_tax=0.10,
            )
        },
        fetch_candidates_fn=lambda: _async_list(pkts),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        records = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    # All 3 must run concurrently (previously double-counting capped at 2)
    assert len(records) == 3
    rec = records[0]
    # Predicted spread must use expected_net_profit_usd / capital_usd = 1000 / 5000 = 0.20, not 0.10
    assert rec.predicted_net_spread_pct == pytest.approx(0.20)
    # 98.9 * 1.25 * (1 - 0.10 sell_tax) = 111.2625
    assert rec.realized_v_out_usd == pytest.approx(98.9 * 1.25 * 0.90, abs=1e-3)


async def _async_list(items: list[ExecutionCandidatePacket]) -> list[ExecutionCandidatePacket]:
    return items


@pytest.mark.asyncio
async def test_pipeline_populates_legs_for_low_spread_watchlist_and_paper_simulator_executes(
    tmp_path: Path,
) -> None:
    from arb_monitor.ai.analyst import AIAnalyst
    from arb_monitor.collectors.bridge_lifi import LifiBridgeCollector
    from arb_monitor.collectors.dex_screener import DexScreenerCollector
    from arb_monitor.collectors.security_goplus import GoPlusSecurityCollector
    from arb_monitor.config import WebhookConfig
    from arb_monitor.models.handoff import HandoffCycleSnapshot
    from arb_monitor.notifier.webhook import WebhookNotifier
    from arb_monitor.pipeline import MonitorPipeline
    from arb_monitor.state import AnomalyFSM
    from arb_monitor.storage.repository import DuckDBRepository
    from arb_monitor.storage.sink import BufferedParquetSink

    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    settings = AppSettings.from_yaml(REPO_ROOT / "config" / "settings.example.yaml")
    settings.storage.data_dir = str(tmp_path)
    settings.enabled_chains = ["eip155:1"]
    settings.cexs = [
        CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, taker_fee=0.001, rate_limit_rps=100.0)
    ]
    settings.thresholds.min_duration_minutes = 1
    settings.thresholds.multihop_coarse_spread_pct = 0.02
    settings.thresholds.coarse_spread_pct = 0.02
    settings.thresholds.amm_fallback_chains = []
    settings.aggregators.enable_kyberswap = True
    settings.aggregators.provider_rate_limits = {"kyberswap": 1000.0, "lifi": 1000.0}
    settings.llm.enabled = False

    now = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    mappings = [
        VenueAssetMapping(
            canonical_id="usdt",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="USDT",
            base_symbol="USDT",
            chain_id="eip155:1",
            contract_address=ETH_USDT,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="eip155:1",
            contract_address=TOK_ADDR,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=0.0,
            min_withdraw_tokens=1.0,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:1",
            contract_address=TOK_ADDR,
            decimals=6,
            pool_address="0x7777777777777777777777777777777777777777",
            wallet_status_verified=True,
        ),
    ]

    class _BinanceStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            return {"TOK/USDT": {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0}}

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[1.0, 50_000.0]], "asks": [[1.0, 50_000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"cost": 50_000.0}]

        async def close(self) -> None:
            return None

    ds_pools = [
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": "0x7777777777777777777777777777777777777777",
            "baseToken": {"address": TOK_ADDR, "symbol": "TOK"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "1.05",
            "liquidity": {"usd": 500_000.0},
            "volume": {"h24": 500_000.0, "h1": 20_000.0},
        }
    ]

    def _quote_handler(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        # +4.65% gross DEX sell -> ~0.045 net spread (below 0.05 marginal & 0.20 TIER_A)
        out_raw = int(round(amt * 1.0465))
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(out_raw), "gasUsd": "0.05"}}},
        )

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_quote_handler)),
        owns_client=True,
        rate_limit_rps=1000.0,
        max_retries=0,
        enable_kyberswap=True,
        provider_rate_limits={"kyberswap": 1000.0, "lifi": 1000.0},
    )
    sink = BufferedParquetSink(tmp_path)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=reg,
        cex_collectors=[
            CEXCollector(
                settings.cexs[0],
                exchange_client=_BinanceStub(),
                chain_registry=reg,
                retry_wait_min_s=0.0,
                retry_wait_max_s=0.0,
            )
        ],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=ds_pools)))
        ),
        dex_quote=dex_quote,
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(404)))
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"result": {}})))
        ),
        sink=sink,
        repo=DuckDBRepository(tmp_path, sink=sink),
        fsm=AnomalyFSM(
            cooldown_minutes=settings.fsm.cooldown_minutes,
            uncertain_cooldown_minutes=settings.fsm.uncertain_cooldown_minutes,
            spread_jump_threshold=settings.fsm.spread_jump_threshold,
            resolve_after_minutes=settings.fsm.resolve_after_minutes,
        ),
        ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=lambda: _async_val(mappings),
        clock=lambda: now,
    )
    summary = await pipeline.run_cycle(now_ts=now)
    assert summary.handoff_snapshot_path is not None
    snap = HandoffCycleSnapshot.model_validate_json(
        Path(summary.handoff_snapshot_path).read_text(encoding="utf-8")
    )
    tok_pkt = next(p for p in snap.all_candidates if p.target_canonical_id == "tok")
    assert tok_pkt.handoff_tier == "WATCHLIST"
    assert len(tok_pkt.legs) >= 2
    assert len(tok_pkt.trial_legs) >= 2

    # Feed directly into PaperDriftSimulator and confirm end-to-end execution
    async def fake_sleep(_sec: float) -> None:
        return None

    paper_sim = PaperDriftSimulator(
        settings=settings,
        chain_registry=reg,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path / "paper"),
        mappings=mappings,
        sleep_fn=fake_sleep,
        clock=lambda: now,
    )
    try:
        rec = await paper_sim.execute_paper_trade(tok_pkt)
    finally:
        await pipeline.close()

    assert rec.exit_feasible is True
    assert rec.realized_net_profit_usd > 0.0


async def _async_val(val: Any) -> Any:
    return val


@pytest.mark.asyncio
async def test_paper_simulator_clamps_per_route_max_wait_and_records_exit_rtt_and_legacy_parquet(
    tmp_path: Path,
) -> None:
    import time
    import pyarrow as pa
    import pyarrow.parquet as pq
    from arb_monitor.paper.storage import PAPER_TRADES_ARROW_SCHEMA

    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
    slept: list[float] = []

    async def fake_sleep(sec: float) -> None:
        slept.append(float(sec))

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        time.sleep(0.01)
        amt = int(request.url.params["amountIn"])
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(amt * 1.2)), "gasUsd": "0.1"}}},
        )

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    pkt = _make_multihop_packet(ts=t0)
    # Set transit estimated_seconds = 800 (> MULTI_HOP cap 600s, < global 900s)
    long_legs = [
        pkt.legs[0],
        pkt.legs[1].model_copy(update={"estimated_seconds": 800}),
        pkt.legs[2],
    ]
    long_pkt = pkt.model_copy(update={"route_type": "MULTI_HOP", "legs": long_legs, "trial_legs": long_legs})

    # Seed a legacy paper_trades Parquet file missing exit_quote_rtt_ms in the same dt= partition
    part_dir = tmp_path / "timeseries" / "paper_trades" / "dt=2026-11-30"
    part_dir.mkdir(parents=True, exist_ok=True)
    legacy_schema = pa.schema(
        [
            f
            for f in PAPER_TRADES_ARROW_SCHEMA
            if f.name not in {"exit_quote_rtt_ms", "wallet_status_verified"}
        ]
    )
    legacy_row = {
        "trade_id": "legacy-1",
        "candidate_id": "cand-0",
        "path_signature": "sig-0",
        "route_type": "CEX_DEX",
        "target_canonical_id": "tok",
        "target_symbol": "TOK",
        "handoff_tier": "WATCHLIST",
        "capital_mode": "trial",
        "t0_ts": datetime(2026, 11, 30, 11, 0, tzinfo=timezone.utc),
        "t_exit_ts": datetime(2026, 11, 30, 11, 1, tzinfo=timezone.utc),
        "simulated_transit_s": 60.0,
        "capital_usd": 100.0,
        "predicted_net_spread_pct": 0.05,
        "predicted_net_profit_usd": 5.0,
        "realized_v_out_usd": 104.0,
        "realized_net_spread_pct": 0.04,
        "realized_net_profit_usd": 4.0,
        "drift_usd": -1.0,
        "drift_bps": -100.0,
        "exit_feasible": True,
        "exit_infeasible_reason": None,
        "win": True,
        "legs_json": "[]",
    }
    pq.write_table(
        pa.Table.from_pylist([legacy_row], schema=legacy_schema),
        part_dir / "part-legacy-1.parquet",
    )

    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(long_pkt)
    finally:
        await dex_quote.close()

    assert slept == [600.0]
    assert rec.simulated_transit_s == pytest.approx(600.0)
    assert rec.exit_quote_rtt_ms > 0.0
    assert rec.wallet_status_verified is True

    df = query_paper_trades(tmp_path)
    assert len(df) == 2
    by_id = {r["trade_id"]: r for r in df.to_dicts()}
    assert by_id["legacy-1"]["exit_quote_rtt_ms"] == pytest.approx(0.0)
    assert by_id["legacy-1"]["wallet_status_verified"] is None
    assert by_id[rec.trade_id]["exit_quote_rtt_ms"] == pytest.approx(rec.exit_quote_rtt_ms)
    assert by_id[rec.trade_id]["wallet_status_verified"] is True


@pytest.mark.asyncio
async def test_paper_simulator_records_unverified_wallet_status_for_aster_packet(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "120000000", "gasUsd": "0.1"}}},
        )

    pkt = _make_multihop_packet(ts=t0).model_copy(
        update={
            "handoff_tier": "TIER_B_AI_AUDIT_FIRST",
            "wallet_status_verified": False,
        }
    )
    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert rec.wallet_status_verified is False


@pytest.mark.asyncio
async def test_paper_exit_requote_prefers_leg_decimals_over_stale_mapping(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    seen_amount_in: list[int] = []

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(request: httpx.Request) -> httpx.Response:
        amt_in = int(request.url.params["amountIn"])
        seen_amount_in.append(amt_in)
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "120000000", "gasUsd": "0.2"}}},
        )

    base_pkt = _make_multihop_packet(ts=t0)
    updated_legs = list(base_pkt.legs)
    updated_legs[2] = updated_legs[2].model_copy(update={"in_decimals": 9, "out_decimals": 6})
    pkt = base_pkt.model_copy(update={"legs": updated_legs, "trial_legs": updated_legs})

    # Stale mapping claims 18 decimals for TOK_ADDR (mirrors GRAM 18 vs 9 mismatch).
    stale_mapping = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:1",
            contract_address=TOK_ADDR,
            decimals=18,
        )
    ]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        mappings=stale_mapping,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert seen_amount_in == [int(round(98.9 * (10**9)))]
    assert rec.exit_feasible is True
    assert rec.exit_infeasible_reason is None
    assert rec.realized_v_out_usd == pytest.approx(120.0)


@pytest.mark.asyncio
@pytest.mark.parametrize("amount_out_raw", ["1200000000", "1"])
async def test_paper_exit_unit_mismatch_blocks_10x_and_1e9_explosions_flat_accounting(
    tmp_path: Path,
    amount_out_raw: str,
) -> None:
    t0 = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": amount_out_raw, "gasUsd": "0.2"}}},
        )

    pkt = _make_multihop_packet(ts=t0)
    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        ok, _, _, _, precheck_reason = await sim._precheck_and_size_entry(pkt, t0)
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert ok is False
    assert precheck_reason == "EXIT_UNIT_MISMATCH"
    assert rec.exit_feasible is False
    assert rec.exit_infeasible_reason == "EXIT_UNIT_MISMATCH"
    assert rec.realized_v_out_usd == pytest.approx(rec.capital_usd)
    assert rec.realized_net_profit_usd == 0.0
    assert rec.drift_bps == 0.0


@pytest.mark.asyncio
async def test_paper_exit_allows_normal_transit_drift_within_unit_mismatch_bounds(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    # 90.0 USDT vs 120.0 expected = 0.75x (within 0.5x–1.5x legitimate drift bound)
    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "90000000", "gasUsd": "0.2"}}},
        )

    pkt = _make_multihop_packet(ts=t0)
    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert rec.exit_feasible is True
    assert rec.exit_infeasible_reason is None
    assert rec.realized_v_out_usd == pytest.approx(90.0)


@pytest.mark.asyncio
async def test_paper_exit_prefers_dex_quote_verified_decimals_cache(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    seen_amount_in: list[int] = []

    async def fake_sleep(_sec: float) -> None:
        return None

    def _handler(request: httpx.Request) -> httpx.Response:
        amt_in = int(request.url.params["amountIn"])
        seen_amount_in.append(amt_in)
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "120000000", "gasUsd": "0.2"}}},
        )

    base_pkt = _make_multihop_packet(ts=t0)
    updated_legs = list(base_pkt.legs)
    # Even if packet leg carries stale 18 decimals, DexQuoteCollector's verified cache (9) must win.
    updated_legs[2] = updated_legs[2].model_copy(update={"in_decimals": 18, "out_decimals": 6})
    pkt = base_pkt.model_copy(update={"legs": updated_legs, "trial_legs": updated_legs})

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    dex_quote._verified_decimals[("eip155:1", TOK_ADDR.lower())] = 9

    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert seen_amount_in == [int(round(98.9 * (10**9)))]
    assert rec.exit_feasible is True
    assert rec.realized_v_out_usd == pytest.approx(120.0)


@pytest.mark.asyncio
async def test_paper_cex_exit_records_nonzero_trading_fee_and_realized_slippage(
    tmp_path: Path,
) -> None:
    from unittest.mock import AsyncMock
    import json
    from arb_monitor.collectors.cex_ccxt import CEXCollector
    from arb_monitor.config import CEXVenueConfig
    from arb_monitor.paper.report import generate_paper_drift_report, render_paper_report_markdown

    t0 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    fake_exchange = AsyncMock()
    # Two-level bid book so orderbook walk incurs real slippage vs best bid (1.20)
    fake_exchange.fetch_order_book = AsyncMock(
        return_value={
            "bids": [[1.20, 50.0], [1.15, 100.0]],
            "asks": [[1.21, 100.0]],
        }
    )
    fake_exchange.fetch_trades = AsyncMock(return_value=[])
    cex = CEXCollector(
        CEXVenueConfig(id="okx", ccxt_id="okx", enabled=True, taker_fee=0.001),
        exchange_client=fake_exchange,
        chain_registry=CHAIN_REGISTRY,
    )

    pkt = _make_multihop_packet(ts=t0).model_copy(
        update={
            "route_type": "CEX_CEX",
            "legs": [
                ExecutionLegSpec(
                    step=1,
                    kind="CEX_SPOT_BUY",
                    venue="binance",
                    pair_or_route="TOK/USDT",
                    in_asset="USDT",
                    out_asset="TOK",
                    in_amount=100.0,
                    expected_out_amount=99.9,
                    min_out_amount=98.9,
                    fee_usd=0.10,
                    trading_fee_usd=0.10,
                    gas_fee_usd=0.0,
                    estimated_slippage_usd=0.05,
                    estimated_seconds=2,
                ),
                ExecutionLegSpec(
                    step=2,
                    kind="ONCHAIN_WITHDRAW",
                    venue="binance",
                    chain_id="eip155:1",
                    pair_or_route="withdraw:TOK",
                    in_asset="TOK",
                    out_asset="TOK",
                    in_amount=99.9,
                    expected_out_amount=98.9,
                    min_out_amount=98.9,
                    fee_usd=1.0,
                    trading_fee_usd=0.0,
                    gas_fee_usd=1.0,
                    estimated_slippage_usd=0.0,
                    estimated_seconds=60,
                ),
                ExecutionLegSpec(
                    step=3,
                    kind="CEX_SPOT_SELL",
                    venue="okx",
                    pair_or_route="TOK/USDT",
                    in_asset="TOK",
                    out_asset="USDT",
                    in_amount=98.9,
                    expected_out_amount=118.5,
                    min_out_amount=117.3,
                    fee_usd=0.12,
                    trading_fee_usd=0.12,
                    gas_fee_usd=0.0,
                    estimated_slippage_usd=0.0,
                    estimated_seconds=2,
                ),
            ],
            "trial_legs": [],
        }
    )

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(404))),
        owns_client=True,
        max_retries=0,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={"okx": cex},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        capital_mode="optimal",
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert rec.exit_feasible is True
    # 50 * 1.20 + 48.9 * 1.15 = 60.0 + 56.235 = 116.235 gross; * 0.999 = 116.118765 net
    assert rec.realized_v_out_usd == pytest.approx(116.235 * 0.999, rel=1e-4)
    legs_data = json.loads(rec.legs_json)
    exit_leg = legs_data[2]
    assert exit_leg["trading_fee_usd"] == pytest.approx(116.235 * 0.001, rel=1e-4)
    assert exit_leg["estimated_slippage_usd"] > 0.0
    assert exit_leg["fee_usd"] > 0.0
    assert rec.total_trading_fee_usd > 0.2
    assert rec.total_gas_fee_usd == pytest.approx(1.0)
    assert rec.total_slippage_usd > 0.0

    report = generate_paper_drift_report(
        tmp_path, hours=24.0, min_trades=1, now_ts=t0 + timedelta(minutes=5)
    )
    assert report.total_trading_fee_usd == pytest.approx(rec.total_trading_fee_usd, abs=1e-4)
    assert report.total_gas_fee_usd == pytest.approx(rec.total_gas_fee_usd, abs=1e-4)
    assert report.total_slippage_usd == pytest.approx(rec.total_slippage_usd, abs=1e-4)
    md = render_paper_report_markdown(report)
    assert "Total Trading Fees (USD)" in md
    assert "Total Gas & Withdraw Fees (USD)" in md
    assert "Total Slippage Cost (USD)" in md


@pytest.mark.asyncio
async def test_paper_trade_record_aggregates_three_part_costs_across_all_legs(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    # Exit DEX quote returns 117.0 USDT (3.0 USDT adverse slippage vs 120.0 expected) and $0.45 gas
    def _handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "117000000", "gasUsd": "0.45"}}},
        )

    base_pkt = _make_multihop_packet(ts=t0)
    legs = [
        base_pkt.legs[0].model_copy(
            update={"trading_fee_usd": 0.10, "gas_fee_usd": 0.0, "estimated_slippage_usd": 0.05, "fee_usd": 0.15}
        ),
        base_pkt.legs[1].model_copy(
            update={"trading_fee_usd": 0.0, "gas_fee_usd": 1.00, "estimated_slippage_usd": 0.0, "fee_usd": 1.00}
        ),
        base_pkt.legs[2].model_copy(
            update={"trading_fee_usd": 0.36, "gas_fee_usd": 0.20, "estimated_slippage_usd": 0.10, "fee_usd": 0.66}
        ),
    ]
    pkt = base_pkt.model_copy(update={"legs": legs, "trial_legs": legs})

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        sleep_fn=fake_sleep,
        clock=lambda: t0,
    )
    try:
        rec = await sim.execute_paper_trade(pkt)
    finally:
        await dex_quote.close()

    assert rec.exit_feasible is True
    # Trading fees: entry 0.10 + exit DEX implied LP fee (117.0 * 0.003 = 0.351) = 0.451
    assert rec.total_trading_fee_usd == pytest.approx(0.10 + 117.0 * 0.003, abs=1e-4)
    # Gas fees: transit 1.00 + exit live gas 0.45 = 1.45
    assert rec.total_gas_fee_usd == pytest.approx(1.45, abs=1e-4)
    # Slippage: entry 0.05 + exit adverse shortfall (120.0 - 117.0 = 3.0) = 3.05
    assert rec.total_slippage_usd == pytest.approx(3.05, abs=1e-4)
    # Persisted Parquet roundtrip retains all three cost totals
    df = query_paper_trades(tmp_path, hours=24.0, now_ts=t0 + timedelta(minutes=5))
    row = df.to_dicts()[0]
    assert row["total_trading_fee_usd"] == pytest.approx(rec.total_trading_fee_usd, abs=1e-4)
    assert row["total_gas_fee_usd"] == pytest.approx(rec.total_gas_fee_usd, abs=1e-4)
    assert row["total_slippage_usd"] == pytest.approx(rec.total_slippage_usd, abs=1e-4)
