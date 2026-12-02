from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from arb_monitor.collectors import base as collector_base
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings, WebhookConfig
from arb_monitor.engine.sanity_guard import (
    detect_price_dislocation_suspect,
    filter_noisy_stage1_quotes,
)
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models import AnomalyCandidate, CapacityProfile, RawSpreadCandidate, SpreadSimulation, StabilityMetrics
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.models.market import CoarseQuote
from arb_monitor.notifier.webhook import WebhookNotifier
from arb_monitor.paper.models import PaperTradeRecord
from arb_monitor.paper.report import generate_paper_drift_report, render_paper_report_markdown
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import PaperTradeSink

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
TOK_ADDR = "0x4444444444444444444444444444444444444444"


def _make_packet(
    *,
    cid: str = "pkt-1",
    sig: str = "CEX(binance)->WD(eth)->DEX(kyberswap)",
    canonical_id: str = "tok",
    symbol: str = "TOK",
    tier: str = "TIER_A_TRIAL_EXEC",
    score: float = 85.0,
    ai_verdict: str = "OPPORTUNITY",
    capital_usd: float = 500.0,
    ts: datetime | None = None,
) -> ExecutionCandidatePacket:
    now = ts or datetime(2026, 12, 2, 18, 0, tzinfo=timezone.utc)
    legs = [
        ExecutionLegSpec(
            step=0,
            kind="CEX_SPOT_BUY",
            venue="binance",
            pair_or_route=f"{symbol}/USDT",
            in_asset="USDT",
            out_asset=symbol,
            in_amount=capital_usd,
            expected_out_amount=capital_usd * 0.999,
            min_out_amount=capital_usd * 0.99,
            fee_usd=capital_usd * 0.001,
            estimated_seconds=2,
        ),
        ExecutionLegSpec(
            step=1,
            kind="ONCHAIN_WITHDRAW",
            venue="binance",
            chain_id="eip155:1",
            pair_or_route="binance->eip155:1",
            in_asset=symbol,
            out_asset=symbol,
            in_contract=TOK_ADDR,
            out_contract=TOK_ADDR,
            in_amount=capital_usd * 0.999,
            expected_out_amount=capital_usd * 0.99,
            min_out_amount=capital_usd * 0.99,
            fee_usd=1.0,
            estimated_seconds=60,
        ),
        ExecutionLegSpec(
            step=2,
            kind="DEX_SWAP",
            venue="kyberswap",
            chain_id="eip155:1",
            pair_or_route=f"{symbol}->USDT",
            in_asset=symbol,
            out_asset="USDT",
            in_contract=TOK_ADDR,
            out_contract=ETH_USDT,
            in_amount=capital_usd * 0.99,
            expected_out_amount=capital_usd * 1.07,
            min_out_amount=capital_usd * 1.05,
            fee_usd=0.2,
            estimated_seconds=12,
        ),
    ]
    return ExecutionCandidatePacket(
        candidate_id=cid,
        ts=now,
        rank=1,
        handoff_tier=tier,  # type: ignore[arg-type]
        actionability_score=score,
        score_breakdown=ScoreBreakdown(
            profit_score=25.0,
            liquidity_score=20.0,
            stability_score=16.0,
            trust_score=15.0,
            timeliness_simplicity_score=9.0,
        ),
        target_canonical_id=canonical_id,
        target_symbol=symbol,
        route_type="MULTI_HOP",
        path_signature=sig,
        path_summary=f"USDT->{symbol}->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=74,
        recommended_trial_capital_usd=capital_usd,
        optimal_capital_usd=capital_usd,
        max_viable_capital_usd=capital_usd,
        raw_spread_pct=0.08,
        net_spread_500_pct=0.067,
        expected_net_spread_pct=0.0676,
        expected_net_profit_usd=capital_usd * 0.0676,
        projected_arrival_spread_pct=0.06,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        ai_verdict=ai_verdict,  # type: ignore[arg-type]
        legs=legs,
        trial_legs=legs,
    )


@pytest.mark.asyncio
async def test_paper_infeasible_exit_marks_flat_instead_of_zeroing_principal(
    tmp_path: Path,
) -> None:
    """P0-1: Infeasible exits must NOT record -100% principal loss."""
    t0 = datetime(2026, 12, 2, 18, 2, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _empty_dex(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"code": 4000, "message": "route not found"})

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_empty_dex)),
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
        rec = await sim.execute_paper_trade(_make_packet(capital_usd=500.0, ts=t0))
    finally:
        await dex_quote.close()

    assert rec.exit_feasible is False
    assert rec.exit_infeasible_reason == "insufficient_dex_liquidity"
    assert rec.win is False
    assert rec.realized_v_out_usd == pytest.approx(500.0)
    assert rec.realized_net_profit_usd == pytest.approx(0.0)
    assert rec.realized_net_spread_pct == pytest.approx(0.0)
    assert rec.drift_usd == pytest.approx(0.0)
    assert rec.drift_bps == pytest.approx(0.0)


def test_paper_report_excludes_infeasible_exits_from_pnl_drift_and_exit_gate(
    tmp_path: Path,
) -> None:
    """P0-1: Report must aggregate PnL/drift/win_rate/exit_gate strictly on feasible exits."""
    t0 = datetime(2026, 12, 2, 18, 0, tzinfo=timezone.utc)
    records: list[PaperTradeRecord] = []

    # 21 feasible exits: 17 wins (+$30), 4 losses (-$4.28) => cumulative +$492.88
    for i in range(21):
        is_win = i < 17
        profit = 30.0 if is_win else -4.28
        records.append(
            PaperTradeRecord(
                trade_id=f"feas-{i}",
                candidate_id=f"c-{i}",
                path_signature=f"sig-{i}",
                route_type="MULTI_HOP",
                target_canonical_id=f"tok-{i}",
                target_symbol=f"T{i}",
                handoff_tier="TIER_B_AI_AUDIT_FIRST",
                capital_mode="trial",
                t0_ts=t0 + timedelta(minutes=i),
                t_exit_ts=t0 + timedelta(minutes=i, seconds=60),
                simulated_transit_s=60.0,
                capital_usd=500.0,
                predicted_net_spread_pct=0.08,
                predicted_net_profit_usd=40.0,
                realized_v_out_usd=500.0 + profit,
                realized_net_spread_pct=profit / 500.0,
                realized_net_profit_usd=profit,
                drift_usd=profit - 40.0,
                drift_bps=((profit / 500.0) - 0.08) * 10_000.0,
                exit_feasible=True,
                exit_infeasible_reason=None,
                win=is_win,
                legs_json="[]",
            )
        )

    # 148 legacy infeasible exits that carried phantom -100% (-$500) losses
    for j in range(148):
        records.append(
            PaperTradeRecord(
                trade_id=f"infeas-{j}",
                candidate_id=f"ci-{j}",
                path_signature="gram-bsc",
                route_type="MULTI_HOP",
                target_canonical_id="gram",
                target_symbol="GRAM",
                handoff_tier="TIER_B_AI_AUDIT_FIRST",
                capital_mode="trial",
                t0_ts=t0 + timedelta(minutes=21 + j),
                t_exit_ts=t0 + timedelta(minutes=21 + j, seconds=60),
                simulated_transit_s=60.0,
                capital_usd=500.0,
                predicted_net_spread_pct=0.07,
                predicted_net_profit_usd=35.0,
                realized_v_out_usd=0.0,
                realized_net_spread_pct=-1.0,
                realized_net_profit_usd=-500.0,
                drift_usd=-535.0,
                drift_bps=-10700.0,
                exit_feasible=False,
                exit_infeasible_reason="insufficient_dex_liquidity",
                win=False,
                legs_json="[]",
            )
        )

    PaperTradeSink(tmp_path).write_records(records)
    report = generate_paper_drift_report(tmp_path, hours=168.0, min_trades=30)

    assert report.total_trades == 169
    assert report.feasible_exits == 21
    assert report.infeasible_exits == 148
    assert report.win_count == 17
    assert report.win_rate == pytest.approx(17 / 21, abs=1e-4)
    assert report.cumulative_realized_profit_usd == pytest.approx(492.88, abs=1e-2)
    assert report.mean_realized_profit_usd == pytest.approx(492.88 / 21, abs=1e-3)
    assert report.mean_drift_bps > -1000.0  # Not polluted by -10,700 bps phantom values
    assert report.exit_gate.min_trades_ok is False  # 21 feasible < 30 min_trades
    assert report.exit_gate.positive_expectancy_ok is True
    assert report.exit_gate.passed is False
    assert report.exit_failure_counts == {"insufficient_dex_liquidity": 148}

    md = render_paper_report_markdown(report)
    assert "Infeasible Exits" in md
    assert "148" in md


@pytest.mark.asyncio
async def test_paper_precheck_rejects_infeasible_exit_before_locking_entry(
    tmp_path: Path,
) -> None:
    """P0-2: Entry-side exit feasibility precheck blocks thin-pool routes before sleep/write."""
    t0 = datetime(2026, 12, 2, 18, 2, tzinfo=timezone.utc)
    slept: list[float] = []

    async def fake_sleep(sec: float) -> None:
        slept.append(sec)

    def _empty_dex(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"code": 4000, "message": "route not found"})

    pkt = _make_packet(cid="gram-1", sig="gram-pancake", canonical_id="gram", symbol="GRAM", ts=t0)

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        return [pkt]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_empty_dex)),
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
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
        precheck_exit_before_entry=True,
    )
    try:
        records = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert records == []
    assert slept == []
    assert sim.precheck_rejected_count == 1
    assert "gram-pancake" in sim.last_traded_at


@pytest.mark.asyncio
async def test_paper_deduplicates_same_canonical_id_keeps_highest_score(
    tmp_path: Path,
) -> None:
    """P2-1: Only the highest-score packet per canonical_id enters paper in a cycle."""
    t0 = datetime(2026, 12, 2, 5, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _ok_dex(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(amt * 1.05)), "gasUsd": "0.1"}}},
        )

    pkts = [
        _make_packet(cid="spk-low", sig="sig-low", canonical_id="spark", symbol="SPK", score=55.0, ts=t0),
        _make_packet(cid="spk-high", sig="sig-high", canonical_id="spark", symbol="SPK", score=72.0, ts=t0),
        _make_packet(cid="spk-mid", sig="sig-mid", canonical_id="spark", symbol="SPK", score=61.0, ts=t0),
    ]

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        return pkts

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_ok_dex)),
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
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
        max_per_canonical_per_cycle=1,
        precheck_exit_before_entry=False,
    )
    try:
        records = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(records) == 1
    assert records[0].candidate_id == "spk-high"


@pytest.mark.asyncio
async def test_paper_rejects_skipped_ai_verdict_for_tier_b_packets(
    tmp_path: Path,
) -> None:
    """P2-2: TIER_B_AI_AUDIT_FIRST packets with ai_verdict=SKIPPED must not enter paper."""
    t0 = datetime(2026, 12, 2, 7, 38, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _ok_dex(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(amt * 1.05)), "gasUsd": "0.1"}}},
        )

    skipped_b = _make_packet(
        cid="brkbb-skipped",
        sig="sig-brkbb",
        canonical_id="brkbb",
        symbol="BRKBB",
        tier="TIER_B_AI_AUDIT_FIRST",
        ai_verdict="SKIPPED",
        ts=t0,
    )
    audited_b = _make_packet(
        cid="spk-opp",
        sig="sig-spk",
        canonical_id="spark",
        symbol="SPK",
        tier="TIER_B_AI_AUDIT_FIRST",
        ai_verdict="OPPORTUNITY",
        ts=t0,
    )

    async def fake_fetch() -> list[ExecutionCandidatePacket]:
        return [skipped_b, audited_b]

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_ok_dex)),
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
        allowed_tiers=("TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST"),
        fetch_candidates_fn=fake_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: t0,
        require_ai_verdict_for_tier_b=True,
        precheck_exit_before_entry=False,
    )
    try:
        records = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(records) == 1
    assert records[0].candidate_id == "spk-opp"


def test_stage1_pool_denylist_filters_known_thin_pools() -> None:
    """P1-1: pool_denylist drops known stale/thin DEX pools in Stage 1."""
    now = datetime(2026, 12, 2, 18, 0, tzinfo=timezone.utc)
    bad_gram = CoarseQuote(
        ts=now,
        canonical_id="the-open-network",
        symbol="TONCOIN",
        venue_type="DEX",
        venue_name="pancakeswap",
        venue_key="dex:eip155:56:pancakeswap",
        chain_id="eip155:56",
        pool_or_pair="TONCOIN/AVAX",
        price_usd=5.5,
        liquidity_usd=35_000.0,
    )
    bad_meme = CoarseQuote(
        ts=now,
        canonical_id="memecoin",
        symbol="MEME",
        venue_type="DEX",
        venue_name="uniswap",
        venue_key="dex:eip155:1:uniswap",
        chain_id="eip155:1",
        pool_or_pair="MEME/PEPE",
        price_usd=0.0018,
        liquidity_usd=60_000.0,
    )
    good_dex = CoarseQuote(
        ts=now,
        canonical_id="the-open-network",
        symbol="TONCOIN",
        venue_type="DEX",
        venue_name="pancakeswap",
        venue_key="dex:eip155:56:pancakeswap",
        chain_id="eip155:56",
        pool_or_pair="TONCOIN/USDT",
        price_usd=5.2,
        liquidity_usd=500_000.0,
    )

    clean, dropped = filter_noisy_stage1_quotes(
        [bad_gram, bad_meme, good_dex],
        pool_denylist=[
            "pancakeswap:eip155:56:toncoin/avax",
            "uniswap:eip155:1:meme/pepe",
        ],
    )
    assert dropped == 2
    assert len(clean) == 1
    assert clean[0].pool_or_pair == "TONCOIN/USDT"


def test_extreme_dex_dislocation_quarantines_stale_2x_meme_quote() -> None:
    """P1-1: 105% DEX/CEX dislocation (MEME/PEPE 2.05x) must be quarantined even when wallet verified."""
    flags = detect_price_dislocation_suspect(
        1.0,
        2.05,
        canonical_id="memecoin",
        wallet_status_verified=True,
        sell_vol_15m_usd=50_000.0,
        has_dex_leg=True,
    )
    assert "EXTREME_DEX_DISLOCATION_SUSPECT" in flags

    # Normal 25% spread on DEX must NOT be quarantined
    normal_flags = detect_price_dislocation_suspect(
        1.0,
        1.25,
        canonical_id="popcat",
        wallet_status_verified=True,
        sell_vol_15m_usd=25_000.0,
        has_dex_leg=True,
    )
    assert normal_flags == []


@pytest.mark.asyncio
async def test_headerless_429_triggers_per_partition_exponential_backoff_and_resets_on_success() -> None:
    """P1-2: Repeated headerless 429s on kyberswap:eip155:56 escalate backoff without affecting ETH."""
    collector_base._SHARED_PROVIDER_LIMITERS.clear()
    bsc_chain = CHAIN_REGISTRY.get_chain("eip155:56")
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert bsc_chain is not None and eth_chain is not None

    mode = {"bsc_429": True}

    def _handler(request: httpx.Request) -> httpx.Response:
        if "/bsc/" in request.url.path and mode["bsc_429"]:
            return httpx.Response(429, json={"message": "too many requests"})
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": "1000000", "gasUsd": "0.1"}}},
        )

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=3,
        enable_kyberswap=True,
    )
    try:
        # 1st headerless 429 on BSC -> opens BSC breaker with base backoff (30s)
        await collector.fetch_buy_ladder(bsc_chain, TOK_ADDR, 18, anchor_sizes_usd=[100.0])
        bsc_breaker = collector._partition_breakers["kyberswap:eip155:56"]
        assert bsc_breaker.is_open
        first_cooldown = bsc_breaker._cooldown_override_s
        assert first_cooldown is not None and first_cooldown >= 15.0

        # ETH partition remains unaffected
        eth_ladder = await collector.fetch_buy_ladder(eth_chain, TOK_ADDR, 18, anchor_sizes_usd=[100.0])
        assert eth_ladder is not None

        # Simulate cooldown expiry and hit 2nd consecutive 429 -> backoff doubles
        bsc_breaker._opened_at = 0.0
        await collector.fetch_buy_ladder(bsc_chain, TOK_ADDR, 18, anchor_sizes_usd=[100.0])
        second_cooldown = bsc_breaker._cooldown_override_s
        assert second_cooldown is not None and second_cooldown >= first_cooldown * 2.0

        # Simulate cooldown expiry and recover -> streak resets
        bsc_breaker._opened_at = 0.0
        mode["bsc_429"] = False
        bsc_ladder = await collector.fetch_buy_ladder(bsc_chain, TOK_ADDR, 18, anchor_sizes_usd=[100.0])
        assert bsc_ladder is not None
        assert not bsc_breaker.is_open
        assert bsc_breaker._rate_limit_streak == 0
    finally:
        await collector.close()


@pytest.mark.asyncio
async def test_webhook_logs_warning_when_no_targets_configured() -> None:
    """P1-3: Null webhook config must log an explicit warning instead of silently dropping alerts."""
    now = datetime(2026, 12, 2, 18, 0, tzinfo=timezone.utc)
    notifier = WebhookNotifier(
        WebhookConfig(telegram_bot_token=None, telegram_chat_id=None, feishu_webhook_url=None)
    )
    notifier._logger = MagicMock()

    buy_q = CoarseQuote(
        ts=now,
        canonical_id="spk",
        symbol="SPK",
        venue_type="CEX",
        venue_name="binance",
        venue_key="cex:binance",
        pool_or_pair="SPK/USDT",
        price_usd=1.0,
    )
    sell_q = CoarseQuote(
        ts=now,
        canonical_id="spk",
        symbol="SPK",
        venue_type="DEX",
        venue_name="uniswap",
        venue_key="dex:eip155:1:uniswap",
        chain_id="eip155:1",
        pool_or_pair="SPK/USDT",
        price_usd=1.02,
    )
    raw = RawSpreadCandidate(
        ts=now,
        canonical_id="spk",
        symbol="SPK",
        route_type="CEX_DEX",
        buy_quote=buy_q,
        sell_quote=sell_q,
        raw_spread_pct=0.02,
    )
    cand = AnomalyCandidate(
        ts=now,
        raw_candidate=raw,
        capacity=CapacityProfile(
            optimal_size_usd=500.0,
            max_viable_size_usd=500.0,
            max_single_profit_usd=8.0,
            sweet_spot_label="SMALL",
            simulations=[
                SpreadSimulation(
                    capital_usd=500.0,
                    gross_spread_pct=0.02,
                    net_spread_pct=0.016,
                    net_profit_usd=8.0,
                    feasible=True,
                )
            ],
        ),
        stability=StabilityMetrics(
            consecutive_duration_min=3,
            decay_slope_10m=0.0,
            bilateral_turnover_15m_usd=(10_000.0, 10_000.0),
        ),
        trigger_net_spread_pct=0.016,
    )

    outcomes = await notifier.dispatch(cand, "OPPORTUNITY", None)
    assert outcomes == []
    notifier._logger.warning.assert_called_once()
    call_args = notifier._logger.warning.call_args
    assert call_args.args[0] == "webhook_no_targets_configured"
