from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest
import respx

from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AppSettings, WebhookConfig
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models import (
    AIDiligenceResult,
    AnomalyCandidate,
    CapacityProfile,
    CoarseQuote,
    RawSpreadCandidate,
    SecurityReport,
    SpreadSimulation,
    StabilityMetrics,
)
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.notifier.webhook import (
    WebhookNotifier,
    format_health_wecom_markdown,
    format_wecom_markdown,
)
from arb_monitor.ops.health import HealthAlertEvent
from arb_monitor.paper.cli import build_arg_parser
from arb_monitor.paper.models import PaperTradeRecord
from arb_monitor.paper.report import generate_paper_drift_report, render_paper_report_markdown
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import PaperTradeSink, query_paper_trades

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
APE_ADDR = "0x4d224452801aced8b2f0aebe155379bb5d594381"


def _make_trade(trade_id: str, ts: datetime, profit: float = 10.0) -> PaperTradeRecord:
    return PaperTradeRecord(
        trade_id=trade_id,
        candidate_id=f"c-{trade_id}",
        path_signature=f"sig-{trade_id}",
        route_type="MULTI_HOP",
        target_canonical_id="apecoin",
        target_symbol="APE",
        handoff_tier="TIER_A_TRIAL_EXEC",
        capital_mode="trial",
        t0_ts=ts,
        t_exit_ts=ts + timedelta(seconds=60),
        simulated_transit_s=60.0,
        capital_usd=500.0,
        predicted_net_spread_pct=0.03,
        predicted_net_profit_usd=15.0,
        realized_v_out_usd=500.0 + profit,
        realized_net_spread_pct=profit / 500.0,
        realized_net_profit_usd=profit,
        drift_usd=profit - 15.0,
        drift_bps=((profit / 500.0) - 0.03) * 10_000.0,
        exit_feasible=True,
        win=profit > 0.0,
        ai_verdict="OPPORTUNITY",
        legs_json="[]",
    )


def test_query_paper_trades_anchors_to_now_not_latest_trade(tmp_path: Path) -> None:
    """P0: After 8h of silence, --hours 10.5 must NOT pull in 18h-old historical trades."""
    now = datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc)
    old_burst = now - timedelta(hours=16)  # 16h ago -> outside 10.5h from now
    recent_window = now - timedelta(hours=8)  # 8h ago -> inside 10.5h from now

    PaperTradeSink(tmp_path).write_records(
        [
            _make_trade("old-1", old_burst),
            _make_trade("old-2", old_burst + timedelta(minutes=5)),
            _make_trade("recent-1", recent_window),
            _make_trade("recent-2", recent_window + timedelta(minutes=10)),
        ]
    )

    df_now = query_paper_trades(tmp_path, hours=10.5, now_ts=now)
    assert len(df_now) == 2
    assert set(df_now["trade_id"].to_list()) == {"recent-1", "recent-2"}

    # Explicit since_ts filter
    df_since = query_paper_trades(tmp_path, since_ts=now - timedelta(hours=9), now_ts=now)
    assert len(df_since) == 2

    # Report surfaces exact idle hours & active supply hours
    report = generate_paper_drift_report(tmp_path, hours=10.5, now_ts=now, min_trades=30)
    assert report.total_trades == 2
    assert report.idle_since_last_trade_hours == pytest.approx(7.83, abs=0.05)
    assert report.active_supply_hours == 1
    assert report.anchor_mode == "now"

    md = render_paper_report_markdown(report)
    assert "Idle Since Last Trade" in md
    assert "Active Supply Hours" in md


def test_paper_cli_supports_since_and_anchor_mode_flags() -> None:
    args = build_arg_parser().parse_args(
        ["report", "--since", "2026-12-03T00:46:00+08:00", "--anchor-mode", "now"]
    )
    assert args.since == "2026-12-03T00:46:00+08:00"
    assert args.anchor_mode == "now"


@pytest.mark.asyncio
async def test_wecom_card_renders_clear_chinese_3color_decision_format_with_packet() -> None:
    """P1: WeCom card must be readable Chinese markdown with colors, prices, path, timing, and zero backticks."""
    now = datetime(2026, 12, 3, 2, 35, tzinfo=timezone.utc)
    buy_q = CoarseQuote(
        ts=now,
        canonical_id="apecoin",
        symbol="APE",
        venue_type="CEX",
        venue_name="binance",
        venue_key="cex:binance",
        pool_or_pair="APE/USDT",
        price_usd=1.20,
        ask_usd=1.201,
    )
    sell_q = CoarseQuote(
        ts=now,
        canonical_id="apecoin",
        symbol="APE",
        venue_type="DEX",
        venue_name="uniswap",
        venue_key="dex:eip155:1:uniswap",
        chain_id="eip155:1",
        pool_or_pair="APE/USDT",
        price_usd=1.26,
        bid_usd=1.258,
    )
    raw = RawSpreadCandidate(
        ts=now,
        canonical_id="apecoin",
        symbol="APE",
        route_type="CEX_DEX",
        buy_quote=buy_q,
        sell_quote=sell_q,
        raw_spread_pct=0.048,
    )
    cand = AnomalyCandidate(
        ts=now,
        raw_candidate=raw,
        capacity=CapacityProfile(
            optimal_size_usd=2500.0,
            max_viable_size_usd=2500.0,
            max_single_profit_usd=85.50,
            sweet_spot_label="MEDIUM",
            simulations=[
                SpreadSimulation(
                    capital_usd=2500.0,
                    gross_spread_pct=0.048,
                    net_spread_pct=0.0342,
                    net_profit_usd=85.50,
                    feasible=True,
                )
            ],
        ),
        stability=StabilityMetrics(
            consecutive_duration_min=4,
            decay_slope_10m=-0.0005,
            bilateral_turnover_15m_usd=(120_000.0, 95_000.0),
        ),
        security=SecurityReport(
            chain_id="eip155:1",
            contract_address=APE_ADDR,
            buy_tax=0.0,
            sell_tax=0.0,
            risk_flags=[],
        ),
        trigger_net_spread_pct=0.0342,
        wallet_status_verified=True,
    )
    diligence = AIDiligenceResult(
        verdict="HIGH_CONFIDENCE_OPPORTUNITY",
        risk_score=3,
        root_cause_category="NEW_LISTING_FRAGMENTATION",
        stability_assessment="STABLE",
        recommended_max_capital_usd=2500.0,
        evidence_summary="Binance 与 Uniswap 短时盘口错配，充提通道正常。",
        red_flags=[],
        verification_checklist_for_human=["确认以太坊当前 Gas 费用", "核对 Uniswap 实时滑点"],
    )
    packet = ExecutionCandidatePacket(
        candidate_id="pkt-ape-1",
        ts=now,
        rank=1,
        handoff_tier="TIER_A_TRIAL_EXEC",
        actionability_score=78.5,
        score_breakdown=ScoreBreakdown(
            profit_score=24.0,
            liquidity_score=21.0,
            stability_score=15.0,
            trust_score=11.0,
            timeliness_simplicity_score=7.5,
        ),
        target_canonical_id="apecoin",
        target_symbol="APE",
        route_type="CEX_DEX",
        path_signature="sig-ape",
        path_summary="Binance 买 APE -> 提币 eip155:1 -> Uniswap 卖 APE",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=74,
        recommended_trial_capital_usd=500.0,
        optimal_capital_usd=2500.0,
        max_viable_capital_usd=2500.0,
        raw_spread_pct=0.048,
        expected_net_spread_pct=0.0342,
        expected_net_profit_usd=85.50,
        projected_arrival_spread_pct=0.031,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        ai_verdict="OPPORTUNITY",
    )

    payload = format_wecom_markdown(
        cand, "OPPORTUNITY", diligence, packet=packet, env_label="验证环境"
    )
    assert payload["msgtype"] == "markdown"
    content = payload["markdown"]["content"]
    assert "`" not in content
    assert len(content.encode("utf-8")) <= 4096
    assert "[验证环境]" in content
    assert "APE" in content
    assert '<font color="info">' in content
    assert "78.5" in content
    assert "74 秒" in content
    assert "1.201" in content
    assert "1.258" in content
    assert "人工核查清单" in content

    # Health alert also renders localized Chinese WeCom markdown
    health_ev = HealthAlertEvent(
        ts=now,
        severity="CRITICAL",
        code="DEX_OUTAGE",
        title="DEX 报价连续中断",
        detail="DexScreener 连续 3 轮返回 0 条报价",
    )
    h_payload = format_health_wecom_markdown(health_ev, env_label="验证环境")
    assert h_payload["msgtype"] == "markdown"
    assert "[验证环境]" in h_payload["markdown"]["content"]
    assert '<font color="warning">' in h_payload["markdown"]["content"]

    # End-to-end WebhookNotifier.dispatch passes packet and env_label
    wecom_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=ux-test"
    notifier = WebhookNotifier(
        WebhookConfig(wecom_webhook_url=wecom_url, env_label="验证环境")
    )
    captured: list[dict] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

    with respx.mock(assert_all_called=True) as mock:
        mock.post(wecom_url).mock(side_effect=_capture)
        outcomes = await notifier.dispatch(cand, "OPPORTUNITY", diligence, packet=packet)

    assert outcomes == [True]
    assert "[验证环境]" in captured[0]["markdown"]["content"]
    assert "人工核查清单" in captured[0]["markdown"]["content"]


def test_wecom_card_renders_cost_breakdown_and_three_llm_focus_sections_within_4096_bytes() -> None:
    from arb_monitor.models.alert import (
        AutomationComplexityAssessment,
        TradeScaleAssessment,
        VenueAssetRiskAssessment,
    )
    from arb_monitor.notifier.webhook import format_feishu_card, format_telegram_html

    now = datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)
    buy_q = CoarseQuote(
        ts=now,
        canonical_id="xstrc",
        symbol="XSTRC",
        venue_type="CEX",
        venue_name="okx",
        venue_key="cex:okx",
        pool_or_pair="XSTRC/USDT",
        price_usd=10.0,
        ask_usd=10.02,
    )
    sell_q = CoarseQuote(
        ts=now,
        canonical_id="xstrc",
        symbol="XSTRC",
        venue_type="DEX",
        venue_name="raydium",
        venue_key="dex:solana:mainnet:raydium",
        chain_id="solana:mainnet",
        pool_or_pair="XSTRC/USDC",
        price_usd=11.10,
        bid_usd=11.08,
    )
    cand = AnomalyCandidate(
        raw_candidate=RawSpreadCandidate(
            ts=now,
            canonical_id="xstrc",
            symbol="XSTRC",
            route_type="CEX_DEX",
            buy_quote=buy_q,
            sell_quote=sell_q,
            raw_spread_pct=0.105,
        ),
        capacity=CapacityProfile(
            optimal_size_usd=1000.0,
            max_viable_capital_usd=2500.0,
            max_single_profit_usd=88.50,
            sweet_spot_label="SMALL",
            simulations=[
                SpreadSimulation(
                    capital_usd=1000.0,
                    feasible=True,
                    net_spread_pct=0.0885,
                    net_profit_usd=88.50,
                    total_fixed_cost_usd=6.50,
                    total_trading_fee_usd=4.00,
                    total_gas_fee_usd=1.50,
                    total_slippage_usd=3.20,
                )
            ],
        ),
        stability=StabilityMetrics(
            consecutive_duration_min=5,
            decay_slope_10m=-0.001,
            bilateral_turnover_15m_usd=(80_000.0, 50_000.0),
        ),
        security=SecurityReport(chain_id="solana:mainnet", contract_address="XSTRCMint111"),
        trigger_net_spread_pct=0.0885,
        wallet_status_verified=True,
    )
    diligence = AIDiligenceResult(
        verdict="SPECULATIVE_OPPORTUNITY",
        risk_score=6,
        root_cause_category="BRIDGE_LIQUIDITY_IMBALANCE",
        recommended_max_capital_usd=1500.0,
        venue_asset_risk=VenueAssetRiskAssessment(
            risk_level="MEDIUM",
            asset_risks=["代币化股票存在美股休市脱锚风险"],
            venue_risks=["OKX 提现偶发风控审核"],
            search_findings="未检索到下架或维护公告",
        ),
        automation_complexity=AutomationComplexityAssessment(
            complexity_level="MEDIUM",
            estimated_build_effort="3-5天复用CCXT+Jupiter执行器",
            key_blockers=["需双边底仓对冲在途风险", "需接入Jito防夹子"],
        ),
        trade_scale=TradeScaleAssessment(
            estimated_single_trade_usd=1500.0,
            estimated_daily_capacity_usd=18000.0,
            scale_tier="MEDIUM_10K_100K",
            scaling_bottleneck="Raydium池子深度及代币化股票做市商补单频率",
        ),
        red_flags=["TOKENIZED_STOCK_OFF_HOURS_DEPEG"],
        verification_checklist_for_human=["确认美股盘前/盘后参考价差", "核实 OKX SPL 实时提现额度"],
    )

    wecom = format_wecom_markdown(cand, "OPPORTUNITY", diligence, env_label="验证环境")
    content = wecom["markdown"]["content"]
    assert "`" not in content
    assert len(content.encode("utf-8")) <= 4096
    assert "成本拆解" in content
    assert "$4.00" in content and "$1.50" in content and "$3.20" in content
    assert "渠道与标的风险" in content
    assert "代币化股票存在美股休市脱锚风险" in content
    assert "自动化搭建复杂度" in content
    assert "3-5天复用CCXT+Jupiter执行器" in content
    assert "潜在交易规模" in content
    assert "MEDIUM_10K_100K" in content

    feishu_str = json.dumps(format_feishu_card(cand, "OPPORTUNITY", diligence), ensure_ascii=False)
    assert "MEDIUM_10K_100K" in feishu_str
    assert "3-5天复用CCXT+Jupiter执行器" in feishu_str
    assert "$4.00" in feishu_str

    tg_html = format_telegram_html(cand, "OPPORTUNITY", diligence)
    assert "MEDIUM_10K_100K" in tg_html
    assert "3-5天复用CCXT+Jupiter执行器" in tg_html
    assert "$4.00" in tg_html


@pytest.mark.asyncio
async def test_paper_run_loop_emits_idle_heartbeat_during_supply_drought(
    tmp_path: Path,
) -> None:
    """P1: Extended empty candidate polls must emit paper_idle_heartbeat at INFO level."""
    t0 = datetime(2026, 12, 3, 3, 0, tzinfo=timezone.utc)
    clock_state = {"now": t0}
    polls = {"count": 0}

    async def fake_sleep(_sec: float) -> None:
        clock_state["now"] = clock_state["now"] + timedelta(minutes=20)

    async def empty_fetch() -> list[ExecutionCandidatePacket]:
        polls["count"] += 1
        return []

    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200))),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
    )
    sim = PaperDriftSimulator(
        settings=AppSettings(),
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        fetch_candidates_fn=empty_fetch,
        sleep_fn=fake_sleep,
        clock=lambda: clock_state["now"],
        idle_heartbeat_minutes=30.0,
    )
    sim._logger = MagicMock()

    # Run 3 iterations via max_duration_hours hook using monotonic bypass? Use _maybe_emit_idle_heartbeat
    # or run_loop for 3 cycles by raising StopAsyncIteration? Better: test _maybe_emit_idle_heartbeat via run_loop with max_polls.
    try:
        await sim.run_loop(poll_interval_s=0.1, max_polls=3)
    finally:
        await dex_quote.close()

    heartbeat_calls = [
        c for c in sim._logger.info.call_args_list if c.args and c.args[0] == "paper_idle_heartbeat"
    ]
    assert len(heartbeat_calls) >= 1


@pytest.mark.asyncio
async def test_controlled_thin_pool_oversized_replay_verifies_downsize_end_to_end(
    tmp_path: Path,
) -> None:
    """P2: Controlled thin-pool replay proves $5000 -> $1000 downsizing end-to-end into report."""
    now = datetime(2026, 12, 3, 2, 40, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    # Realistic thin-pool curve:
    # $5,000 (~4975 tokens) -> -3% loss (0.97x)
    # $2,500 (~2487 tokens) -> +0.1% (< 0.5% marginal)
    # $1,000 (~995 tokens)  -> +2.8% (>= 0.5% marginal) -> admitted at $1,000!
    def _thin_pool_dex(request: httpx.Request) -> httpx.Response:
        amt_raw = int(request.url.params["amountIn"])
        tokens = amt_raw / 1e6
        if tokens >= 4000.0:
            mult = 0.97
        elif tokens >= 2000.0:
            mult = 1.001
        else:
            mult = 1.028
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(round(amt_raw * mult))), "gasUsd": "0.5"}}},
        )

    def _legs(cap: float) -> list[ExecutionLegSpec]:
        return [
            ExecutionLegSpec(
                step=0,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="APE/USDT",
                in_asset="USDT",
                out_asset="APE",
                in_amount=cap,
                expected_out_amount=cap * 0.999,
                min_out_amount=cap * 0.99,
                fee_usd=cap * 0.001,
                estimated_seconds=2,
            ),
            ExecutionLegSpec(
                step=1,
                kind="ONCHAIN_WITHDRAW",
                venue="binance",
                chain_id="eip155:1",
                pair_or_route="binance->eip155:1",
                in_asset="APE",
                out_asset="APE",
                in_contract=APE_ADDR,
                out_contract=APE_ADDR,
                in_amount=cap * 0.999,
                expected_out_amount=cap * 0.995,
                min_out_amount=cap * 0.995,
                fee_usd=1.0,
                estimated_seconds=60,
            ),
            ExecutionLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="kyberswap",
                chain_id="eip155:1",
                pair_or_route="APE->USDT",
                in_asset="APE",
                out_asset="USDT",
                in_contract=APE_ADDR,
                out_contract=ETH_USDT,
                in_amount=cap * 0.995,
                expected_out_amount=cap * 1.03,
                min_out_amount=cap * 1.01,
                fee_usd=0.5,
                estimated_seconds=12,
            ),
        ]

    pkt = ExecutionCandidatePacket(
        candidate_id="replay-thin-1",
        ts=now,
        rank=1,
        handoff_tier="TIER_A_TRIAL_EXEC",
        actionability_score=76.0,
        score_breakdown=ScoreBreakdown(
            profit_score=22.0,
            liquidity_score=20.0,
            stability_score=14.0,
            trust_score=12.0,
            timeliness_simplicity_score=8.0,
        ),
        target_canonical_id="apecoin",
        target_symbol="APE",
        route_type="MULTI_HOP",
        path_signature="replay-ape-thin",
        path_summary="USDT->APE->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=74,
        recommended_trial_capital_usd=500.0,
        optimal_capital_usd=5000.0,
        max_viable_capital_usd=5000.0,
        raw_spread_pct=0.04,
        expected_net_spread_pct=0.03,
        expected_net_profit_usd=150.0,
        projected_arrival_spread_pct=0.025,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        ai_verdict="OPPORTUNITY",
        legs=_legs(5000.0),
        trial_legs=_legs(500.0),
    )

    settings = AppSettings()
    settings.thresholds.marginal_capacity_spread_pct = 0.005
    dex_quote = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_thin_pool_dex)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
    )
    sim = PaperDriftSimulator(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors={},
        dex_quote=dex_quote,
        sink=PaperTradeSink(tmp_path),
        capital_mode="optimal",
        mappings=[
            VenueAssetMapping(
                canonical_id="apecoin",
                venue_type="DEX",
                venue_name="uniswap",
                venue_symbol="APE",
                base_symbol="APE",
                chain_id="eip155:1",
                contract_address=APE_ADDR,
                decimals=6,
            )
        ],
        fetch_candidates_fn=lambda: _async_pkts([pkt]),
        sleep_fn=fake_sleep,
        clock=lambda: now,
    )
    try:
        recs = await sim.poll_and_simulate_once()
    finally:
        await dex_quote.close()

    assert len(recs) == 1
    assert recs[0].capital_usd == pytest.approx(1000.0)
    assert recs[0].downsized_from_usd == pytest.approx(5000.0)
    assert recs[0].realized_net_profit_usd > 0.0

    report = generate_paper_drift_report(tmp_path, hours=2.0, now_ts=now + timedelta(minutes=30), min_trades=1)
    assert report.total_trades == 1
    assert report.downsized_trades == 1
    assert report.decision_funnel == {"ADMITTED_DOWNSIZED": 1}
    assert report.cumulative_realized_profit_usd > 0.0


async def _async_pkts(items: list[ExecutionCandidatePacket]) -> list[ExecutionCandidatePacket]:
    return items
