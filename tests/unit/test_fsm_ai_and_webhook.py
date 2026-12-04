from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import respx

from arb_monitor.ai import (
    SYSTEM_PROMPT_DIRECTIVE,
    AIAnalyst,
    build_analyst_user_payload,
    map_diligence_to_verdict_label,
)
from arb_monitor.config import LLMConfig, WebhookConfig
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
from arb_monitor.notifier import (
    WebhookNotifier,
    format_feishu_card,
    format_telegram_markdown,
)
from arb_monitor.state import AnomalyFSM, AnomalyState

NOW = datetime(2026, 11, 26, 12, 0, 0, tzinfo=timezone.utc)


def _make_candidate(
    *,
    canonical_id: str = "jupiter-exchange-solana",
    symbol: str = "JUP",
    buy_venue: str = "binance",
    sell_venue: str = "raydium",
    raw_spread_pct: float = 0.28,
    trigger_net_spread_pct: float = 0.25,
    optimal_size_usd: float = 1000.0,
    max_single_profit_usd: float = 250.0,
    consecutive_duration_min: int = 5,
    decay_slope_10m: float = -0.004,
    bilateral_turnover_15m_usd: tuple[float, float] = (85_000.0, 42_000.0),
    low_sell_turnover_warning: bool = False,
    with_security: bool = True,
) -> AnomalyCandidate:
    buy_quote = CoarseQuote(
        ts=NOW,
        canonical_id=canonical_id,
        symbol=symbol,
        venue_type="CEX",
        venue_name=buy_venue,
        venue_key=buy_venue,
        chain_id=None,
        pool_or_pair=f"{symbol}/USDT",
        price_usd=1.00,
        bid_usd=0.999,
        ask_usd=1.001,
        volume_24h_usd=5_000_000.0,
        vol_15m_usd=bilateral_turnover_15m_usd[0],
        liquidity_usd=None,
        deposit_ok=True,
        withdraw_ok=True,
    )
    sell_quote = CoarseQuote(
        ts=NOW,
        canonical_id=canonical_id,
        symbol=symbol,
        venue_type="DEX",
        venue_name=sell_venue,
        venue_key=f"{sell_venue}:solana:mainnet",
        chain_id="solana:mainnet",
        pool_or_pair="JUP_SOL_POOL",
        price_usd=1.28,
        bid_usd=1.28,
        ask_usd=1.29,
        volume_24h_usd=900_000.0,
        vol_15m_usd=bilateral_turnover_15m_usd[1],
        liquidity_usd=150_000.0,
        deposit_ok=None,
        withdraw_ok=None,
    )
    raw = RawSpreadCandidate(
        ts=NOW,
        canonical_id=canonical_id,
        symbol=symbol,
        buy_quote=buy_quote,
        sell_quote=sell_quote,
        route_type="CEX_DEX",
        transfer_chain_id="solana:mainnet",
        dest_chain_id="solana:mainnet",
        raw_spread_pct=raw_spread_pct,
    )
    capacity = CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=500.0,
                feasible=True,
                q_bought=499.0,
                q_arrived=498.0,
                v_out_usd=626.0,
                gas_buy_usd=0.0,
                transfer_usd=1.0,
                gas_sell_usd=0.05,
                total_fixed_cost_usd=1.05,
                net_profit_usd=124.95,
                net_spread_pct=trigger_net_spread_pct,
            ),
            SpreadSimulation(
                capital_usd=optimal_size_usd,
                feasible=True,
                q_bought=998.0,
                q_arrived=997.0,
                v_out_usd=1251.05,
                gas_buy_usd=0.0,
                transfer_usd=1.0,
                gas_sell_usd=0.05,
                total_fixed_cost_usd=1.05,
                net_profit_usd=max_single_profit_usd,
                net_spread_pct=trigger_net_spread_pct,
            ),
        ],
        optimal_size_usd=optimal_size_usd,
        max_viable_capital_usd=2500.0,
        max_single_profit_usd=max_single_profit_usd,
        sweet_spot_label="SMALL",
    )
    stability = StabilityMetrics(
        consecutive_duration_min=consecutive_duration_min,
        decay_slope_10m=decay_slope_10m,
        bilateral_turnover_15m_usd=bilateral_turnover_15m_usd,
        low_sell_turnover_warning=low_sell_turnover_warning,
    )
    security = (
        SecurityReport(
            chain_id="solana:mainnet",
            contract_address="JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
            buy_tax=0.0,
            sell_tax=0.0,
            transfer_tax=0.0,
            transfer_fee=0.0,
            is_mintable=True,
        )
        if with_security
        else None
    )
    return AnomalyCandidate(
        raw_candidate=raw,
        capacity=capacity,
        stability=stability,
        security=security,
        trigger_net_spread_pct=trigger_net_spread_pct,
        wallet_status_verified=True,
        price_trajectory=[
            {"ts": (NOW - timedelta(minutes=2)).isoformat(), "raw_spread_pct": 0.29},
            {"ts": (NOW - timedelta(minutes=1)).isoformat(), "raw_spread_pct": 0.285},
            {"ts": NOW.isoformat(), "raw_spread_pct": raw_spread_pct},
        ],
    )


def _sample_diligence_dict(verdict: str = "SPECULATIVE_OPPORTUNITY") -> dict:
    return {
        "verdict": verdict,
        "risk_score": 4 if "OPPORTUNITY" in verdict else 9,
        "root_cause_category": (
            "BRIDGE_LIQUIDITY_IMBALANCE" if "OPPORTUNITY" in verdict else "WALLET_MAINTENANCE_OR_DELISTING"
        ),
        "recommended_max_capital_usd": 1000.0 if "OPPORTUNITY" in verdict else 0.0,
        "stability_assessment": "Gradual decay observed over 5 minutes with healthy two-sided flow.",
        "red_flags": ["MINTABLE"] if "OPPORTUNITY" in verdict else ["DEPOSIT_SUSPENDED"],
        "evidence_summary": "No CEX suspension notice found; Raydium pool shows active volume.",
        "verification_checklist_for_human": [
            "Confirm Binance SOL withdrawal queue status",
            "Verify exact Raydium quote before submitting swap",
        ],
    }


def test_fsm_10_consecutive_cycles_triggers_ai_once_until_cooldown_or_10pct_shift() -> None:
    fsm = AnomalyFSM(
        cooldown_minutes=30.0,
        uncertain_cooldown_minutes=10.0,
        spread_jump_threshold=0.10,
        resolve_after_minutes=5.0,
    )
    key = ("jupiter-exchange-solana", "binance", "raydium:solana:mainnet")

    # Cycle 1: new anomaly triggers AI
    d1 = fsm.evaluate_candidate(key, current_net_spread_pct=0.25, now_ts=NOW)
    assert d1.should_invoke_ai is True
    assert d1.state == AnomalyState.AI_PENDING
    assert d1.reason == "new_or_reopened"

    state_after = fsm.record_ai_outcome(key, "OPPORTUNITY", current_net_spread_pct=0.25, now_ts=NOW)
    assert state_after == AnomalyState.COOLDOWN

    # Cycles 2..10 (t+1m .. t+9m) at 25% spread -> suppressed in COOLDOWN
    for minute in range(1, 10):
        decision = fsm.evaluate_candidate(
            key,
            current_net_spread_pct=0.25,
            now_ts=NOW + timedelta(minutes=minute),
        )
        assert decision.should_invoke_ai is False
        assert decision.state == AnomalyState.COOLDOWN
        assert decision.reason == "in_cooldown"

    # At t+15m, +10% exact boundary jump (0.25 -> 0.35) re-triggers AI despite IEEE-754 float delta
    boundary_jump = fsm.evaluate_candidate(
        key,
        current_net_spread_pct=0.35,
        now_ts=NOW + timedelta(minutes=14),
    )
    assert boundary_jump.should_invoke_ai is True
    assert boundary_jump.reason == "spread_shift_override"

    fsm.record_ai_outcome(
        key,
        "OPPORTUNITY",
        current_net_spread_pct=0.25,
        now_ts=NOW + timedelta(minutes=14),
    )

    # At t+15m, +11% jump (0.25 -> 0.36) re-triggers AI
    jump_decision = fsm.evaluate_candidate(
        key,
        current_net_spread_pct=0.36,
        now_ts=NOW + timedelta(minutes=15),
    )
    assert jump_decision.should_invoke_ai is True
    assert jump_decision.state == AnomalyState.AI_PENDING
    assert jump_decision.reason == "spread_shift_override"

    fsm.record_ai_outcome(
        key,
        "OPPORTUNITY",
        current_net_spread_pct=0.36,
        now_ts=NOW + timedelta(minutes=15),
    )

    # At t+31m from initial (only 16m after t+15m re-alert), still in cooldown;
    # at t+46m (31m after t+15m), cooldown has expired and re-triggers AI.
    still_cooling = fsm.evaluate_candidate(
        key,
        current_net_spread_pct=0.36,
        now_ts=NOW + timedelta(minutes=31),
    )
    assert still_cooling.should_invoke_ai is False
    assert still_cooling.state == AnomalyState.COOLDOWN

    expired = fsm.evaluate_candidate(
        key,
        current_net_spread_pct=0.36,
        now_ts=NOW + timedelta(minutes=46),
    )
    assert expired.should_invoke_ai is True
    assert expired.state == AnomalyState.AI_PENDING
    assert expired.reason == "cooldown_expired"

    fsm.record_ai_outcome(
        key,
        "OPPORTUNITY",
        current_net_spread_pct=0.36,
        now_ts=NOW + timedelta(minutes=46),
    )

    # Missing for < 5m -> not resolved yet; missing for >= 5m -> marked RESOLVED
    not_yet = fsm.mark_missing_resolved(set(), now_ts=NOW + timedelta(minutes=50))
    assert not_yet == []

    resolved = fsm.mark_missing_resolved(set(), now_ts=NOW + timedelta(minutes=51))
    assert resolved == [key]
    entry = fsm.get_entry(key)
    assert entry is not None
    assert entry.state == AnomalyState.RESOLVED

    # Reappearance after RESOLVED triggers AI again
    reopened = fsm.evaluate_candidate(
        key,
        current_net_spread_pct=0.26,
        now_ts=NOW + timedelta(minutes=52),
    )
    assert reopened.should_invoke_ai is True
    assert reopened.state == AnomalyState.AI_PENDING
    assert reopened.reason == "new_or_reopened"


def test_fsm_trap_enters_cooldown_and_webhook_suppresses_trap() -> None:
    fsm = AnomalyFSM(cooldown_minutes=30.0, uncertain_cooldown_minutes=10.0)
    trap_key = ("scam-token", "mexc", "pancakeswap:eip155:56")
    uncertain_key = ("uncertain-token", "gate", "uniswap:eip155:42161")

    fsm.evaluate_candidate(trap_key, 0.40, NOW)
    assert fsm.record_ai_outcome(trap_key, "TRAP", 0.40, NOW) == AnomalyState.COOLDOWN

    # Still suppressed at t+20m (30m cooldown for TRAP)
    d_trap_20 = fsm.evaluate_candidate(trap_key, 0.40, NOW + timedelta(minutes=20))
    assert d_trap_20.should_invoke_ai is False
    assert d_trap_20.state == AnomalyState.COOLDOWN

    # Re-triggers after 30m
    d_trap_31 = fsm.evaluate_candidate(trap_key, 0.40, NOW + timedelta(minutes=31))
    assert d_trap_31.should_invoke_ai is True

    # UNCERTAIN uses 10m cooldown
    fsm.evaluate_candidate(uncertain_key, 0.24, NOW)
    assert fsm.record_ai_outcome(uncertain_key, "UNCERTAIN", 0.24, NOW) == AnomalyState.COOLDOWN
    assert fsm.evaluate_candidate(uncertain_key, 0.24, NOW + timedelta(minutes=9)).should_invoke_ai is False
    assert fsm.evaluate_candidate(uncertain_key, 0.24, NOW + timedelta(minutes=10)).should_invoke_ai is True

    notifier = WebhookNotifier(
        WebhookConfig(
            telegram_bot_token="bot-token",
            telegram_chat_id="123456",
            alert_on_traps=False,
            alert_on_uncertain=True,
        )
    )
    assert notifier.should_notify("OPPORTUNITY") is True
    assert notifier.should_notify("TRAP") is False
    assert notifier.should_notify("UNCERTAIN") is True
    assert notifier.should_notify("SKIPPED") is False


async def test_ai_analyst_validates_schema_supports_tool_call_and_falls_back_on_malformed_llm() -> None:
    assert "DO NOT restate" in SYSTEM_PROMPT_DIRECTIVE or "Do NOT restate" in SYSTEM_PROMPT_DIRECTIVE
    assert "system_verified_facts" in SYSTEM_PROMPT_DIRECTIVE
    candidate = _make_candidate()
    payload = build_analyst_user_payload(candidate)
    assert payload["system_verified_facts"]["canonical_id"] == "jupiter-exchange-solana"
    assert payload["system_verified_facts"]["trigger_net_spread_pct"] == pytest.approx(0.25)
    assert payload["system_verified_facts"]["security_risk_flags"] == ["MINTABLE"]
    assert payload["system_verified_facts"]["wallet_status_verified"] is True
    assert "ladder_simulations" not in payload
    assert "price_trajectory" not in payload
    assert "cost_breakdown" in payload

    # (a) OpenAI-compatible fenced JSON -> validates & maps OPPORTUNITY / TRAP
    opp_json = json.dumps(_sample_diligence_dict("SPECULATIVE_OPPORTUNITY"))
    trap_json = json.dumps(_sample_diligence_dict("CONFIRMED_SCAM_OR_BLOCKED"))

    with respx.mock(assert_all_called=True) as mock:
        mock.post("https://api.openai.com/v1/chat/completions").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": f"```json\n{opp_json}\n```",
                                }
                            }
                        ]
                    },
                ),
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": trap_json,
                                }
                            }
                        ]
                    },
                ),
            ]
        )
        analyst = AIAnalyst(
            LLMConfig(
                enabled=True,
                provider="openai_compatible",
                base_url="https://api.openai.com/v1",
                model="gpt-4o-mini",
                api_key="sk-test",
            )
        )
        verdict_opp, res_opp, report_opp = await analyst.analyze(candidate)
        assert verdict_opp == "OPPORTUNITY"
        assert isinstance(res_opp, AIDiligenceResult)
        assert map_diligence_to_verdict_label(res_opp) == "OPPORTUNITY"
        assert json.loads(report_opp)["verdict"] == "SPECULATIVE_OPPORTUNITY"

        verdict_trap, res_trap, _ = await analyst.analyze(candidate)
        assert verdict_trap == "TRAP"
        assert isinstance(res_trap, AIDiligenceResult)
        assert map_diligence_to_verdict_label(res_trap) == "TRAP"

    # (b) 1-round web_search tool call -> Tavily mock -> final AIDiligenceResult
    with respx.mock(assert_all_called=True) as mock:
        llm_route = mock.post("https://api.openai.com/v1/chat/completions").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": None,
                                    "tool_calls": [
                                        {
                                            "id": "call_1",
                                            "type": "function",
                                            "function": {
                                                "name": "web_search",
                                                "arguments": json.dumps({"query": "Binance JUP withdrawal suspended"}),
                                            },
                                        }
                                    ],
                                }
                            }
                        ]
                    },
                ),
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "role": "assistant",
                                    "content": opp_json,
                                }
                            }
                        ]
                    },
                ),
            ]
        )
        tavily_route = mock.post("https://api.tavily.com/search").mock(
            return_value=httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "title": "No maintenance on JUP",
                            "url": "https://example.com/status",
                            "content": "JUP withdrawals on Solana normal.",
                        }
                    ]
                },
            )
        )
        analyst_with_search = AIAnalyst(
            LLMConfig(
                enabled=True,
                provider="openai_compatible",
                base_url="https://api.openai.com/v1",
                model="gpt-4o-mini",
                api_key="sk-test",
                search_api_key="tvly-test",
            )
        )
        verdict, res, _ = await analyst_with_search.analyze(candidate)
        assert verdict == "OPPORTUNITY"
        assert res is not None
        assert llm_route.call_count == 2
        assert tavily_route.call_count == 1

    # (c) Anthropic /messages valid JSON response
    with respx.mock(assert_all_called=True) as mock:
        mock.post("https://api.anthropic.com/v1/messages").mock(
            return_value=httpx.Response(
                200,
                json={
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": f"```json\n{opp_json}\n```"}],
                },
            )
        )
        anthropic_analyst = AIAnalyst(
            LLMConfig(
                enabled=True,
                provider="anthropic",
                base_url="https://api.anthropic.com/v1",
                model="claude-3-5-sonnet-latest",
                api_key="ant-test",
            )
        )
        verdict_a, res_a, _ = await anthropic_analyst.analyze(candidate)
        assert verdict_a == "OPPORTUNITY"
        assert isinstance(res_a, AIDiligenceResult)

    # (d) Malformed JSON and HTTP 500 safely return UNCERTAIN without raising
    with respx.mock(assert_all_called=True) as mock:
        mock.post("https://api.openai.com/v1/chat/completions").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={"choices": [{"message": {"role": "assistant", "content": "{bad"}}]},
                ),
                httpx.Response(500, text="Internal Server Error"),
            ]
        )
        analyst = AIAnalyst(
            LLMConfig(
                enabled=True,
                provider="openai_compatible",
                base_url="https://api.openai.com/v1",
                model="gpt-4o-mini",
                api_key="sk-test",
            )
        )
        v_bad, r_bad, json_bad = await analyst.analyze(candidate)
        assert v_bad == "UNCERTAIN"
        assert r_bad is None
        assert json.loads(json_bad)["source"] == "ai_fallback"

        v_500, r_500, json_500 = await analyst.analyze(candidate)
        assert v_500 == "UNCERTAIN"
        assert r_500 is None
        assert json.loads(json_500)["source"] == "ai_fallback"

    # (e) Disabled LLM or missing remote API key safely falls back; local keyless endpoint proceeds
    disabled_analyst = AIAnalyst(LLMConfig(enabled=False, api_key="sk-test"))
    v_dis, r_dis, json_dis = await disabled_analyst.analyze(candidate)
    assert v_dis == "UNCERTAIN" and r_dis is None
    assert json.loads(json_dis)["error"] == "llm_disabled"

    no_key_analyst = AIAnalyst(LLMConfig(enabled=True, base_url="https://api.openai.com/v1", api_key=None))
    v_nokey, r_nokey, json_nokey = await no_key_analyst.analyze(candidate)
    assert v_nokey == "UNCERTAIN" and r_nokey is None
    assert json.loads(json_nokey)["error"] == "missing_api_key"

    with respx.mock(assert_all_called=True) as mock:
        mock.post("http://localhost:11434/v1/chat/completions").mock(
            return_value=httpx.Response(
                200,
                json={"choices": [{"message": {"role": "assistant", "content": opp_json}}]},
            )
        )
        local_analyst = AIAnalyst(
            LLMConfig(
                enabled=True,
                provider="openai_compatible",
                base_url="http://localhost:11434/v1",
                model="llama3.1",
                api_key=None,
            )
        )
        v_local, r_local, _ = await local_analyst.analyze(candidate)
        assert v_local == "OPPORTUNITY"
        assert r_local is not None


async def test_webhook_formats_telegram_and_feishu_cards_and_posts() -> None:
    candidate = _make_candidate(low_sell_turnover_warning=True)
    diligence = AIDiligenceResult.model_validate(_sample_diligence_dict("HIGH_CONFIDENCE_OPPORTUNITY"))

    tg_text = format_telegram_markdown(candidate, "OPPORTUNITY", diligence)
    assert "JUP" in tg_text
    assert "binance" in tg_text and "raydium" in tg_text
    assert "25.00%" in tg_text
    assert "$1,000" in tg_text or "1000" in tg_text
    assert "250" in tg_text
    assert "5 min" in tg_text or "5m" in tg_text
    assert "LOW_SELL_TURNOVER_WARNING" in tg_text
    assert "MINTABLE" in tg_text
    assert "HIGH_CONFIDENCE_OPPORTUNITY" in tg_text
    assert "Confirm Binance SOL withdrawal queue status" in tg_text

    tg_uncertain = format_telegram_markdown(candidate, "UNCERTAIN", None)
    assert "[UNCERTAIN — Manual Review Required]" in tg_uncertain

    feishu_card = format_feishu_card(candidate, "OPPORTUNITY", diligence)
    assert feishu_card["msg_type"] == "interactive"
    card_str = json.dumps(feishu_card)
    assert "JUP" in card_str
    assert "25.00%" in card_str
    assert "HIGH_CONFIDENCE_OPPORTUNITY" in card_str

    notifier = WebhookNotifier(
        WebhookConfig(
            telegram_bot_token="123:abc",
            telegram_chat_id="-100999",
            feishu_webhook_url="https://open.feishu.cn/open-apis/bot/v2/hook/test-hook",
        )
    )

    with respx.mock(assert_all_called=True) as mock:
        tg_route = mock.post("https://api.telegram.org/bot123:abc/sendMessage").mock(
            return_value=httpx.Response(200, json={"ok": True})
        )
        fs_route = mock.post("https://open.feishu.cn/open-apis/bot/v2/hook/test-hook").mock(
            return_value=httpx.Response(200, json={"code": 0})
        )
        results = await notifier.dispatch(candidate, "OPPORTUNITY", diligence)
        assert results == [True, True]
        assert tg_route.call_count == 1
        assert fs_route.call_count == 1

    # Suppressed TRAP returns [] and sends no HTTP requests
    trap_results = await notifier.dispatch(candidate, "TRAP", diligence)
    assert trap_results == []

    # Partial failure returns [False, True] gracefully without raising
    with respx.mock(assert_all_called=True) as mock:
        mock.post("https://api.telegram.org/bot123:abc/sendMessage").mock(
            return_value=httpx.Response(502, text="Bad Gateway")
        )
        mock.post("https://open.feishu.cn/open-apis/bot/v2/hook/test-hook").mock(
            return_value=httpx.Response(200, json={"code": 0})
        )
        partial = await notifier.dispatch(candidate, "UNCERTAIN", None)
        assert partial == [False, True]


async def test_webhook_adapts_card_for_wecom_robot_and_rejects_error_envelope() -> None:
    """A WeCom robot hook must receive markdown, and errcode!=0 must not count as sent."""
    candidate = _make_candidate()
    diligence = AIDiligenceResult.model_validate(_sample_diligence_dict("HIGH_CONFIDENCE_OPPORTUNITY"))
    wecom_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test-key"
    notifier = WebhookNotifier(WebhookConfig(feishu_webhook_url=wecom_url))

    captured: list[dict] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

    with respx.mock(assert_all_called=True) as mock:
        mock.post(wecom_url).mock(side_effect=_capture)
        results = await notifier.dispatch(candidate, "OPPORTUNITY", diligence)

    assert results == [True]
    assert captured[0]["msgtype"] == "markdown"
    assert "msg_type" not in captured[0]
    assert "JUP" in captured[0]["markdown"]["content"]
    assert "`" not in captured[0]["markdown"]["content"]

    with respx.mock(assert_all_called=True) as mock:
        mock.post(wecom_url).mock(
            return_value=httpx.Response(200, json={"errcode": 40008, "errmsg": "invalid message type"})
        )
        assert await notifier.dispatch(candidate, "OPPORTUNITY", diligence) == [False]


async def test_wecom_webhook_field_sends_markdown_once_when_urls_collide() -> None:
    """A dedicated wecom_webhook_url posts WeCom markdown and never double-sends."""
    candidate = _make_candidate()
    diligence = AIDiligenceResult.model_validate(_sample_diligence_dict("HIGH_CONFIDENCE_OPPORTUNITY"))
    wecom_url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=dedicated"
    notifier = WebhookNotifier(
        WebhookConfig(feishu_webhook_url=wecom_url, wecom_webhook_url=wecom_url)
    )

    captured: list[dict] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

    with respx.mock(assert_all_called=True) as mock:
        mock.post(wecom_url).mock(side_effect=_capture)
        results = await notifier.dispatch(candidate, "OPPORTUNITY", diligence)

    assert results == [True]
    assert len(captured) == 1
    assert captured[0]["msgtype"] == "markdown"
    # Transport sniffing must not re-convert an already-converted payload; an empty
    # body is rejected by WeCom with errcode 44004.
    assert captured[0]["markdown"]["content"].strip()


def test_analyst_payload_omits_verbose_ladder_and_includes_cost_breakdown() -> None:
    candidate = _make_candidate()
    candidate.capacity.simulations[1] = candidate.capacity.simulations[1].model_copy(
        update={
            "total_trading_fee_usd": 4.20,
            "total_gas_fee_usd": 1.85,
            "total_slippage_usd": 3.10,
        }
    )
    payload = build_analyst_user_payload(candidate)
    assert "ladder_simulations" not in payload
    assert "price_trajectory" not in payload
    assert "ladder_simulations" not in payload.get("system_verified_facts", {})
    assert payload["cost_breakdown"]["trading_fee_usd"] == pytest.approx(4.20)
    assert payload["cost_breakdown"]["gas_fee_usd"] == pytest.approx(1.85)
    assert payload["cost_breakdown"]["slippage_usd"] == pytest.approx(3.10)
    assert payload["cost_breakdown"]["total_cost_usd"] == pytest.approx(9.15)


def test_ai_diligence_result_validates_three_focus_modules_and_legacy_defaults() -> None:
    from arb_monitor.models.alert import (
        AutomationComplexityAssessment,
        TradeScaleAssessment,
        VenueAssetRiskAssessment,
    )

    v2 = AIDiligenceResult(
        verdict="SPECULATIVE_OPPORTUNITY",
        risk_score=5,
        root_cause_category="BRIDGE_LIQUIDITY_IMBALANCE",
        recommended_max_capital_usd=2500.0,
        venue_asset_risk=VenueAssetRiskAssessment(
            risk_level="MEDIUM",
            asset_risks=["Tokenized stock issuer redemption window lag"],
            venue_risks=["Hybrid-DEX withdrawal queue during volatility"],
            search_findings="未检索到异常公告",
        ),
        automation_complexity=AutomationComplexityAssessment(
            complexity_level="HIGH",
            estimated_build_effort="1-2周需接入非标Hybrid-DEX签名与MEV防护",
            key_blockers=["Custom EIP-712 signing", "Jito bundle integration"],
        ),
        trade_scale=TradeScaleAssessment(
            estimated_single_trade_usd=2500.0,
            estimated_daily_capacity_usd=25000.0,
            scale_tier="MEDIUM_10K_100K",
            scaling_bottleneck="DEX pool depth ($150k) and CEX hourly withdrawal cap",
        ),
    )
    assert v2.stability_assessment == ""
    assert v2.evidence_summary == ""
    assert v2.venue_asset_risk is not None and v2.venue_asset_risk.risk_level == "MEDIUM"
    assert v2.automation_complexity is not None and v2.automation_complexity.complexity_level == "HIGH"
    assert v2.trade_scale is not None and v2.trade_scale.scale_tier == "MEDIUM_10K_100K"

    # Legacy JSON without the 3 new modules still validates cleanly
    legacy = AIDiligenceResult.model_validate(_sample_diligence_dict("HIGH_CONFIDENCE_OPPORTUNITY"))
    assert legacy.venue_asset_risk is None
    assert legacy.automation_complexity is None
    assert legacy.trade_scale is None


def test_system_prompt_explicitly_forbids_restating_system_verified_facts() -> None:
    lower = SYSTEM_PROMPT_DIRECTIVE.lower()
    assert "do not restate" in lower or "never restate" in lower
    assert "system_verified_facts" in SYSTEM_PROMPT_DIRECTIVE
    assert "venue_asset_risk" in SYSTEM_PROMPT_DIRECTIVE
    assert "automation_complexity" in SYSTEM_PROMPT_DIRECTIVE
    assert "trade_scale" in SYSTEM_PROMPT_DIRECTIVE
