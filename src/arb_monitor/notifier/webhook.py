"""Telegram and Feishu webhook formatting and async alert dispatch."""

from __future__ import annotations

import html
import ssl
from typing import Any
from urllib.parse import urlsplit

import httpx
import structlog

from arb_monitor.config import WebhookConfig
from arb_monitor.models import AIDiligenceResult, AnomalyCandidate, ExecutionCandidatePacket
from arb_monitor.ops.health import HealthAlertEvent

_SHARED_SSL_CONTEXT: ssl.SSLContext | None = None

_WECOM_ROBOT_HOST = "qyapi.weixin.qq.com"


def is_wecom_robot_url(url: str) -> bool:
    """Return True when ``url`` is a WeCom (企业微信) group-robot hook, not a Feishu hook.

    A WeCom robot lives at ``https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=...``
    and accepts a completely different envelope than Feishu's
    ``https://open.feishu.cn/open-apis/bot/v2/hook/...``. Pasting the WeCom URL into
    the Feishu slot silently produced errcode 40008 on every alert while the HTTP call
    still returned 200 (observed 2026-12-02), so the transport sniffs the host.
    """
    try:
        parsed = urlsplit(url)
    except ValueError:
        return False
    return (
        parsed.hostname == _WECOM_ROBOT_HOST
        and "/cgi-bin/webhook/send" in parsed.path
    )


def card_to_wecom_markdown(payload: dict[str, Any]) -> dict[str, Any]:
    """Re-encode a Feishu interactive card as a WeCom robot markdown message.

    Idempotent: an already-converted WeCom payload is returned unchanged, so the
    transport-level host sniffing cannot blank out a payload that was built by
    ``format_wecom_markdown`` (an empty body is answered with errcode 44004).
    """
    if payload.get("msgtype") == "markdown":
        return payload
    card = payload.get("card")
    card = card if isinstance(card, dict) else {}
    header = card.get("header")
    header = header if isinstance(header, dict) else {}
    title_obj = header.get("title")
    title_obj = title_obj if isinstance(title_obj, dict) else {}
    title = str(title_obj.get("content", "")).strip()

    body_lines: list[str] = []
    for element in card.get("elements") or []:
        if not isinstance(element, dict):
            continue
        content = element.get("content")
        if isinstance(content, str) and content.strip():
            body_lines.append(content.strip())
    body = "\n".join(body_lines)
    # WeCom markdown has no inline code spans and no task-list markers.
    body = body.replace("`", "").replace("- [ ] ", "- ")
    content = f"**{title}**\n{body}" if title else body
    return {"msgtype": "markdown", "markdown": {"content": content}}


def _format_price_usd(price: float) -> str:
    if price <= 0.0:
        return "$0"
    if price >= 100.0:
        return f"${price:,.2f}"
    if price >= 1.0:
        return f"${price:,.4f}".rstrip("0").rstrip(".")
    return f"${price:.6f}".rstrip("0").rstrip(".")


def _describe_decay_trend(slope_10m: float) -> str:
    if slope_10m <= -0.01:
        return "价差快速收口"
    if slope_10m <= -0.002:
        return "价差温和收口"
    if slope_10m >= 0.005:
        return "价差仍在扩大"
    return "价差相对稳定"


def _truncate_utf8(text: str, max_bytes: int = 3950) -> str:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    suffix = "\n> <font color=\"comment\">（内容过长已截断）</font>"
    budget = max_bytes - len(suffix.encode("utf-8"))
    trimmed = encoded[: max(0, budget)].decode("utf-8", errors="ignore").rstrip()
    return trimmed + suffix


def _extract_alert_cost_breakdown(
    candidate: AnomalyCandidate,
    packet: ExecutionCandidatePacket | None = None,
) -> dict[str, float]:
    """Return 3-part USD cost totals from optimal simulation or packet/candidate legs."""
    cap = candidate.capacity
    best_sim = None
    for sim in cap.simulations:
        if sim.feasible and abs(sim.capital_usd - cap.optimal_size_usd) <= 1e-6:
            best_sim = sim
            break
    if best_sim is None:
        feasible_sims = [s for s in cap.simulations if s.feasible]
        if feasible_sims:
            best_sim = max(feasible_sims, key=lambda s: s.net_profit_usd)

    trading_fee = float(best_sim.total_trading_fee_usd) if best_sim is not None else 0.0
    gas_fee = float(best_sim.total_gas_fee_usd) if best_sim is not None else 0.0
    slippage = float(best_sim.total_slippage_usd) if best_sim is not None else 0.0

    legs = (packet.legs if (packet is not None and packet.legs) else None) or candidate.multihop_legs
    if (trading_fee + gas_fee + slippage) <= 0.0 and legs:
        trading_fee = sum(float(leg.trading_fee_usd) for leg in legs)
        gas_fee = sum(float(leg.gas_fee_usd) for leg in legs)
        slippage = sum(float(leg.estimated_slippage_usd) for leg in legs)

    if (trading_fee + gas_fee + slippage) <= 0.0 and best_sim is not None and best_sim.total_fixed_cost_usd > 0.0:
        gas_fee = float(best_sim.total_fixed_cost_usd)

    return {
        "trading_fee_usd": trading_fee,
        "gas_fee_usd": gas_fee,
        "slippage_usd": slippage,
        "total_cost_usd": trading_fee + gas_fee + slippage,
    }


def format_wecom_markdown(
    candidate: AnomalyCandidate,
    ai_verdict: str,
    diligence: AIDiligenceResult | None,
    *,
    packet: ExecutionCandidatePacket | None = None,
    env_label: str | None = None,
) -> dict[str, Any]:
    """Format a decision-first Chinese 3-color WeCom group-robot markdown card (no backticks)."""
    raw = candidate.raw_candidate
    cap = candidate.capacity
    stab = candidate.stability
    sec = candidate.security

    env_prefix = f"[{env_label.strip()}] " if env_label and env_label.strip() else ""
    net_pct = candidate.trigger_net_spread_pct * 100.0
    raw_pct = raw.raw_spread_pct * 100.0

    if ai_verdict == "OPPORTUNITY":
        badge, verdict_cn, color = "🟢", "套利机会", "info"
        action_hint = "AI 判定可关注"
    elif ai_verdict == "TRAP":
        badge, verdict_cn, color = "🔴", "高危陷阱（勿操作）", "warning"
        action_hint = "AI 判定为陷阱，禁止入场"
    else:
        badge, verdict_cn, color = "🟡", "待人工复核", "warning"
        action_hint = "AI 存疑或未完成审计，需人工核实"

    tier_text = ""
    if packet is not None:
        tier_short = (
            "TIER_A 试单档"
            if packet.handoff_tier == "TIER_A_TRIAL_EXEC"
            else ("TIER_B 审计档" if packet.handoff_tier == "TIER_B_AI_AUDIT_FIRST" else packet.handoff_tier)
        )
        tier_text = f" · {tier_short}（{packet.actionability_score:.1f}分）· 建议试单 ${packet.recommended_trial_capital_usd:,.0f}"

    buy_px = raw.buy_quote.ask_usd or raw.buy_quote.price_usd
    sell_px = raw.sell_quote.bid_usd or raw.sell_quote.price_usd
    buy_label = f"{raw.buy_quote.venue_name} ({_format_price_usd(buy_px)})"
    sell_label = f"{raw.sell_quote.venue_name} ({_format_price_usd(sell_px)})"
    route_desc = packet.path_summary if (packet is not None and packet.path_summary) else f"{buy_label} -> {sell_label}"
    duration_text = (
        f"｜预计总耗时 **{packet.estimated_total_duration_s} 秒**"
        if (packet is not None and packet.estimated_total_duration_s > 0)
        else ""
    )

    buy_vol, sell_vol = stab.bilateral_turnover_15m_usd
    turnover_warn = ' <font color="warning">（卖侧成交偏低）</font>' if stab.low_sell_turnover_warning else ""
    wallet_text = (
        '<font color="info">充提状态已验证</font>'
        if candidate.wallet_status_verified
        else '<font color="warning">充提状态未验证（需人工核实）</font>'
    )

    if sec is None:
        sec_text = '<font color="comment">GoPlus 未返回</font>'
    else:
        flags = "、".join(sec.risk_flags) if sec.risk_flags else "无高危风险"
        sec_color = "warning" if sec.risk_flags else "info"
        sec_text = (
            f'<font color="{sec_color}">{flags}</font>'
            f"（买税 {sec.buy_tax * 100:.1f}% / 卖税 {sec.sell_tax * 100:.1f}% / 转账税 {sec.effective_transfer_tax * 100:.1f}%）"
        )

    costs = _extract_alert_cost_breakdown(candidate, packet=packet)
    cost_line = (
        f"- **成本拆解**：手续费 ${costs['trading_fee_usd']:.2f} / "
        f"Gas ${costs['gas_fee_usd']:.2f} / 滑点 ${costs['slippage_usd']:.2f}"
        f"（合计 ${costs['total_cost_usd']:.2f}）"
        if costs["total_cost_usd"] > 0.0
        else None
    )

    lines = [
        f"### {badge} {env_prefix}{verdict_cn}｜{raw.symbol} 净价差 +{net_pct:.2f}%",
        f'> **动作建议**：<font color="{color}">{action_hint}{tier_text}</font>',
        "",
        "**一、交易路径与收益**",
        f"- **买卖参考**：{buy_label} 买入 -> {sell_label} 卖出",
        f"- **完整路径**：{route_desc}",
        f"- **路由类型**：{raw.route_type}{duration_text}",
        f"- **最优规模**：**${cap.optimal_size_usd:,.0f}**｜预计单笔净利 **+${cap.max_single_profit_usd:,.2f}**（毛价差 {raw_pct:.2f}%）",
    ]
    if cost_line is not None:
        lines.append(cost_line)
    lines.extend(
        [
            "",
            "**二、稳定性与安全**",
            f"- **持续性**：已连续出现 **{stab.consecutive_duration_min} 分钟**（{_describe_decay_trend(stab.decay_slope_10m)}，10m斜率 {stab.decay_slope_10m:+.4f}）",
            f"- **15m 成交额**：买侧 ${buy_vol:,.0f} / 卖侧 ${sell_vol:,.0f}{turnover_warn}",
            f"- **通道与合约**：{wallet_text}｜{sec_text}",
            "",
        ]
    )

    if diligence is None:
        lines.extend(
            [
                "**三、AI 尽调与人工核查清单**",
                '- **AI 结论**：<font color="warning">本次未返回自动尽调结果，请人工核实充提通道与盘口深度</font>',
                "- 1. 核对买方交易所提币与卖方交易所充值是否正常开放",
                "- 2. 查看实时盘口深度与近 15 分钟真实成交",
            ]
        )
    else:
        red_flags = "、".join(diligence.red_flags) if diligence.red_flags else "无"
        lines.append(f"**三、AI 尽调（风险 {diligence.risk_score}/10）与人工核查清单**")
        if diligence.venue_asset_risk is not None:
            vr = diligence.venue_asset_risk
            risk_items = "；".join([*vr.asset_risks, *vr.venue_risks]) or "无显著结构风险"
            search_note = f"｜检索：{vr.search_findings}" if vr.search_findings else ""
            lines.append(
                f"- **渠道与标的风险（{vr.risk_level}）**：{risk_items}{search_note}"
            )
        if diligence.automation_complexity is not None:
            ac = diligence.automation_complexity
            blockers = "；".join(ac.key_blockers) if ac.key_blockers else "无主要卡点"
            effort = f"{ac.estimated_build_effort}｜" if ac.estimated_build_effort else ""
            lines.append(
                f"- **自动化搭建复杂度（{ac.complexity_level}）**：{effort}卡点：{blockers}"
            )
        if diligence.trade_scale is not None:
            ts = diligence.trade_scale
            bottleneck = f"｜瓶颈：{ts.scaling_bottleneck}" if ts.scaling_bottleneck else ""
            lines.append(
                f"- **潜在交易规模（{ts.scale_tier}）**：单笔上限 ${ts.estimated_single_trade_usd:,.0f}｜"
                f"日潜在 ${ts.estimated_daily_capacity_usd:,.0f}{bottleneck}"
            )
        if diligence.falsification_matrix is not None:
            fm = diligence.falsification_matrix
            lines.append(
                f"- **五维证伪**：U1单位={fm.U1_unit_parity.status} / U2通路={fm.U2_settlement_path.status} / "
                f"U3流动性={fm.U3_liquidity_reality.status} / U4路径={fm.U4_route_dominance.status} / U5事件={fm.U5_offchain_events.status}"
            )
        if diligence.evidence_summary:
            lines.append(f"- **核心判断**：{diligence.evidence_summary}")
        lines.append(
            f"- **归因 / 风险项**：{diligence.root_cause_category}｜建议上限 ${diligence.recommended_max_capital_usd:,.0f}｜红旗：{red_flags}"
        )
        checklist = diligence.verification_checklist_for_human or ["提交前再次核实双边充提与滑点"]
        for idx, item in enumerate(checklist[:5], start=1):
            lines.append(f"- {idx}. {item}")

    content = _truncate_utf8("\n".join(lines).replace("`", ""))
    return {"msgtype": "markdown", "markdown": {"content": content}}


def _failure_reason(response: httpx.Response) -> str | None:
    """Return a non-empty reason when a 2xx body still reports a delivery failure.

    WeCom and Feishu both answer HTTP 200 with an error envelope (``errcode`` /
    ``code``), and Telegram answers 200 with ``{"ok": false}``. Treating the status
    line alone as success produced false-positive "alerts delivered" counts.
    """
    try:
        body = response.json()
    except Exception:
        return None
    if not isinstance(body, dict):
        return None
    if body.get("ok") is False:
        return f"ok=false: {body.get('description') or body.get('error_code') or 'unknown'}"
    for key in ("errcode", "code", "StatusCode", "status_code"):
        if key not in body:
            continue
        try:
            code = int(body[key])
        except (TypeError, ValueError):
            continue
        if code != 0:
            message = body.get("errmsg") or body.get("msg") or body.get("StatusMessage") or ""
            return f"{key}={code} {message}".strip()
    return None


def _get_shared_ssl_context() -> ssl.SSLContext:
    global _SHARED_SSL_CONTEXT
    if _SHARED_SSL_CONTEXT is None:
        _SHARED_SSL_CONTEXT = httpx.create_ssl_context()
    return _SHARED_SSL_CONTEXT


def _build_card_sections(
    candidate: AnomalyCandidate,
    ai_verdict: str,
    diligence: AIDiligenceResult | None,
) -> dict[str, Any]:
    """Assemble shared quantitative and AI fields for Telegram and Feishu cards."""
    raw = candidate.raw_candidate
    cap = candidate.capacity
    stab = candidate.stability
    sec = candidate.security

    buy_vol, sell_vol = stab.bilateral_turnover_15m_usd
    turnover_badge = " [LOW_SELL_TURNOVER_WARNING]" if stab.low_sell_turnover_warning else ""
    wallet_badge = " `UNVERIFIED_WALLET_STATUS`" if not candidate.wallet_status_verified else ""

    if sec is None:
        goplus_summary = "UNAVAILABLE"
    else:
        flags = ", ".join(sec.risk_flags) if sec.risk_flags else "NONE"
        goplus_summary = (
            f"{flags} (buy={sec.buy_tax * 100:.1f}%, "
            f"sell={sec.sell_tax * 100:.1f}%, "
            f"transfer={sec.effective_transfer_tax * 100:.1f}%)"
        )

    if diligence is None:
        ai_header = "[UNCERTAIN — Manual Review Required]"
        ai_lines = [
            f"- AI Verdict: `{ai_verdict}` {ai_header}",
            "- Evidence: Automated AI due diligence unavailable; inspect venue wallets and pool depth manually.",
        ]
        checklist = [
            "Verify buy-venue withdrawal and sell-venue deposit status",
            "Inspect live orderbook depth and recent 15m trades",
        ]
    else:
        red_flags = ", ".join(diligence.red_flags) if diligence.red_flags else "None"
        ai_lines = [
            f"- AI Verdict: `{ai_verdict}` / `{diligence.verdict}` (Risk Score: {diligence.risk_score}/10)",
            f"- Root Cause: `{diligence.root_cause_category}` | Rec. Max Capital: ${diligence.recommended_max_capital_usd:,.0f}",
            f"- Red Flags: {red_flags}",
        ]
        if diligence.venue_asset_risk is not None:
            vr = diligence.venue_asset_risk
            risks = "; ".join([*vr.asset_risks, *vr.venue_risks]) or "None"
            ai_lines.append(
                f"- Venue/Asset Risk ({vr.risk_level}): {risks}"
                + (f" | Search: {vr.search_findings}" if vr.search_findings else "")
            )
        if diligence.automation_complexity is not None:
            ac = diligence.automation_complexity
            blockers = "; ".join(ac.key_blockers) if ac.key_blockers else "None"
            ai_lines.append(
                f"- Automation Complexity ({ac.complexity_level}): {ac.estimated_build_effort} | Blockers: {blockers}"
            )
        if diligence.trade_scale is not None:
            ts = diligence.trade_scale
            ai_lines.append(
                f"- Trade Scale ({ts.scale_tier}): Single ${ts.estimated_single_trade_usd:,.0f} | "
                f"Daily ${ts.estimated_daily_capacity_usd:,.0f} | Bottleneck: {ts.scaling_bottleneck}"
            )
        if diligence.evidence_summary:
            ai_lines.append(f"- Evidence: {diligence.evidence_summary}")
        checklist = diligence.verification_checklist_for_human or [
            "Confirm deposit/withdraw routes before execution"
        ]

    title = (
        f"[{ai_verdict}] {raw.symbol} ({raw.buy_quote.venue_name} -> {raw.sell_quote.venue_name}) "
        f"+{candidate.trigger_net_spread_pct * 100:.2f}% Net"
    )
    costs = _extract_alert_cost_breakdown(candidate)
    quant_lines = [
        f"- Asset: `{raw.symbol}` (`{raw.canonical_id}`) | Route: `{raw.buy_quote.venue_name} -> {raw.sell_quote.venue_name}` ({raw.route_type}){wallet_badge}",
        f"- Net Spread: **{candidate.trigger_net_spread_pct * 100:.2f}%** (Raw: {raw.raw_spread_pct * 100:.2f}%)",
        f"- Optimal Size: **${cap.optimal_size_usd:,.0f}** ({cap.sweet_spot_label}) | Max Profit: **${cap.max_single_profit_usd:,.2f}**",
    ]
    if costs["total_cost_usd"] > 0.0:
        quant_lines.append(
            f"- Cost Breakdown: Fees ${costs['trading_fee_usd']:.2f} | Gas ${costs['gas_fee_usd']:.2f} | "
            f"Slippage ${costs['slippage_usd']:.2f} (Total ${costs['total_cost_usd']:.2f})"
        )
    quant_lines.extend(
        [
            f"- Stability (60m): {stab.consecutive_duration_min} min | 10m Decay Slope: {stab.decay_slope_10m:+.4f}",
            f"- 15m Turnover: Buy ${buy_vol:,.0f} / Sell ${sell_vol:,.0f}{turnover_badge}",
            f"- GoPlus Security: {goplus_summary}",
        ]
    )
    return {
        "title": title,
        "quant_lines": quant_lines,
        "ai_lines": ai_lines,
        "checklist": checklist,
        "goplus_summary": goplus_summary,
    }


def format_telegram_html(
    candidate: AnomalyCandidate,
    ai_verdict: str,
    diligence: AIDiligenceResult | None,
) -> str:
    """Format an HTML-escaped Telegram alert card immune to Markdown entity errors."""
    esc = lambda value: html.escape(str(value), quote=False)
    raw = candidate.raw_candidate
    cap = candidate.capacity
    stab = candidate.stability
    sec = candidate.security

    buy_vol, sell_vol = stab.bilateral_turnover_15m_usd
    turnover_badge = " [<code>LOW_SELL_TURNOVER_WARNING</code>]" if stab.low_sell_turnover_warning else ""
    wallet_badge = " [<code>UNVERIFIED_WALLET_STATUS</code>]" if not candidate.wallet_status_verified else ""

    if sec is None:
        goplus_summary = "UNAVAILABLE"
    else:
        flags = ", ".join(sec.risk_flags) if sec.risk_flags else "NONE"
        goplus_summary = (
            f"{flags} (buy={sec.buy_tax * 100:.1f}%, "
            f"sell={sec.sell_tax * 100:.1f}%, "
            f"transfer={sec.effective_transfer_tax * 100:.1f}%)"
        )

    title = (
        f"[{ai_verdict}] {raw.symbol} ({raw.buy_quote.venue_name} -> {raw.sell_quote.venue_name}) "
        f"+{candidate.trigger_net_spread_pct * 100:.2f}% Net"
    )
    costs = _extract_alert_cost_breakdown(candidate)
    lines = [
        f"<b>{esc(title)}</b>",
        "",
        (
            f"- Asset: <code>{esc(raw.symbol)}</code> (<code>{esc(raw.canonical_id)}</code>) | "
            f"Route: <code>{esc(raw.buy_quote.venue_name)} -&gt; {esc(raw.sell_quote.venue_name)}</code> "
            f"({esc(raw.route_type)}){wallet_badge}"
        ),
        f"- Net Spread: <b>{candidate.trigger_net_spread_pct * 100:.2f}%</b> (Raw: {raw.raw_spread_pct * 100:.2f}%)",
        f"- Optimal Size: <b>${cap.optimal_size_usd:,.0f}</b> ({esc(cap.sweet_spot_label)}) | Max Profit: <b>${cap.max_single_profit_usd:,.2f}</b>",
    ]
    if costs["total_cost_usd"] > 0.0:
        lines.append(
            f"- Cost Breakdown: Fees ${costs['trading_fee_usd']:.2f} | Gas ${costs['gas_fee_usd']:.2f} | "
            f"Slippage ${costs['slippage_usd']:.2f} (Total ${costs['total_cost_usd']:.2f})"
        )
    lines.extend(
        [
            f"- Stability (60m): {stab.consecutive_duration_min} min | 10m Decay Slope: {stab.decay_slope_10m:+.4f}",
            f"- 15m Turnover: Buy ${buy_vol:,.0f} / Sell ${sell_vol:,.0f}{turnover_badge}",
            f"- GoPlus Security: {esc(goplus_summary)}",
        ]
    )

    if diligence is None:
        lines.extend(
            [
                f"- AI Verdict: <code>{esc(ai_verdict)}</code> [UNCERTAIN — Manual Review Required]",
                "- Evidence: Automated AI due diligence unavailable; inspect venue wallets and pool depth manually.",
            ]
        )
        checklist = [
            "Verify buy-venue withdrawal and sell-venue deposit status",
            "Inspect live orderbook depth and recent 15m trades",
        ]
    else:
        red_flags = ", ".join(diligence.red_flags) if diligence.red_flags else "None"
        lines.extend(
            [
                f"- AI Verdict: <code>{esc(ai_verdict)}</code> / <code>{esc(diligence.verdict)}</code> (Risk Score: {diligence.risk_score}/10)",
                f"- Root Cause: <code>{esc(diligence.root_cause_category)}</code> | Rec. Max Capital: ${diligence.recommended_max_capital_usd:,.0f}",
                f"- Red Flags: {esc(red_flags)}",
            ]
        )
        if diligence.venue_asset_risk is not None:
            vr = diligence.venue_asset_risk
            risks = "; ".join([*vr.asset_risks, *vr.venue_risks]) or "None"
            search_part = f" | Search: {esc(vr.search_findings)}" if vr.search_findings else ""
            lines.append(f"- Venue/Asset Risk (<code>{esc(vr.risk_level)}</code>): {esc(risks)}{search_part}")
        if diligence.automation_complexity is not None:
            ac = diligence.automation_complexity
            blockers = "; ".join(ac.key_blockers) if ac.key_blockers else "None"
            lines.append(
                f"- Automation Complexity (<code>{esc(ac.complexity_level)}</code>): "
                f"{esc(ac.estimated_build_effort)} | Blockers: {esc(blockers)}"
            )
        if diligence.trade_scale is not None:
            ts = diligence.trade_scale
            lines.append(
                f"- Trade Scale (<code>{esc(ts.scale_tier)}</code>): "
                f"Single ${ts.estimated_single_trade_usd:,.0f} | Daily ${ts.estimated_daily_capacity_usd:,.0f} | "
                f"Bottleneck: {esc(ts.scaling_bottleneck)}"
            )
        if diligence.evidence_summary:
            lines.append(f"- Evidence: {esc(diligence.evidence_summary)}")
        checklist = diligence.verification_checklist_for_human or [
            "Confirm deposit/withdraw routes before execution"
        ]

    lines.append("- Verification Checklist:")
    lines.extend(f"  - [ ] {esc(item)}" for item in checklist)
    return "\n".join(lines)


def format_telegram_markdown(
    candidate: AnomalyCandidate,
    ai_verdict: str,
    diligence: AIDiligenceResult | None,
) -> str:
    """Format a concise Telegram Markdown alert card."""
    sections = _build_card_sections(candidate, ai_verdict, diligence)
    checklist_lines = [f"  - [ ] {item}" for item in sections["checklist"]]
    lines = [
        f"*{sections['title']}*",
        "",
        *sections["quant_lines"],
        *sections["ai_lines"],
        "- Verification Checklist:",
        *checklist_lines,
    ]
    return "\n".join(lines)


def format_feishu_card(
    candidate: AnomalyCandidate,
    ai_verdict: str,
    diligence: AIDiligenceResult | None,
) -> dict[str, Any]:
    """Format a Feishu interactive webhook card payload."""
    sections = _build_card_sections(candidate, ai_verdict, diligence)
    checklist_lines = [f"- [ ] {item}" for item in sections["checklist"]]
    body_md = "\n".join(
        [
            *sections["quant_lines"],
            *sections["ai_lines"],
            "**Verification Checklist**",
            *checklist_lines,
        ]
    )
    template_color = (
        "green"
        if ai_verdict == "OPPORTUNITY"
        else ("red" if ai_verdict == "TRAP" else "orange")
    )
    return {
        "msg_type": "interactive",
        "card": {
            "config": {"wide_screen_mode": True},
            "header": {
                "title": {"tag": "plain_text", "content": sections["title"]},
                "template": template_color,
            },
            "elements": [
                {"tag": "markdown", "content": body_md},
            ],
        },
    }


def format_health_telegram_markdown(event: HealthAlertEvent) -> str:
    """Format an operational health event for Telegram notification."""
    return "\n".join(
        [
            f"*[{event.severity}] {event.title}*",
            "",
            f"- Code: `{event.code}`",
            f"- Time (UTC): `{event.ts.isoformat()}`",
            f"- Detail: {event.detail}",
        ]
    )


def format_health_feishu_card(event: HealthAlertEvent) -> dict[str, Any]:
    """Format an operational health event as a Feishu interactive card."""
    template_color = (
        "red"
        if event.severity == "CRITICAL"
        else ("orange" if event.severity == "WARNING" else "green")
    )
    body_md = "\n".join(
        [
            f"- Severity: **{event.severity}**",
            f"- Code: `{event.code}`",
            f"- Time (UTC): `{event.ts.isoformat()}`",
            f"- Detail: {event.detail}",
        ]
    )
    return {
        "msg_type": "interactive",
        "card": {
            "config": {"wide_screen_mode": True},
            "header": {
                "title": {
                    "tag": "plain_text",
                    "content": f"[{event.severity}] {event.title}",
                },
                "template": template_color,
            },
            "elements": [
                {"tag": "markdown", "content": body_md},
            ],
        },
    }


def format_health_wecom_markdown(
    event: HealthAlertEvent,
    *,
    env_label: str | None = None,
) -> dict[str, Any]:
    """Format an operational health event as a localized 3-color WeCom markdown payload."""
    env_prefix = f"[{env_label.strip()}] " if env_label and env_label.strip() else ""
    if event.severity == "CRITICAL":
        badge, color = "🔴", "warning"
    elif event.severity == "WARNING":
        badge, color = "🟡", "warning"
    else:
        badge, color = "🟢", "info"
    lines = [
        f"### {badge} {env_prefix}系统运维告警｜{event.title}",
        f'> **级别**：<font color="{color}">{event.severity}</font>｜**事件码**：{event.code}',
        f"- **时间 (UTC)**：{event.ts.isoformat()}",
        f"- **详情**：{event.detail}",
    ]
    content = _truncate_utf8("\n".join(lines).replace("`", ""))
    return {"msgtype": "markdown", "markdown": {"content": content}}


class WebhookNotifier:
    """Dispatches formatted arbitrage alerts to Telegram and Feishu webhooks."""

    def __init__(self, config: WebhookConfig, proxy: str | None = None) -> None:
        self.config = config
        self.proxy = proxy
        self._logger = structlog.get_logger().bind(component="webhook_notifier")

    def should_notify(self, ai_verdict: str) -> bool:
        """Return True if the verdict label passes notification policy."""
        if ai_verdict == "OPPORTUNITY":
            return True
        if ai_verdict == "TRAP":
            return bool(self.config.alert_on_traps)
        if ai_verdict == "UNCERTAIN":
            return bool(self.config.alert_on_uncertain)
        return False

    def _redact_secrets(self, text: str) -> str:
        sanitized = text
        for secret in (
            self.config.telegram_bot_token,
            self.config.telegram_chat_id,
            self.config.feishu_webhook_url,
            self.config.wecom_webhook_url,
        ):
            if secret and secret.strip():
                sanitized = sanitized.replace(secret.strip(), "[REDACTED]")
        return sanitized

    async def _post_json(
        self,
        client: httpx.AsyncClient,
        channel: str,
        url: str,
        payload: dict[str, Any],
    ) -> bool:
        try:
            resp = await client.post(url, json=payload)
            if 200 <= resp.status_code < 300:
                reason = _failure_reason(resp)
                if reason is None:
                    return True
                self._logger.warning(
                    "webhook_rejected",
                    channel=channel,
                    reason=self._redact_secrets(reason),
                )
                return False
            self._logger.warning(
                "webhook_http_error",
                channel=channel,
                status_code=resp.status_code,
                body=self._redact_secrets(resp.text[:200]),
            )
            return False
        except Exception as exc:
            self._logger.warning(
                "webhook_dispatch_failed",
                channel=channel,
                error_type=type(exc).__name__,
                error=self._redact_secrets(str(exc)),
            )
            return False

    async def _dispatch_targets(
        self,
        targets: list[tuple[str, str, dict[str, Any]]],
        *,
        context: str = "alert",
    ) -> list[bool]:
        if not targets:
            self._logger.warning("webhook_no_targets_configured", context=context)
            return []
        outcomes: list[bool] = []
        async with httpx.AsyncClient(
            proxy=self.proxy,
            trust_env=False,
            timeout=10.0,
            verify=_get_shared_ssl_context(),
        ) as client:
            for channel, url, payload in targets:
                if is_wecom_robot_url(url):
                    payload = card_to_wecom_markdown(payload)
                outcomes.append(await self._post_json(client, channel, url, payload))
        return outcomes

    async def dispatch(
        self,
        candidate: AnomalyCandidate,
        ai_verdict: str,
        diligence: AIDiligenceResult | None,
        *,
        packet: ExecutionCandidatePacket | None = None,
    ) -> list[bool]:
        """Dispatch alerts to configured webhooks, returning per-channel success booleans."""
        if not self.should_notify(ai_verdict):
            return []

        targets: list[tuple[str, str, dict[str, Any]]] = []
        if self.config.telegram_bot_token and self.config.telegram_chat_id:
            tg_url = f"https://api.telegram.org/bot{self.config.telegram_bot_token}/sendMessage"
            tg_payload = {
                "chat_id": self.config.telegram_chat_id,
                "text": format_telegram_html(candidate, ai_verdict, diligence),
                "parse_mode": "HTML",
            }
            targets.append(("telegram", tg_url, tg_payload))

        if self.config.feishu_webhook_url:
            if is_wecom_robot_url(self.config.feishu_webhook_url):
                feishu_payload = format_wecom_markdown(
                    candidate,
                    ai_verdict,
                    diligence,
                    packet=packet,
                    env_label=self.config.env_label,
                )
            else:
                feishu_payload = format_feishu_card(candidate, ai_verdict, diligence)
            targets.append(("feishu", self.config.feishu_webhook_url, feishu_payload))
        if self.config.wecom_webhook_url and self.config.wecom_webhook_url != self.config.feishu_webhook_url:
            targets.append(
                (
                    "wecom",
                    self.config.wecom_webhook_url,
                    format_wecom_markdown(
                        candidate,
                        ai_verdict,
                        diligence,
                        packet=packet,
                        env_label=self.config.env_label,
                    ),
                )
            )

        return await self._dispatch_targets(
            targets,
            context=f"candidate:{candidate.raw_candidate.symbol}:{ai_verdict}",
        )

    async def dispatch_system_alert(self, event: HealthAlertEvent) -> list[bool]:
        """Async dispatch of operational health alerts to configured Telegram/Feishu webhooks."""
        targets: list[tuple[str, str, dict[str, Any]]] = []
        if self.config.telegram_bot_token and self.config.telegram_chat_id:
            tg_url = f"https://api.telegram.org/bot{self.config.telegram_bot_token}/sendMessage"
            tg_payload = {
                "chat_id": self.config.telegram_chat_id,
                "text": format_health_telegram_markdown(event),
            }
            targets.append(("telegram", tg_url, tg_payload))

        if self.config.feishu_webhook_url:
            targets.append(
                (
                    "feishu",
                    self.config.feishu_webhook_url,
                    format_health_feishu_card(event),
                )
            )
        if self.config.wecom_webhook_url and self.config.wecom_webhook_url != self.config.feishu_webhook_url:
            targets.append(
                (
                    "wecom",
                    self.config.wecom_webhook_url,
                    format_health_wecom_markdown(event, env_label=self.config.env_label),
                )
            )

        return await self._dispatch_targets(targets, context=f"system:{event.code}")
