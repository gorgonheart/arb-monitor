"""Telegram and Feishu webhook formatting and async alert dispatch."""

from __future__ import annotations

import html
import ssl
from typing import Any

import httpx
import structlog

from arb_monitor.config import WebhookConfig
from arb_monitor.models import AIDiligenceResult, AnomalyCandidate
from arb_monitor.ops.health import HealthAlertEvent

_SHARED_SSL_CONTEXT: ssl.SSLContext | None = None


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
            f"- Evidence: {diligence.evidence_summary}",
        ]
        checklist = diligence.verification_checklist_for_human or [
            "Confirm deposit/withdraw routes before execution"
        ]

    title = (
        f"[{ai_verdict}] {raw.symbol} ({raw.buy_quote.venue_name} -> {raw.sell_quote.venue_name}) "
        f"+{candidate.trigger_net_spread_pct * 100:.2f}% Net"
    )
    quant_lines = [
        f"- Asset: `{raw.symbol}` (`{raw.canonical_id}`) | Route: `{raw.buy_quote.venue_name} -> {raw.sell_quote.venue_name}` ({raw.route_type}){wallet_badge}",
        f"- Net Spread: **{candidate.trigger_net_spread_pct * 100:.2f}%** (Raw: {raw.raw_spread_pct * 100:.2f}%)",
        f"- Optimal Size: **${cap.optimal_size_usd:,.0f}** ({cap.sweet_spot_label}) | Max Profit: **${cap.max_single_profit_usd:,.2f}**",
        f"- Stability (60m): {stab.consecutive_duration_min} min | 10m Decay Slope: {stab.decay_slope_10m:+.4f}",
        f"- 15m Turnover: Buy ${buy_vol:,.0f} / Sell ${sell_vol:,.0f}{turnover_badge}",
        f"- GoPlus Security: {goplus_summary}",
    ]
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
        f"- Stability (60m): {stab.consecutive_duration_min} min | 10m Decay Slope: {stab.decay_slope_10m:+.4f}",
        f"- 15m Turnover: Buy ${buy_vol:,.0f} / Sell ${sell_vol:,.0f}{turnover_badge}",
        f"- GoPlus Security: {esc(goplus_summary)}",
    ]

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
                f"- Evidence: {esc(diligence.evidence_summary)}",
            ]
        )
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
                return True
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
                outcomes.append(await self._post_json(client, channel, url, payload))
        return outcomes

    async def dispatch(
        self,
        candidate: AnomalyCandidate,
        ai_verdict: str,
        diligence: AIDiligenceResult | None,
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
            targets.append(
                (
                    "feishu",
                    self.config.feishu_webhook_url,
                    format_feishu_card(candidate, ai_verdict, diligence),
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

        return await self._dispatch_targets(targets, context=f"system:{event.code}")
