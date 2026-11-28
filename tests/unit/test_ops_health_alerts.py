from __future__ import annotations

import inspect
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
import respx
import structlog.testing

from arb_monitor.config import AppSettings, OpsHealthConfig, WebhookConfig
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.notifier.webhook import (
    WebhookNotifier,
    format_health_feishu_card,
    format_health_telegram_markdown,
)
from arb_monitor.ops.health import HealthAlertEvent, HealthMonitor
from arb_monitor.storage.sink import write_handoff_snapshot
from arb_monitor.ui.server import create_console_app

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"


def test_health_monitor_dex_outage_threshold_cooldown_and_recovery() -> None:
    cfg = OpsHealthConfig(
        enabled=True,
        alert_cooldown_minutes=15.0,
        dex_outage_cycle_threshold=3,
        required_cex_venues=["binance"],
    )
    mon = HealthMonitor(cfg)
    t0 = datetime(2026, 11, 28, 2, 0, tzinfo=timezone.utc)

    # Cycles 1 & 2: below threshold -> []
    e1 = mon.evaluate_cycle(
        ts=t0,
        dex_quotes_count=0,
        dex_tasks_count=4,
        open_breakers=[],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance"],
    )
    e2 = mon.evaluate_cycle(
        ts=t0 + timedelta(minutes=1),
        dex_quotes_count=0,
        dex_tasks_count=4,
        open_breakers=[],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance"],
    )
    assert e1 == []
    assert e2 == []

    # Cycle 3: threshold reached -> DEX_COVERAGE_OUTAGE (CRITICAL)
    e3 = mon.evaluate_cycle(
        ts=t0 + timedelta(minutes=2),
        dex_quotes_count=0,
        dex_tasks_count=4,
        open_breakers=[],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance"],
    )
    assert len(e3) == 1
    assert e3[0].code == "DEX_COVERAGE_OUTAGE"
    assert e3[0].severity == "CRITICAL"

    # Cycle 4: within 15m cooldown -> suppressed
    e4 = mon.evaluate_cycle(
        ts=t0 + timedelta(minutes=5),
        dex_quotes_count=0,
        dex_tasks_count=4,
        open_breakers=[],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance"],
    )
    assert e4 == []

    # Cycle 5: recovered -> DEX_COVERAGE_RECOVERED (INFO)
    e5 = mon.evaluate_cycle(
        ts=t0 + timedelta(minutes=6),
        dex_quotes_count=120,
        dex_tasks_count=4,
        open_breakers=[],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance"],
    )
    assert len(e5) == 1
    assert e5[0].code == "DEX_COVERAGE_RECOVERED"
    assert e5[0].severity == "INFO"
    assert mon.status_summary()["healthy"] is True


def test_health_monitor_circuit_breakers_and_binance_first_required_cex() -> None:
    cfg = OpsHealthConfig(required_cex_venues=["binance"])
    mon = HealthMonitor(cfg)
    t0 = datetime(2026, 11, 28, 3, 0, tzinfo=timezone.utc)

    # Missing okx does NOT alert; missing binance + open dexscreener + open gate DO alert
    events = mon.evaluate_cycle(
        ts=t0,
        dex_quotes_count=50,
        dex_tasks_count=4,
        open_breakers=["dexscreener", "gate"],
        present_cex_venues={"okx"},
        enabled_cex_venues=["binance", "okx", "gate"],
    )
    by_code = {e.code: e for e in events}
    assert by_code["COLLECTOR_CIRCUIT_OPEN:dexscreener"].severity == "CRITICAL"
    assert by_code["COLLECTOR_CIRCUIT_OPEN:gate"].severity == "WARNING"
    assert by_code["REQUIRED_CEX_MISSING:binance"].severity == "CRITICAL"
    assert "REQUIRED_CEX_MISSING:okx" not in by_code

    # Separate check: missing only okx emits no required-CEX alert
    mon2 = HealthMonitor(cfg)
    events2 = mon2.evaluate_cycle(
        ts=t0,
        dex_quotes_count=50,
        dex_tasks_count=4,
        open_breakers=[],
        present_cex_venues={"binance"},
        enabled_cex_venues=["binance", "okx"],
    )
    assert events2 == []


@pytest.mark.asyncio
async def test_webhook_dispatch_system_alert_async_and_secret_safe() -> None:
    assert inspect.iscoroutinefunction(WebhookNotifier.dispatch_system_alert)

    cfg = WebhookConfig(
        telegram_bot_token="bot-secret-token-999",
        telegram_chat_id="12345678",
        feishu_webhook_url="https://open.feishu.cn/open-apis/bot/v2/hook/feishu-secret-abc",
    )
    notifier = WebhookNotifier(config=cfg)
    event = HealthAlertEvent(
        code="DEX_COVERAGE_OUTAGE",
        severity="CRITICAL",
        title="DEX coverage lost for 3 cycles",
        detail="dex_tasks=4, dex_quotes=0",
        ts=datetime(2026, 11, 28, 3, 0, tzinfo=timezone.utc),
    )

    tg_md = format_health_telegram_markdown(event)
    fs_card = format_health_feishu_card(event)
    assert "DEX_COVERAGE_OUTAGE" in tg_md
    assert fs_card["card"]["header"]["template"] == "red"
    assert "bot-secret-token-999" not in tg_md
    assert "feishu-secret-abc" not in json.dumps(fs_card)

    captured_bodies: list[str] = []
    with respx.mock(assert_all_called=True) as mock:
        def _ok_handler(request: httpx.Request) -> httpx.Response:
            captured_bodies.append(request.content.decode("utf-8"))
            return httpx.Response(200, json={"ok": True})

        mock.post("https://api.telegram.org/botbot-secret-token-999/sendMessage").mock(
            side_effect=_ok_handler
        )
        mock.post("https://open.feishu.cn/open-apis/bot/v2/hook/feishu-secret-abc").mock(
            side_effect=_ok_handler
        )
        outcomes = await notifier.dispatch_system_alert(event)

    assert outcomes == [True, True]
    for body in captured_bodies:
        assert "bot-secret-token-999" not in body
        assert "feishu-secret-abc" not in body

    # HTTP 500 must return [False] without raising
    err_notifier = WebhookNotifier(
        config=WebhookConfig(feishu_webhook_url="https://open.feishu.cn/open-apis/bot/v2/hook/err")
    )
    with respx.mock(assert_all_called=True) as mock:
        mock.post("https://open.feishu.cn/open-apis/bot/v2/hook/err").mock(
            return_value=httpx.Response(500, text="server error")
        )
        err_outcomes = await err_notifier.dispatch_system_alert(event)
    assert err_outcomes == [False]


@pytest.mark.asyncio
async def test_console_status_exposes_health_status_and_config_defaults(tmp_path: Path) -> None:
    settings = AppSettings.from_yaml(CONFIG_PATH)
    assert settings.ops.enabled is True
    assert settings.ops.required_cex_venues == ["binance"]

    snap = HandoffCycleSnapshot(
        cycle_ts=datetime(2026, 11, 28, 3, 0, tzinfo=timezone.utc),
        health_status={
            "healthy": False,
            "consecutive_dex_zero_cycles": 3,
            "open_breakers": ["dexscreener"],
            "active_alerts": ["DEX_COVERAGE_OUTAGE", "COLLECTOR_CIRCUIT_OPEN:dexscreener"],
        },
    )
    write_handoff_snapshot(tmp_path, snap)

    app = create_console_app(data_dir=tmp_path)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get("/api/v1/status")
        assert resp.status_code == 200
        payload = resp.json()
        assert payload["health_status"]["healthy"] is False
        assert payload["health_status"]["consecutive_dex_zero_cycles"] == 3
        assert payload["health_status"]["open_breakers"] == ["dexscreener"]
        assert "DEX_COVERAGE_OUTAGE" in payload["health_status"]["active_alerts"]


@pytest.mark.asyncio
async def test_webhook_post_json_redacts_secrets_from_exception_logs() -> None:
    cfg = WebhookConfig(
        telegram_bot_token="bot-secret-token-999",
        telegram_chat_id="12345678",
        feishu_webhook_url="https://open.feishu.cn/open-apis/bot/v2/hook/feishu-secret-abc",
    )
    notifier = WebhookNotifier(config=cfg)
    event = HealthAlertEvent(
        code="DEX_COVERAGE_OUTAGE",
        severity="CRITICAL",
        title="DEX coverage lost",
        detail="dex_tasks=4, dex_quotes=0",
        ts=datetime(2026, 11, 28, 3, 0, tzinfo=timezone.utc),
    )

    with structlog.testing.capture_logs() as logs:
        with respx.mock(assert_all_called=True) as mock:
            def _raise_with_url(request: httpx.Request) -> httpx.Response:
                raise httpx.ConnectError(f"failed to reach {request.url}", request=request)

            mock.post("https://api.telegram.org/botbot-secret-token-999/sendMessage").mock(
                side_effect=_raise_with_url
            )
            mock.post("https://open.feishu.cn/open-apis/bot/v2/hook/feishu-secret-abc").mock(
                side_effect=_raise_with_url
            )
            outcomes = await notifier.dispatch_system_alert(event)

    assert outcomes == [False, False]
    serialized_logs = json.dumps(logs)
    assert "bot-secret-token-999" not in serialized_logs
    assert "feishu-secret-abc" not in serialized_logs
