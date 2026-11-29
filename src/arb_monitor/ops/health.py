"""Operational health monitor for DEX outages, open circuit breakers, and CEX coverage."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from pydantic import BaseModel

from arb_monitor.config import OpsHealthConfig


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


class HealthAlertEvent(BaseModel):
    """Structured operational alert emitted on outage, breaker trip, or recovery."""

    code: str
    severity: Literal["INFO", "WARNING", "CRITICAL"]
    title: str
    detail: str
    ts: datetime


class HealthMonitor:
    """Stateful cycle-level health evaluator with cooldown suppression and recovery events."""

    def __init__(self, config: OpsHealthConfig) -> None:
        self.config = config
        self._consecutive_dex_zero_cycles: int = 0
        self._dex_outage_active: bool = False
        self._open_breakers: set[str] = set()
        self._missing_required_cex: set[str] = set()
        self._last_alert_at: dict[str, datetime] = {}

    def _within_cooldown(self, code: str, ts_utc: datetime) -> bool:
        last = self._last_alert_at.get(code)
        if last is None:
            return False
        cooldown = timedelta(minutes=max(0.0, self.config.alert_cooldown_minutes))
        return (ts_utc - last) < cooldown

    def _maybe_emit(
        self,
        *,
        code: str,
        severity: Literal["INFO", "WARNING", "CRITICAL"],
        title: str,
        detail: str,
        ts_utc: datetime,
        use_cooldown: bool = True,
    ) -> HealthAlertEvent | None:
        if use_cooldown and self._within_cooldown(code, ts_utc):
            return None
        self._last_alert_at[code] = ts_utc
        return HealthAlertEvent(
            code=code,
            severity=severity,
            title=title,
            detail=detail,
            ts=ts_utc,
        )

    def evaluate_cycle(
        self,
        *,
        ts: datetime,
        dex_quotes_count: int,
        dex_tasks_count: int,
        open_breakers: Sequence[str],
        present_cex_venues: set[str],
        enabled_cex_venues: Sequence[str],
    ) -> list[HealthAlertEvent]:
        ts_utc = _ensure_utc(ts)
        events: list[HealthAlertEvent] = []
        required_lower = {
            v.strip().lower() for v in self.config.required_cex_venues if v and v.strip()
        }

        # 1. DEX Coverage Outage
        if dex_tasks_count > 0 and dex_quotes_count == 0:
            self._consecutive_dex_zero_cycles += 1
            if self._consecutive_dex_zero_cycles >= max(1, self.config.dex_outage_cycle_threshold):
                self._dex_outage_active = True
                ev = self._maybe_emit(
                    code="DEX_COVERAGE_OUTAGE",
                    severity="CRITICAL",
                    title=f"DEX coverage outage ({self._consecutive_dex_zero_cycles} consecutive cycles)",
                    detail=f"dex_tasks={dex_tasks_count}, dex_quotes={dex_quotes_count}",
                    ts_utc=ts_utc,
                )
                if ev is not None:
                    events.append(ev)
        elif dex_quotes_count > 0:
            prev_zero = self._consecutive_dex_zero_cycles
            self._consecutive_dex_zero_cycles = 0
            if self._dex_outage_active:
                self._dex_outage_active = False
                self._last_alert_at.pop("DEX_COVERAGE_OUTAGE", None)
                ev = self._maybe_emit(
                    code="DEX_COVERAGE_RECOVERED",
                    severity="INFO",
                    title="DEX coverage recovered",
                    detail=f"dex_quotes={dex_quotes_count} after {prev_zero} zero-quote cycles",
                    ts_utc=ts_utc,
                    use_cooldown=False,
                )
                if ev is not None:
                    events.append(ev)

        # 2. Circuit Breakers
        current_open = {b.strip() for b in open_breakers if b and b.strip()}
        for name in sorted(current_open):
            lower_name = name.lower()
            is_critical = (
                lower_name == "dexscreener"
                or lower_name.startswith("dexscreener:")
                or lower_name in required_lower
            )
            ev = self._maybe_emit(
                code=f"COLLECTOR_CIRCUIT_OPEN:{name}",
                severity="CRITICAL" if is_critical else "WARNING",
                title=f"Collector circuit breaker open: {name}",
                detail=f"Collector '{name}' circuit breaker tripped.",
                ts_utc=ts_utc,
            )
            if ev is not None:
                events.append(ev)

        for name in sorted(self._open_breakers - current_open):
            self._last_alert_at.pop(f"COLLECTOR_CIRCUIT_OPEN:{name}", None)
            ev = self._maybe_emit(
                code=f"COLLECTOR_CIRCUIT_RECOVERED:{name}",
                severity="INFO",
                title=f"Collector circuit breaker recovered: {name}",
                detail=f"Collector '{name}' circuit breaker closed.",
                ts_utc=ts_utc,
                use_cooldown=False,
            )
            if ev is not None:
                events.append(ev)
        self._open_breakers = current_open

        # 3. Required CEX Coverage Missing
        enabled_lower = {v.strip().lower() for v in enabled_cex_venues if v and v.strip()}
        present_lower = {v.strip().lower() for v in present_cex_venues if v and v.strip()}
        currently_missing = {
            v for v in required_lower if v in enabled_lower and v not in present_lower
        }

        for venue in sorted(currently_missing):
            ev = self._maybe_emit(
                code=f"REQUIRED_CEX_MISSING:{venue}",
                severity="CRITICAL",
                title=f"Required CEX coverage missing: {venue}",
                detail=f"Enabled required venue '{venue}' has zero Stage 0 mappings.",
                ts_utc=ts_utc,
            )
            if ev is not None:
                events.append(ev)

        for venue in sorted(self._missing_required_cex - currently_missing):
            self._last_alert_at.pop(f"REQUIRED_CEX_MISSING:{venue}", None)
            ev = self._maybe_emit(
                code=f"REQUIRED_CEX_RECOVERED:{venue}",
                severity="INFO",
                title=f"Required CEX coverage restored: {venue}",
                detail=f"Required venue '{venue}' Stage 0 mappings restored.",
                ts_utc=ts_utc,
                use_cooldown=False,
            )
            if ev is not None:
                events.append(ev)
        self._missing_required_cex = currently_missing

        return events

    def status_summary(self) -> dict[str, Any]:
        active_alerts: list[str] = []
        if self._dex_outage_active:
            active_alerts.append("DEX_COVERAGE_OUTAGE")
        active_alerts.extend(f"COLLECTOR_CIRCUIT_OPEN:{n}" for n in sorted(self._open_breakers))
        active_alerts.extend(
            f"REQUIRED_CEX_MISSING:{v}" for v in sorted(self._missing_required_cex)
        )
        return {
            "healthy": len(active_alerts) == 0,
            "consecutive_dex_zero_cycles": self._consecutive_dex_zero_cycles,
            "open_breakers": sorted(self._open_breakers),
            "active_alerts": active_alerts,
        }
