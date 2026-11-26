"""Anomaly lifecycle state machine and AI due-diligence cooldown manager."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel

from arb_monitor.models import AIVerdictLabel

RouteKey = tuple[str, str, str]


def _ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


class AnomalyState(StrEnum):
    """Lifecycle states for a tracked arbitrage route."""

    NEW = "NEW"
    VERIFYING = "VERIFYING"
    AI_PENDING = "AI_PENDING"
    ACTIVE = "ACTIVE"
    COOLDOWN = "COOLDOWN"
    RESOLVED = "RESOLVED"


class FSMDecision(BaseModel):
    """Result of evaluating a route candidate against the anomaly FSM."""

    should_invoke_ai: bool
    state: AnomalyState
    reason: str


class RouteStateEntry(BaseModel):
    """Per-route state and cooldown tracking record."""

    state: AnomalyState
    first_seen_ts: datetime
    last_seen_ts: datetime
    last_ai_ts: datetime | None = None
    last_alerted_spread_pct: float | None = None
    last_ai_verdict: AIVerdictLabel | None = None
    cooldown_until_ts: datetime | None = None


class AnomalyFSM:
    """Deduplicates recurring anomalies and enforces AI evaluation cooldowns."""

    def __init__(
        self,
        cooldown_minutes: float = 30.0,
        uncertain_cooldown_minutes: float = 10.0,
        spread_jump_threshold: float = 0.10,
        resolve_after_minutes: float = 5.0,
    ) -> None:
        self.cooldown_minutes = cooldown_minutes
        self.uncertain_cooldown_minutes = uncertain_cooldown_minutes
        self.spread_jump_threshold = spread_jump_threshold
        self.resolve_after_minutes = resolve_after_minutes
        self._entries: dict[RouteKey, RouteStateEntry] = {}

    def get_entry(self, key: RouteKey) -> RouteStateEntry | None:
        """Return the tracked state entry for a route key, if present."""
        return self._entries.get(key)

    def evaluate_candidate(
        self,
        key: RouteKey,
        current_net_spread_pct: float,
        now_ts: datetime,
    ) -> FSMDecision:
        """Evaluate whether a verified candidate should invoke the Stage 3 AI analyst."""
        now_utc = _ensure_utc(now_ts)
        entry = self._entries.get(key)
        if entry is None or entry.state == AnomalyState.RESOLVED:
            entry = RouteStateEntry(
                state=AnomalyState.NEW,
                first_seen_ts=now_utc,
                last_seen_ts=now_utc,
            )
            entry.state = AnomalyState.VERIFYING
            entry.state = AnomalyState.AI_PENDING
            self._entries[key] = entry
            return FSMDecision(
                should_invoke_ai=True,
                state=AnomalyState.AI_PENDING,
                reason="new_or_reopened",
            )

        entry.last_seen_ts = now_utc

        if (
            entry.state == AnomalyState.COOLDOWN
            and entry.cooldown_until_ts is not None
            and now_utc < _ensure_utc(entry.cooldown_until_ts)
        ):
            if entry.last_alerted_spread_pct is not None:
                # Round difference to avoid IEEE-754 float edge misses like 0.35 - 0.25 < 0.10.
                spread_delta = round(abs(current_net_spread_pct - entry.last_alerted_spread_pct), 12)
                if spread_delta >= self.spread_jump_threshold:
                    entry.state = AnomalyState.AI_PENDING
                    return FSMDecision(
                        should_invoke_ai=True,
                        state=AnomalyState.AI_PENDING,
                        reason="spread_shift_override",
                    )

            return FSMDecision(
                should_invoke_ai=False,
                state=AnomalyState.COOLDOWN,
                reason="in_cooldown",
            )

        entry.state = AnomalyState.AI_PENDING
        return FSMDecision(
            should_invoke_ai=True,
            state=AnomalyState.AI_PENDING,
            reason="cooldown_expired",
        )

    def record_ai_outcome(
        self,
        key: RouteKey,
        ai_verdict: Literal["OPPORTUNITY", "TRAP", "UNCERTAIN"],
        current_net_spread_pct: float,
        now_ts: datetime,
    ) -> AnomalyState:
        """Record the Stage 3 AI outcome and transition the route into cooldown."""
        now_utc = _ensure_utc(now_ts)
        entry = self._entries.get(key)
        if entry is None:
            entry = RouteStateEntry(
                state=AnomalyState.AI_PENDING,
                first_seen_ts=now_utc,
                last_seen_ts=now_utc,
            )
            self._entries[key] = entry

        entry.last_seen_ts = now_utc
        entry.last_ai_ts = now_utc
        entry.last_alerted_spread_pct = current_net_spread_pct
        entry.last_ai_verdict = ai_verdict

        if ai_verdict == "OPPORTUNITY":
            entry.state = AnomalyState.ACTIVE

        duration = (
            self.uncertain_cooldown_minutes
            if ai_verdict == "UNCERTAIN"
            else self.cooldown_minutes
        )
        entry.cooldown_until_ts = now_utc + timedelta(minutes=duration)
        entry.state = AnomalyState.COOLDOWN
        return AnomalyState.COOLDOWN

    def mark_missing_resolved(
        self,
        active_keys: set[RouteKey],
        now_ts: datetime,
    ) -> list[RouteKey]:
        """Resolve tracked routes absent for at least resolve_after_minutes."""
        now_utc = _ensure_utc(now_ts)
        threshold = timedelta(minutes=self.resolve_after_minutes)
        resolved: list[RouteKey] = []
        for key, entry in self._entries.items():
            if entry.state == AnomalyState.RESOLVED or key in active_keys:
                continue
            if (now_utc - _ensure_utc(entry.last_seen_ts)) >= threshold:
                entry.state = AnomalyState.RESOLVED
                resolved.append(key)
        return resolved
