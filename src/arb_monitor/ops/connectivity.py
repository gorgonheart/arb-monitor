"""Global network-disconnect detection and exponential-backoff online recovery guard."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Sequence

import httpx
import structlog

from arb_monitor.config import OpsHealthConfig


def is_global_network_outage(
    *,
    total_quotes: int,
    transport_failed_sources: Sequence[str],
    min_failing_sources: int = 2,
) -> bool:
    """Return True only when zero quotes arrived AND >= min_failing_sources hit transport errors."""
    if total_quotes > 0:
        return False
    unique_sources = {s.strip() for s in transport_failed_sources if s and s.strip()}
    return len(unique_sources) >= max(1, int(min_failing_sources))


class ConnectivityGuard:
    """Pauses polling during full network/proxy disconnects until HTTP probes recover."""

    def __init__(
        self,
        config: OpsHealthConfig,
        *,
        proxy: str | None = None,
        probe_fn: Callable[[str], Awaitable[bool]] | None = None,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.config = config
        self.proxy = proxy
        self._probe_fn = probe_fn
        self._sleep_fn = sleep_fn
        self.last_wait_recovered: bool = False
        self._logger = structlog.get_logger().bind(component="connectivity_guard")

    async def _default_probe(self, url: str) -> bool:
        try:
            async with httpx.AsyncClient(proxy=self.proxy, timeout=5.0) as client:
                resp = await client.get(url)
                return resp.status_code < 500
        except (httpx.HTTPError, asyncio.TimeoutError, OSError):
            return False

    async def wait_until_online(self, *, stop_deadline_mono: float | None = None) -> float:
        """Probe configured URLs with exponential backoff until online or deadline expires."""
        self.last_wait_recovered = False
        started = time.monotonic()
        urls = [u.strip() for u in self.config.network_probe_urls if u and u.strip()]
        if not urls:
            return 0.0

        backoff = max(0.1, float(self.config.offline_backoff_initial_s))
        max_backoff = max(backoff, float(self.config.offline_backoff_max_s))
        probe = self._probe_fn or self._default_probe

        attempt = 0
        while True:
            if stop_deadline_mono is not None and time.monotonic() >= stop_deadline_mono:
                break
            attempt += 1
            for url in urls:
                try:
                    ok = await probe(url)
                except Exception:
                    ok = False
                if ok:
                    self.last_wait_recovered = True
                    return time.monotonic() - started

            sleep_s = backoff
            if stop_deadline_mono is not None:
                remaining = stop_deadline_mono - time.monotonic()
                if remaining <= 0.0:
                    break
                sleep_s = min(sleep_s, remaining)

            self._logger.info(
                "connectivity_probe_backoff",
                attempt=attempt,
                sleep_s=round(sleep_s, 2),
            )
            await self._sleep_fn(sleep_s)
            backoff = min(max_backoff, backoff * 2.0)

        return time.monotonic() - started
