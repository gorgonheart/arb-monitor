"""Base async collector with rate limiting, timeout, bounded retries, and circuit breaker."""

from __future__ import annotations

import asyncio
import ssl
import time
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import ccxt
import httpx
import structlog
from aiolimiter import AsyncLimiter
from tenacity import AsyncRetrying, retry_if_exception, stop_after_attempt, wait_random

T = TypeVar("T")

_SHARED_SSL_CONTEXT: ssl.SSLContext | None = None


def _get_shared_ssl_context() -> ssl.SSLContext:
    """Lazily initialize and cache a shared TLS context so client creation is instant."""
    global _SHARED_SSL_CONTEXT
    if _SHARED_SSL_CONTEXT is None:
        _SHARED_SSL_CONTEXT = httpx.create_ssl_context()
    return _SHARED_SSL_CONTEXT

_TRANSIENT_TYPES = (
    asyncio.TimeoutError,
    httpx.TransportError,
    ccxt.NetworkError,
    ccxt.RateLimitExceeded,
)


class CollectorHttpError(Exception):
    """HTTP status error raised by async collectors for non-2xx responses."""

    def __init__(self, status_code: int, message: str = "") -> None:
        self.status_code = status_code
        self.message = message
        detail = f"HTTP {status_code}: {message}" if message else f"HTTP {status_code}"
        super().__init__(detail)


def _is_transient_error(exc: BaseException) -> bool:
    """Return True only for transient transport, timeout, 429, or 5xx errors."""
    if isinstance(exc, CollectorHttpError):
        return exc.status_code == 429 or exc.status_code >= 500
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return status == 429 or status >= 500
    return isinstance(exc, _TRANSIENT_TYPES)


class CircuitBreaker:
    """Simple consecutive-failure circuit breaker with timed recovery."""

    def __init__(self, failure_threshold: int = 3, recovery_timeout_s: float = 60.0) -> None:
        self.failure_threshold = max(1, failure_threshold)
        self.recovery_timeout_s = max(0.0, recovery_timeout_s)
        self._failure_count = 0
        self._opened_at: float | None = None

    @property
    def is_open(self) -> bool:
        """Return True while the breaker is tripped and recovery timeout has not elapsed."""
        if self._opened_at is None:
            return False
        if (time.monotonic() - self._opened_at) >= self.recovery_timeout_s:
            return False
        return True

    def allow_request(self) -> bool:
        """Return True if a request is permitted by the breaker."""
        return not self.is_open

    def record_success(self) -> None:
        """Reset failure counters after a successful call."""
        self._failure_count = 0
        self._opened_at = None

    def record_failure(self) -> None:
        """Increment failures and trip the breaker once threshold is reached."""
        self._failure_count += 1
        if self._failure_count >= self.failure_threshold:
            self._opened_at = time.monotonic()


class AbstractBaseCollector:
    """Fault-isolated async collector base enforcing limiter, timeout, retries, and breaker."""

    def __init__(
        self,
        name: str,
        rate_limit_rps: float = 5.0,
        timeout_s: float = 10.0,
        max_retries: int = 2,
        proxy: str | None = None,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        retry_wait_min_s: float = 0.2,
        retry_wait_max_s: float = 1.5,
        client: httpx.AsyncClient | None = None,
        owns_client: bool | None = None,
    ) -> None:
        self.name = name
        self.rate_limit_rps = max(0.1, rate_limit_rps)
        self.timeout_s = max(0.05, timeout_s)
        self.max_retries = max(0, max_retries)
        self.proxy = proxy
        self.retry_wait_min_s = max(0.0, retry_wait_min_s)
        self.retry_wait_max_s = max(self.retry_wait_min_s, retry_wait_max_s)

        if self.rate_limit_rps >= 1.0:
            self._limiter = AsyncLimiter(max_rate=self.rate_limit_rps, time_period=1.0)
        else:
            self._limiter = AsyncLimiter(max_rate=1.0, time_period=1.0 / self.rate_limit_rps)

        self.circuit_breaker = CircuitBreaker(
            failure_threshold=failure_threshold,
            recovery_timeout_s=recovery_timeout_s,
        )
        self._logger = structlog.get_logger().bind(collector=name)
        self._client = client
        self._owns_client = (client is None) if owns_client is None else owns_client

    def create_httpx_client(self, headers: dict[str, str] | None = None) -> httpx.AsyncClient:
        """Create an httpx.AsyncClient configured with the collector proxy and timeout."""
        return httpx.AsyncClient(
            proxy=self.proxy,
            timeout=self.timeout_s,
            headers=headers,
            verify=_get_shared_ssl_context(),
        )

    async def _ensure_client(self) -> httpx.AsyncClient:
        """Lazily initialize and return a shared AsyncClient instance."""
        if self._client is None:
            self._client = self.create_httpx_client()
            self._owns_client = True
        return self._client

    async def close(self) -> None:
        """Close the owned AsyncClient if initialized."""
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None

    async def _call_with_guards(
        self,
        op_name: str,
        coro_factory: Callable[[], Awaitable[T]],
    ) -> T | None:
        """Execute coro_factory under circuit breaker, rate limiter, timeout, and bounded retry."""
        if not self.circuit_breaker.allow_request():
            self._logger.warning("collector_circuit_open", op=op_name)
            return None

        retryer = AsyncRetrying(
            stop=stop_after_attempt(1 + self.max_retries),
            wait=wait_random(min=self.retry_wait_min_s, max=self.retry_wait_max_s),
            retry=retry_if_exception(_is_transient_error),
            reraise=True,
        )

        try:
            async for attempt in retryer:
                with attempt:
                    async with self._limiter:
                        result = await asyncio.wait_for(coro_factory(), timeout=self.timeout_s)
            self.circuit_breaker.record_success()
            return result
        except Exception as exc:
            self.circuit_breaker.record_failure()
            self._logger.warning(
                "collector_call_failed",
                op=op_name,
                error_type=type(exc).__name__,
                error=str(exc),
                circuit_open=self.circuit_breaker.is_open,
            )
            return None

    async def _get_json(
        self,
        op_name: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any | None:
        """Perform a guarded HTTP GET request and return decoded JSON, or None on failure."""

        async def _req() -> Any:
            client = await self._ensure_client()
            resp = await client.get(url, params=params, headers=headers)
            if resp.status_code >= 400:
                raise CollectorHttpError(resp.status_code, resp.text[:300])
            return resp.json()

        return await self._call_with_guards(op_name, _req)
