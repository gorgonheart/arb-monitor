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

_UNSET_PROXY = object()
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


def _should_record_breaker_failure(exc: BaseException) -> bool:
    """Return False for non-429 4xx HTTP domain misses; True for transport/429/5xx/runtime errors."""
    if isinstance(exc, CollectorHttpError):
        return exc.status_code == 429 or exc.status_code >= 500
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return status == 429 or status >= 500
    return True


def _is_connectivity_transport_error(exc: BaseException, *, has_proxy: bool = False) -> bool:
    """Return True for network/transport failures or proxy 502/504 gateway drops."""
    if isinstance(exc, (asyncio.TimeoutError, httpx.TransportError, ccxt.NetworkError, OSError)):
        return True
    if has_proxy:
        if isinstance(exc, CollectorHttpError):
            return exc.status_code in {502, 504}
        if isinstance(exc, httpx.HTTPStatusError):
            return exc.response.status_code in {502, 504}
    return False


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

    def reset(self) -> None:
        """Reset failure counter and close the circuit breaker immediately."""
        self._failure_count = 0
        self._opened_at = None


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
        max_connections: int = 100,
        max_keepalive_connections: int = 20,
    ) -> None:
        self.name = name
        self.rate_limit_rps = max(0.1, rate_limit_rps)
        self.timeout_s = max(0.05, timeout_s)
        self.max_retries = max(0, max_retries)
        self.proxy = proxy
        self.retry_wait_min_s = max(0.0, retry_wait_min_s)
        self.retry_wait_max_s = max(self.retry_wait_min_s, retry_wait_max_s)
        self._failure_threshold = failure_threshold
        self._recovery_timeout_s = recovery_timeout_s
        self.max_connections = max(1, max_connections)
        self.max_keepalive_connections = max(0, max_keepalive_connections)

        self._limiter = self._make_limiter()
        self.circuit_breaker = CircuitBreaker(
            failure_threshold=failure_threshold,
            recovery_timeout_s=recovery_timeout_s,
        )
        self._partition_breakers: dict[str, CircuitBreaker] = {}
        self._partition_limiters: dict[str, AsyncLimiter] = {}
        self.last_error_was_transport: bool = False
        self.had_transport_error_since_reset: bool = False
        self._logger = structlog.get_logger().bind(collector=name)
        self._client = client
        self._owns_client = (client is None) if owns_client is None else owns_client

    def _make_limiter(self) -> AsyncLimiter:
        if self.rate_limit_rps >= 1.0:
            return AsyncLimiter(max_rate=self.rate_limit_rps, time_period=1.0)
        return AsyncLimiter(max_rate=1.0, time_period=1.0 / self.rate_limit_rps)

    def _get_partition_guards(
        self,
        partition_key: str | None,
    ) -> tuple[CircuitBreaker, AsyncLimiter]:
        if partition_key is None:
            return self.circuit_breaker, self._limiter
        breaker = self._partition_breakers.get(partition_key)
        if breaker is None:
            breaker = CircuitBreaker(
                failure_threshold=self._failure_threshold,
                recovery_timeout_s=self._recovery_timeout_s,
            )
            self._partition_breakers[partition_key] = breaker
        limiter = self._partition_limiters.get(partition_key)
        if limiter is None:
            limiter = self._make_limiter()
            self._partition_limiters[partition_key] = limiter
        return breaker, limiter

    def get_open_partitions(self) -> list[str]:
        """Return open breaker identifiers across partition breakers and the default breaker."""
        open_parts = [
            f"{self.name}:{key}"
            for key, breaker in sorted(self._partition_breakers.items())
            if breaker.is_open
        ]
        if self.circuit_breaker.is_open:
            open_parts.append(self.name)
        return open_parts

    def reset_transport_error_flag(self) -> None:
        """Clear both instantaneous and cycle-sticky transport failure flags."""
        self.last_error_was_transport = False
        self.had_transport_error_since_reset = False

    def reset_breakers(self) -> None:
        """Reset default and per-partition circuit breakers plus transport error flags."""
        self.circuit_breaker.reset()
        for breaker in self._partition_breakers.values():
            breaker.reset()
        self.reset_transport_error_flag()

    def create_httpx_client(
        self,
        headers: dict[str, str] | None = None,
        *,
        proxy_override: Any = _UNSET_PROXY,
    ) -> httpx.AsyncClient:
        """Create an httpx.AsyncClient with strict trust_env=False, proxy, pool limits, and timeout."""
        effective_proxy = self.proxy if proxy_override is _UNSET_PROXY else proxy_override
        return httpx.AsyncClient(
            proxy=effective_proxy,
            trust_env=False,
            timeout=httpx.Timeout(self.timeout_s, pool=max(30.0, self.timeout_s * 3.0)),
            limits=httpx.Limits(
                max_connections=self.max_connections,
                max_keepalive_connections=self.max_keepalive_connections,
                keepalive_expiry=30.0,
            ),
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

    async def _call_with_partition_guards(
        self,
        partition_key: str | None,
        op_name: str,
        coro_factory: Callable[[], Awaitable[T]],
        *,
        has_proxy: bool | None = None,
    ) -> T | None:
        """Execute coro_factory under partition-isolated breaker, limiter, timeout, and retry."""
        breaker, limiter = self._get_partition_guards(partition_key)
        if not breaker.allow_request():
            self._logger.warning("collector_circuit_open", op=op_name, partition=partition_key)
            return None

        retryer = AsyncRetrying(
            stop=stop_after_attempt(1 + self.max_retries),
            wait=wait_random(min=self.retry_wait_min_s, max=self.retry_wait_max_s),
            retry=retry_if_exception(_is_transient_error),
            reraise=True,
        )

        effective_has_proxy = (
            bool(self.proxy and self.proxy.strip()) if has_proxy is None else has_proxy
        )
        try:
            async for attempt in retryer:
                with attempt:
                    async with limiter:
                        result = await asyncio.wait_for(coro_factory(), timeout=self.timeout_s)
            self.last_error_was_transport = False
            breaker.record_success()
            return result
        except Exception as exc:
            is_conn_err = _is_connectivity_transport_error(
                exc,
                has_proxy=effective_has_proxy,
            )
            self.last_error_was_transport = is_conn_err
            if is_conn_err:
                self.had_transport_error_since_reset = True
            if _should_record_breaker_failure(exc):
                breaker.record_failure()
                self._logger.warning(
                    "collector_call_failed",
                    op=op_name,
                    partition=partition_key,
                    error_type=type(exc).__name__,
                    error=str(exc),
                    circuit_open=breaker.is_open,
                )
            else:
                self._logger.debug(
                    "collector_domain_miss",
                    op=op_name,
                    partition=partition_key,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
            return None

    async def _call_with_guards(
        self,
        op_name: str,
        coro_factory: Callable[[], Awaitable[T]],
    ) -> T | None:
        """Execute coro_factory under default circuit breaker, limiter, timeout, and retry."""
        return await self._call_with_partition_guards(None, op_name, coro_factory)

    async def _get_json(
        self,
        op_name: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        partition_key: str | None = None,
        client_factory: Callable[[], Awaitable[httpx.AsyncClient]] | None = None,
        has_proxy: bool | None = None,
    ) -> Any | None:
        """Perform a guarded HTTP GET request and return decoded JSON, or None on failure."""

        async def _req() -> Any:
            client = await (client_factory() if client_factory is not None else self._ensure_client())
            resp = await client.get(url, params=params, headers=headers)
            if resp.status_code >= 400:
                raise CollectorHttpError(resp.status_code, resp.text[:300])
            return resp.json()

        return await self._call_with_partition_guards(
            partition_key,
            op_name,
            _req,
            has_proxy=has_proxy,
        )

    async def _post_json(
        self,
        op_name: str,
        url: str,
        *,
        json_body: dict[str, Any],
        headers: dict[str, str] | None = None,
        partition_key: str | None = None,
        client_factory: Callable[[], Awaitable[httpx.AsyncClient]] | None = None,
        has_proxy: bool | None = None,
    ) -> Any | None:
        """Perform a guarded HTTP POST JSON request and return decoded JSON, or None on failure."""

        async def _req() -> Any:
            client = await (client_factory() if client_factory is not None else self._ensure_client())
            resp = await client.post(url, json=json_body, headers=headers)
            if resp.status_code >= 400:
                raise CollectorHttpError(resp.status_code, resp.text[:300])
            return resp.json()

        return await self._call_with_partition_guards(
            partition_key,
            op_name,
            _req,
            has_proxy=has_proxy,
        )
