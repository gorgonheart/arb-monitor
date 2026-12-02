"""Base async collector with rate limiting, timeout, bounded retries, and circuit breaker."""

from __future__ import annotations

import asyncio
import json
import re
import ssl
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Literal, TypeVar

import ccxt
import httpx
import structlog
from aiolimiter import AsyncLimiter
from tenacity import AsyncRetrying, retry_if_exception, stop_after_attempt, wait_random

T = TypeVar("T")

FetchFailureReason = Literal[
    "rate_limited",
    "circuit_open",
    "timeout",
    "transport",
    "http_5xx",
    "no_route",
    "parse",
]

_FAILURE_PRECEDENCE: dict[FetchFailureReason, int] = {
    "rate_limited": 7,
    "circuit_open": 6,
    "timeout": 5,
    "transport": 4,
    "http_5xx": 3,
    "parse": 2,
    "no_route": 1,
}


def merge_failure_reasons(
    reasons: Sequence[FetchFailureReason | None],
) -> FetchFailureReason | None:
    """Return highest-precedence failure reason across concurrent/fallthrough calls."""
    best: FetchFailureReason | None = None
    best_rank = 0
    for reason in reasons:
        if reason is None:
            continue
        rank = _FAILURE_PRECEDENCE.get(reason, 0)
        if rank > best_rank:
            best = reason
            best_rank = rank
    return best


def _classify_exception(exc: BaseException) -> FetchFailureReason:
    """Classify a collector exception into a stateless FetchFailureReason."""
    if isinstance(exc, CollectorHttpError):
        if exc.status_code == 429:
            return "rate_limited"
        if exc.status_code >= 500:
            return "http_5xx"
        return "no_route"
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        if status == 429:
            return "rate_limited"
        if status >= 500:
            return "http_5xx"
        return "no_route"
    if isinstance(exc, ccxt.RateLimitExceeded):
        return "rate_limited"
    if isinstance(exc, (asyncio.TimeoutError, TimeoutError, httpx.TimeoutException, ccxt.RequestTimeout)):
        return "timeout"
    if isinstance(exc, (json.JSONDecodeError, ValueError, httpx.DecodingError)):
        return "parse"
    if isinstance(exc, (httpx.TransportError, ccxt.NetworkError, OSError)):
        return "transport"
    return "transport"

_UNSET_PROXY = object()
_SHARED_SSL_CONTEXT: ssl.SSLContext | None = None
# Upstream quotas are per provider, not per chain: every collector instance in the process
# fans out to the same account/IP quota, so the limiter must be shared across instances too.
# Keyed by (event loop, provider) because an AsyncLimiter may not be reused across loops.
_SHARED_PROVIDER_LIMITERS: dict[tuple[Any, str], AsyncLimiter] = {}

_RATE_LIMIT_WINDOW_RE = re.compile(
    r"retry in\s+(\d+(?:\.\d+)?)\s*(second|seconds|minute|minutes|hour|hours)",
    re.IGNORECASE,
)
_RATE_LIMIT_UNIT_S = {
    "second": 1.0,
    "seconds": 1.0,
    "minute": 60.0,
    "minutes": 60.0,
    "hour": 3600.0,
    "hours": 3600.0,
}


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


def rate_limit_cooldown_s(
    exc: BaseException,
    *,
    min_cooldown_s: float = 60.0,
    max_cooldown_s: float = 900.0,
) -> float | None:
    """Return the upstream-declared cooldown for a long-window HTTP 429, else None.

    Providers such as LI.FI answer ``429 {"message":"Rate limit exceeded, retry in 21 minutes"}``.
    Retrying such a response every second wastes quota and keeps renewing the ban window, so the
    caller trips the partition breaker for the advertised duration instead of retrying.
    """
    if not isinstance(exc, CollectorHttpError) or exc.status_code != 429:
        return None
    match = _RATE_LIMIT_WINDOW_RE.search(exc.message or "")
    if match is None:
        return None
    seconds = float(match.group(1)) * _RATE_LIMIT_UNIT_S[match.group(2).lower()]
    if seconds < min_cooldown_s:
        return None
    return min(seconds, max_cooldown_s)


def _has_explicit_short_retry_window(
    exc: BaseException,
    *,
    min_cooldown_s: float = 60.0,
) -> bool:
    if not isinstance(exc, CollectorHttpError) or exc.status_code != 429:
        return False
    match = _RATE_LIMIT_WINDOW_RE.search(exc.message or "")
    if match is None:
        return False
    seconds = float(match.group(1)) * _RATE_LIMIT_UNIT_S[match.group(2).lower()]
    return seconds < min_cooldown_s


class CircuitBreaker:
    """Simple consecutive-failure circuit breaker with timed recovery and 429 backoff."""

    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        rate_limit_backoff_base_s: float = 30.0,
        rate_limit_backoff_max_s: float = 900.0,
    ) -> None:
        self.failure_threshold = max(1, failure_threshold)
        self.recovery_timeout_s = max(0.0, recovery_timeout_s)
        self.rate_limit_backoff_base_s = max(1.0, rate_limit_backoff_base_s)
        self.rate_limit_backoff_max_s = max(self.rate_limit_backoff_base_s, rate_limit_backoff_max_s)
        self._failure_count = 0
        self._rate_limit_streak = 0
        self._opened_at: float | None = None
        self._cooldown_override_s: float | None = None

    @property
    def _window_s(self) -> float:
        return (
            self._cooldown_override_s
            if self._cooldown_override_s is not None
            else self.recovery_timeout_s
        )

    @property
    def is_open(self) -> bool:
        """Return True while the breaker is tripped and recovery timeout has not elapsed."""
        if self._opened_at is None:
            return False
        if (time.monotonic() - self._opened_at) >= self._window_s:
            return False
        return True

    def allow_request(self) -> bool:
        """Return True if a request is permitted by the breaker."""
        return not self.is_open

    def record_success(self) -> None:
        """Reset failure and rate-limit streak counters after a successful call."""
        self._failure_count = 0
        self._rate_limit_streak = 0
        self._opened_at = None
        self._cooldown_override_s = None

    def record_failure(self) -> None:
        """Increment failures and trip the breaker once threshold is reached."""
        self._failure_count += 1
        if self._failure_count >= self.failure_threshold:
            self._opened_at = time.monotonic()

    def trip(self, cooldown_s: float) -> None:
        """Open the breaker immediately for an upstream-requested cooldown window."""
        self._failure_count = self.failure_threshold
        self._opened_at = time.monotonic()
        self._cooldown_override_s = max(0.0, cooldown_s)

    def record_rate_limit(self, explicit_cooldown_s: float | None = None) -> float:
        """Trip the breaker for an explicit or exponentially escalating 429 backoff window."""
        if explicit_cooldown_s is not None:
            self.trip(explicit_cooldown_s)
            return explicit_cooldown_s
        self._rate_limit_streak += 1
        backoff_s = min(
            self.rate_limit_backoff_max_s,
            self.rate_limit_backoff_base_s * (2 ** (self._rate_limit_streak - 1)),
        )
        self.trip(backoff_s)
        return backoff_s

    def reset(self) -> None:
        """Reset failure counter and close the circuit breaker immediately."""
        self._failure_count = 0
        self._rate_limit_streak = 0
        self._opened_at = None
        self._cooldown_override_s = None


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
        provider_rate_limits: dict[str, float] | None = None,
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
        self.provider_rate_limits: dict[str, float] = {
            str(k).strip().lower(): max(0.1, float(v))
            for k, v in (provider_rate_limits or {}).items()
            if str(k).strip()
        }

        self._limiter = self._make_limiter()
        self.circuit_breaker = CircuitBreaker(
            failure_threshold=failure_threshold,
            recovery_timeout_s=recovery_timeout_s,
        )
        self._partition_breakers: dict[str, CircuitBreaker] = {}
        self._provider_limiters: dict[str, AsyncLimiter] = {}
        self.last_error_was_transport: bool = False
        self.had_transport_error_since_reset: bool = False
        self.cycle_429_count: int = 0
        self.cycle_cooldown_count: int = 0
        self.cycle_call_failed_count: int = 0
        self._logger = structlog.get_logger().bind(collector=name)
        self._client = client
        self._owns_client = (client is None) if owns_client is None else owns_client

    def _make_limiter(self, rps: float | None = None) -> AsyncLimiter:
        effective = self.rate_limit_rps if rps is None else max(0.1, rps)
        if effective >= 1.0:
            return AsyncLimiter(max_rate=effective, time_period=1.0)
        return AsyncLimiter(max_rate=1.0, time_period=1.0 / effective)

    def _provider_limiter(self, provider: str) -> AsyncLimiter:
        """Return the process-wide limiter for an upstream quota domain.

        Partition keys are ``provider:chain`` (chain-isolated breakers), but upstream quotas are
        per provider across all chains and across collector instances — so the limiter is shared.
        """
        key = provider.strip().lower()
        if not key:
            return self._limiter
        limiter = self._provider_limiters.get(key)
        if limiter is not None:
            return limiter
        loop = asyncio.get_running_loop()
        shared_key = (loop, key)
        limiter = _SHARED_PROVIDER_LIMITERS.get(shared_key)
        if limiter is None:
            limiter = self._make_limiter(self.provider_rate_limits.get(key))
            if len(_SHARED_PROVIDER_LIMITERS) > 64:
                for stale in [k for k in _SHARED_PROVIDER_LIMITERS if k[0].is_closed()]:
                    del _SHARED_PROVIDER_LIMITERS[stale]
            _SHARED_PROVIDER_LIMITERS[shared_key] = limiter
        self._provider_limiters[key] = limiter
        return limiter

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
        # Breakers stay chain-isolated; limiters are shared per upstream provider quota.
        limiter = self._provider_limiter(partition_key.split(":", 1)[0])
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

    def reset_cycle_telemetry_counters(self) -> None:
        """Reset per-cycle 429, cooldown, and call-failed telemetry counters."""
        self.cycle_429_count = 0
        self.cycle_cooldown_count = 0
        self.cycle_call_failed_count = 0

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

    async def _call_with_partition_guards_result(
        self,
        partition_key: str | None,
        op_name: str,
        coro_factory: Callable[[], Awaitable[T]],
        *,
        has_proxy: bool | None = None,
    ) -> tuple[T | None, FetchFailureReason | None]:
        """Execute coro_factory under partition guards and return (result, failure_reason)."""
        breaker, limiter = self._get_partition_guards(partition_key)
        if not breaker.allow_request():
            self.cycle_cooldown_count += 1
            self._logger.warning("collector_circuit_open", op=op_name, partition=partition_key)
            return None, "circuit_open"

        retryer = AsyncRetrying(
            stop=stop_after_attempt(1 + self.max_retries),
            wait=wait_random(min=self.retry_wait_min_s, max=self.retry_wait_max_s),
            retry=retry_if_exception(
                lambda exc: _is_transient_error(exc) and rate_limit_cooldown_s(exc) is None
            ),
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
            return result, None
        except Exception as exc:
            reason = _classify_exception(exc)
            if reason == "rate_limited":
                self.cycle_429_count += 1
            is_conn_err = _is_connectivity_transport_error(
                exc,
                has_proxy=effective_has_proxy,
            )
            self.last_error_was_transport = is_conn_err
            if is_conn_err:
                self.had_transport_error_since_reset = True
            cooldown_s = rate_limit_cooldown_s(exc)
            if _should_record_breaker_failure(exc):
                breaker.record_failure()
                applied_cooldown_s: float | None = None
                if cooldown_s is not None:
                    applied_cooldown_s = breaker.record_rate_limit(cooldown_s)
                elif reason == "rate_limited" and not _has_explicit_short_retry_window(exc):
                    applied_cooldown_s = breaker.record_rate_limit(None)
                else:
                    self.cycle_call_failed_count += 1
                self._logger.warning(
                    "collector_rate_limit_cooldown" if applied_cooldown_s is not None else "collector_call_failed",
                    op=op_name,
                    partition=partition_key,
                    error_type=type(exc).__name__,
                    error=str(exc),
                    circuit_open=breaker.is_open,
                    **({"cooldown_s": round(applied_cooldown_s, 1)} if applied_cooldown_s is not None else {}),
                )
            else:
                self._logger.debug(
                    "collector_domain_miss",
                    op=op_name,
                    partition=partition_key,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
            return None, reason

    async def _call_with_partition_guards(
        self,
        partition_key: str | None,
        op_name: str,
        coro_factory: Callable[[], Awaitable[T]],
        *,
        has_proxy: bool | None = None,
    ) -> T | None:
        """Execute coro_factory under partition-isolated breaker, limiter, timeout, and retry."""
        result, _ = await self._call_with_partition_guards_result(
            partition_key,
            op_name,
            coro_factory,
            has_proxy=has_proxy,
        )
        return result

    async def _call_with_guards(
        self,
        op_name: str,
        coro_factory: Callable[[], Awaitable[T]],
    ) -> T | None:
        """Execute coro_factory under default circuit breaker, limiter, timeout, and retry."""
        return await self._call_with_partition_guards(None, op_name, coro_factory)

    async def _get_json_with_reason(
        self,
        op_name: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        partition_key: str | None = None,
        client_factory: Callable[[], Awaitable[httpx.AsyncClient]] | None = None,
        has_proxy: bool | None = None,
    ) -> tuple[Any | None, FetchFailureReason | None]:
        """Perform a guarded HTTP GET request and return (decoded_json, failure_reason)."""

        async def _req() -> Any:
            client = await (client_factory() if client_factory is not None else self._ensure_client())
            resp = await client.get(url, params=params, headers=headers)
            if resp.status_code >= 400:
                raise CollectorHttpError(resp.status_code, resp.text[:300])
            return resp.json()

        return await self._call_with_partition_guards_result(
            partition_key,
            op_name,
            _req,
            has_proxy=has_proxy,
        )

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
        payload, _ = await self._get_json_with_reason(
            op_name,
            url,
            params=params,
            headers=headers,
            partition_key=partition_key,
            client_factory=client_factory,
            has_proxy=has_proxy,
        )
        return payload

    async def _post_json_with_reason(
        self,
        op_name: str,
        url: str,
        *,
        json_body: dict[str, Any],
        headers: dict[str, str] | None = None,
        partition_key: str | None = None,
        client_factory: Callable[[], Awaitable[httpx.AsyncClient]] | None = None,
        has_proxy: bool | None = None,
    ) -> tuple[Any | None, FetchFailureReason | None]:
        """Perform a guarded HTTP POST JSON request and return (decoded_json, failure_reason)."""

        async def _req() -> Any:
            client = await (client_factory() if client_factory is not None else self._ensure_client())
            resp = await client.post(url, json=json_body, headers=headers)
            if resp.status_code >= 400:
                raise CollectorHttpError(resp.status_code, resp.text[:300])
            return resp.json()

        return await self._call_with_partition_guards_result(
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
        payload, _ = await self._post_json_with_reason(
            op_name,
            url,
            json_body=json_body,
            headers=headers,
            partition_key=partition_key,
            client_factory=client_factory,
            has_proxy=has_proxy,
        )
        return payload
