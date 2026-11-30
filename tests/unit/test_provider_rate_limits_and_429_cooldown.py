from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from arb_monitor.collectors import base as collector_base
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.mapping.chain_normalizer import ChainRegistry

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
TOK = "0x6982508145454ce325ddbe47a25d4ec3d2311933"


@pytest.fixture(autouse=True)
def _reset_shared_limiters() -> None:
    collector_base._SHARED_PROVIDER_LIMITERS.clear()


def test_rate_limit_cooldown_parses_provider_windows() -> None:
    minute = collector_base.CollectorHttpError(
        429, '{"message":"Rate limit exceeded, retry in 21 minutes","code":1005}'
    )
    hour = collector_base.CollectorHttpError(429, "quota reset, retry in 2 hours")
    short = collector_base.CollectorHttpError(429, "retry in 5 seconds")
    plain = collector_base.CollectorHttpError(429, '{"message":"Rate limit exceeded"}')
    server = collector_base.CollectorHttpError(503, "retry in 10 minutes")

    assert collector_base.rate_limit_cooldown_s(minute) == pytest.approx(900.0)  # capped at 15 min
    assert collector_base.rate_limit_cooldown_s(hour) == pytest.approx(900.0)
    assert collector_base.rate_limit_cooldown_s(short) is None
    assert collector_base.rate_limit_cooldown_s(plain) is None
    assert collector_base.rate_limit_cooldown_s(server) is None


@pytest.mark.asyncio
async def test_partition_limiter_is_shared_per_provider_but_breakers_stay_per_chain() -> None:
    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))),
        owns_client=True,
        rate_limit_rps=50.0,
        provider_rate_limits={"kyberswap": 2.5},
        enable_kyberswap=True,
    )
    other = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200))),
        owns_client=True,
        rate_limit_rps=50.0,
        provider_rate_limits={"kyberswap": 2.5},
        enable_kyberswap=True,
    )
    try:
        eth_breaker, eth_limiter = collector._get_partition_guards("kyberswap:eip155:1")
        bsc_breaker, bsc_limiter = collector._get_partition_guards("kyberswap:eip155:56")
        assert eth_breaker is not bsc_breaker
        assert eth_limiter is bsc_limiter
        assert eth_limiter is not collector._limiter
        # A second collector instance in the same process/loop shares the provider quota.
        _, other_limiter = other._get_partition_guards("kyberswap:eip155:8453")
        assert other_limiter is eth_limiter
        # Different providers keep independent budgets.
        _, lifi_limiter = collector._get_partition_guards("lifi:eip155:1")
        assert lifi_limiter is not eth_limiter
    finally:
        await collector.close()
        await other.close()


@pytest.mark.asyncio
async def test_long_window_429_skips_instant_retries_and_trips_partition_breaker() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(
            429, json={"message": "Rate limit exceeded, retry in 21 minutes", "code": 1005}
        )

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=50.0,
        max_retries=2,
        failure_threshold=3,
    )
    try:
        ladder = await collector.fetch_buy_ladder(eth_chain, TOK, 6, anchor_sizes_usd=[100.0])
        assert ladder is None
        assert len(calls) == 1, "long-window 429 must not be retried instantly"
        breaker = collector._partition_breakers["lifi:eip155:1"]
        assert breaker.is_open
        assert breaker._cooldown_override_s == pytest.approx(900.0)

        # Further calls inside the cooldown window are short-circuited without a request.
        assert await collector.fetch_buy_ladder(eth_chain, TOK, 6, anchor_sizes_usd=[100.0]) is None
        assert len(calls) == 1
        assert collector.get_open_partitions() == ["dex_quote:lifi:eip155:1"]
    finally:
        await collector.close()


@pytest.mark.asyncio
async def test_short_429_window_still_retries_normally() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(429, json={"message": "Rate limit exceeded, retry in 3 seconds"})

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=50.0,
        max_retries=1,
        retry_wait_min_s=0.01,
        retry_wait_max_s=0.01,
    )
    try:
        assert await collector.fetch_buy_ladder(eth_chain, TOK, 6, anchor_sizes_usd=[100.0]) is None
        assert len(calls) == 2, "short 429 keeps the bounded retry path"
        assert collector._partition_breakers["lifi:eip155:1"]._cooldown_override_s is None
    finally:
        await collector.close()
