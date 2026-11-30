"""Unit tests for trust_env=False isolation and multi-egress pooling in collectors."""

from __future__ import annotations

import pytest

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import CEXVenueConfig


@pytest.mark.asyncio
async def test_collectors_enforce_trust_env_false_against_shell_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9999")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:9999")

    base_collector = AbstractBaseCollector(name="direct_test", proxy=None)
    client = base_collector.create_httpx_client()
    try:
        assert client._trust_env is False
    finally:
        await client.aclose()

    ccxt_client = CEXCollector._build_ccxt_client(
        CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, proxy=None)
    )
    try:
        assert ccxt_client.aiohttp_trust_env is False
    finally:
        await ccxt_client.close()


@pytest.mark.asyncio
async def test_dex_quote_collector_multiplexes_clients_by_egress_and_closes_all() -> None:
    collector = DexQuoteCollector(
        provider_proxies={
            "jupiter": "http://127.0.0.1:7897",
            "kyberswap": None,
            "lifi": None,
        },
        enable_kyberswap=True,
    )
    jup_client = await collector._ensure_client_for_provider("jupiter")
    kyber_client = await collector._ensure_client_for_provider("kyberswap")
    lifi_client = await collector._ensure_client_for_provider("lifi")

    assert jup_client is not kyber_client
    assert kyber_client is lifi_client
    assert len(collector._clients_by_proxy) == 2
    assert jup_client._trust_env is False
    assert kyber_client._trust_env is False
    assert collector.proxy_for_provider("jupiter") == "http://127.0.0.1:7897"
    assert collector.proxy_for_provider("kyberswap") is None
    assert len(jup_client._mounts) > 0
    assert len(kyber_client._mounts) == 0

    await collector.close()
    assert jup_client.is_closed is True
    assert kyber_client.is_closed is True
    assert len(collector._clients_by_proxy) == 0
