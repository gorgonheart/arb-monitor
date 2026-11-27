from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import ccxt
import pytest

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.config import CEXVenueConfig
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping

NOW = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone.utc)


def test_build_ccxt_client_omits_credentials_when_requires_auth_false() -> None:
    cfg = CEXVenueConfig(
        id="aster",
        ccxt_id="aster",
        venue_class="HYBRID_DEX",
        requires_auth=False,
        api_key="should-ignore",
        api_secret="should-ignore",
        password="should-ignore",
    )
    client = CEXCollector._build_ccxt_client(cfg)
    assert not getattr(client, "apiKey", None)
    assert not getattr(client, "secret", None)
    assert not getattr(client, "password", None)


@pytest.mark.asyncio
async def test_fetch_coarse_quotes_uses_spot_params_for_hyperliquid_and_aster() -> None:
    recorded_params: list[Any] = []

    class _SpotParamsExchange:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            recorded_params.append(params)
            return {
                "SOL/USDC": {
                    "last": 150.0,
                    "bid": 149.9,
                    "ask": 150.1,
                    "quoteVolume": 1_000_000.0,
                }
            }

        async def close(self) -> None:
            return None

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    mapping = VenueAssetMapping(
        canonical_id="solana",
        venue_type="CEX",
        venue_name="hyperliquid",
        venue_symbol="SOL",
        base_symbol="SOL",
        chain_id="solana:mainnet",
        contract_address="So11111111111111111111111111111111111111112",
        decimals=9,
    )
    cfg = CEXVenueConfig(
        id="hyperliquid",
        ccxt_id="hyperliquid",
        venue_class="HYBRID_DEX",
        requires_auth=False,
    )
    collector = CEXCollector(cfg, exchange_client=_SpotParamsExchange(), chain_registry=reg)
    quotes = await collector.fetch_coarse_quotes([mapping], now_ts=NOW)

    assert recorded_params == [{"type": "spot"}]
    assert len(quotes) == 1
    assert quotes[0].price_usd == pytest.approx(150.0)


@pytest.mark.asyncio
async def test_hyperliquid_ohlcv_turnover_fallback_and_unavailable_guard() -> None:
    recent_ms = int((NOW - timedelta(minutes=5)).timestamp() * 1000)

    class _HyperliquidStub:
        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[100.5, 10.0]], "asks": [[101.0, 10.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            raise ccxt.ArgumentsRequired("private userFills requires walletAddress")

        async def fetch_ohlcv(self, symbol: str, timeframe: str = "15m", limit: int = 2) -> list[list[Any]]:
            assert timeframe == "15m"
            return [[recent_ms, 100.0, 102.0, 99.0, 101.0, 50.0]]

        async def close(self) -> None:
            return None

    cfg = CEXVenueConfig(
        id="hyperliquid",
        ccxt_id="hyperliquid",
        venue_class="HYBRID_DEX",
        requires_auth=False,
    )
    collector = CEXCollector(cfg, exchange_client=_HyperliquidStub(), retry_wait_min_s=0.0, retry_wait_max_s=0.0)

    for _ in range(5):
        usd_book, raw_book, vol_15m = await collector.fetch_raw_orderbook_and_vol15m(
            "SOL/USDC", quote_usd_rate=1.0, now_ts=NOW
        )
        assert usd_book is not None
        assert raw_book is not None
        assert vol_15m == pytest.approx(5050.0)
        assert collector.last_vol15m_verified["SOL/USDC"] is True
        assert collector.circuit_breaker.is_open is False

    class _NoTradesOrOhlcvStub:
        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[100.5, 10.0]], "asks": [[101.0, 10.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            raise ccxt.ArgumentsRequired("private")

        async def fetch_ohlcv(self, symbol: str, timeframe: str = "15m", limit: int = 2) -> list[list[Any]]:
            raise ccxt.NotSupported("ohlcv unsupported")

        async def close(self) -> None:
            return None

    collector_unavail = CEXCollector(
        cfg, exchange_client=_NoTradesOrOhlcvStub(), retry_wait_min_s=0.0, retry_wait_max_s=0.0
    )
    usd_book2, _, vol2 = await collector_unavail.fetch_raw_orderbook_and_vol15m(
        "SOL/USDC", quote_usd_rate=1.0, now_ts=NOW
    )
    assert usd_book2 is not None
    assert vol2 == pytest.approx(0.0)
    assert collector_unavail.last_vol15m_verified["SOL/USDC"] is False
    assert collector_unavail.circuit_breaker.is_open is False


@pytest.mark.asyncio
async def test_hybrid_dex_wallet_status_refresh_enriches_hyperliquid_networks() -> None:
    class _HyperliquidSpotMetaStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {
                "USDC": {
                    "id": "USDC",
                    "code": "USDC",
                    "networks": None,
                    "info": {"name": "USDC", "weiDecimals": 8},
                }
            }

        async def load_markets(self) -> dict[str, Any]:
            return {
                "HYPE/USDC": {
                    "symbol": "HYPE/USDC",
                    "base": "HYPE",
                    "quote": "USDC",
                    "baseName": "HYPE",
                    "spot": True,
                }
            }

        async def close(self) -> None:
            return None

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    cfg = CEXVenueConfig(
        id="hyperliquid",
        ccxt_id="hyperliquid",
        venue_class="HYBRID_DEX",
        requires_auth=False,
    )
    collector = CEXCollector(cfg, exchange_client=_HyperliquidSpotMetaStub(), chain_registry=reg)
    await collector._maybe_refresh_wallet_status()

    states = collector.get_wallet_network_states()
    assert ("USDC", "eip155:42161") in states
    arb_usdc = states[("USDC", "eip155:42161")]
    assert arb_usdc.withdraw_fee_tokens == pytest.approx(1.0)
    assert arb_usdc.min_withdraw_tokens == pytest.approx(5.0)
    assert arb_usdc.verified is True
