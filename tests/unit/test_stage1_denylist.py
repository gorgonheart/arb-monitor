from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.ai.analyst import AIAnalyst
from arb_monitor.collectors.bridge_lifi import LifiBridgeCollector
from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.collectors.dex_screener import DexScreenerCollector
from arb_monitor.collectors.security_goplus import GoPlusSecurityCollector
from arb_monitor.config import AppSettings, CEXVenueConfig, WebhookConfig
from arb_monitor.engine.sanity_guard import filter_noisy_stage1_quotes
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.models.market import CoarseQuote
from arb_monitor.notifier.webhook import WebhookNotifier
from arb_monitor.pipeline import MonitorPipeline
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.storage.sink import BufferedParquetSink

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
SNDKB_ADDR = "0x5555555555555555555555555555555555555555"
SOL_ADDR = "0x6666666666666666666666666666666666666666"


def test_filter_noisy_stage1_quotes_enforces_case_insensitive_denylists() -> None:
    quotes = [
        CoarseQuote(
            ts=NOW,
            canonical_id="sandisk-bstocks-tokenized-stock",
            symbol="SNDKB",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="SNDKB/USDT",
            price_usd=80.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="sandisk-bstocks-tokenized-stock",
            symbol="sndkb",
            venue_type="DEX",
            venue_name="pancakeswap",
            venue_key="pancakeswap:eip155:1",
            chain_id="eip155:1",
            pool_or_pair="0xpool_sndkb",
            price_usd=640.0,
            liquidity_usd=500_000.0,
            volume_24h_usd=500_000.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="bad-cid-token",
            symbol="OTHER",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="OTHER/USDT",
            price_usd=10.0,
        ),
        CoarseQuote(
            ts=NOW,
            canonical_id="sol-tok",
            symbol="SOL",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="SOL/USDT",
            price_usd=150.0,
        ),
    ]

    clean, dropped = filter_noisy_stage1_quotes(
        quotes,
        symbol_denylist=["SNDKB"],
        canonical_id_denylist=["BAD-CID-TOKEN"],
    )
    assert dropped == 3
    assert [q.symbol for q in clean] == ["SOL"]

    example_settings = AppSettings.from_yaml(CONFIG_PATH)
    assert "SNDKB" in example_settings.thresholds.symbol_denylist


@pytest.mark.asyncio
async def test_pipeline_stage1_denylist_blocks_sndkb_before_stage2_and_quarantine(
    tmp_path: Path,
) -> None:
    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.enabled_chains = ["eip155:1"]
    settings.cexs = [
        CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, taker_fee=0.001, rate_limit_rps=100.0)
    ]
    settings.thresholds.symbol_denylist = ["SNDKB"]
    settings.thresholds.amm_fallback_chains = []
    settings.aggregators.enable_kyberswap = True
    settings.aggregators.provider_rate_limits = {"kyberswap": 1000.0, "lifi": 1000.0}
    settings.llm.enabled = False

    mappings = [
        VenueAssetMapping(
            canonical_id="usdt",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="USDT",
            base_symbol="USDT",
            chain_id="eip155:1",
            contract_address=ETH_USDT,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="sandisk-bstocks-tokenized-stock",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="SNDKB/USDT",
            base_symbol="SNDKB",
            chain_id="eip155:1",
            contract_address=SNDKB_ADDR,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="sandisk-bstocks-tokenized-stock",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="SNDKB",
            base_symbol="SNDKB",
            chain_id="eip155:1",
            contract_address=SNDKB_ADDR,
            decimals=6,
            pool_address="0x1111111111111111111111111111111111111111",
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="sol-tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="SOL/USDT",
            base_symbol="SOL",
            chain_id="eip155:1",
            contract_address=SOL_ADDR,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="sol-tok",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="SOL",
            base_symbol="SOL",
            chain_id="eip155:1",
            contract_address=SOL_ADDR,
            decimals=6,
            pool_address="0x2222222222222222222222222222222222222222",
            wallet_status_verified=True,
        ),
    ]

    class _BinanceStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            return {
                "SNDKB/USDT": {"last": 80.0, "bid": 80.0, "ask": 80.0, "quoteVolume": 500_000.0},
                "SOL/USDT": {"last": 100.0, "bid": 100.0, "ask": 100.0, "quoteVolume": 500_000.0},
            }

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[100.0, 1000.0]], "asks": [[100.0, 1000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"cost": 50_000.0}]

        async def close(self) -> None:
            return None

    ds_pools = [
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": "0x1111111111111111111111111111111111111111",
            "baseToken": {"address": SNDKB_ADDR, "symbol": "SNDKB"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "640.0",
            "liquidity": {"usd": 500_000.0},
            "volume": {"h24": 500_000.0, "h1": 20_000.0},
        },
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": "0x2222222222222222222222222222222222222222",
            "baseToken": {"address": SOL_ADDR, "symbol": "SOL"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "125.0",
            "liquidity": {"usd": 500_000.0},
            "volume": {"h24": 500_000.0, "h1": 20_000.0},
        },
    ]

    quoted_tokens: list[str] = []

    def _quote_handler(request: httpx.Request) -> httpx.Response:
        tok_in = request.url.params["tokenIn"].lower()
        quoted_tokens.append(tok_in)
        amt = int(request.url.params["amountIn"])
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(amt * 125)), "gasUsd": "0.20"}}},
        )

    async def _mappings() -> list[VenueAssetMapping]:
        return mappings

    sink = BufferedParquetSink(tmp_path)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=reg,
        cex_collectors=[
            CEXCollector(
                settings.cexs[0],
                exchange_client=_BinanceStub(),
                chain_registry=reg,
                retry_wait_min_s=0.0,
                retry_wait_max_s=0.0,
            )
        ],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json=ds_pools)))
        ),
        dex_quote=DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_quote_handler)),
            owns_client=True,
            rate_limit_rps=1000.0,
            max_retries=0,
            enable_kyberswap=True,
            provider_rate_limits={"kyberswap": 1000.0, "lifi": 1000.0},
        ),
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(404)))
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"result": {}})))
        ),
        sink=sink,
        repo=DuckDBRepository(tmp_path, sink=sink),
        fsm=AnomalyFSM(
            cooldown_minutes=settings.fsm.cooldown_minutes,
            uncertain_cooldown_minutes=settings.fsm.uncertain_cooldown_minutes,
            spread_jump_threshold=settings.fsm.spread_jump_threshold,
            resolve_after_minutes=settings.fsm.resolve_after_minutes,
        ),
        ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=_mappings,
        clock=lambda: NOW,
    )
    summary = await pipeline.run_cycle(now_ts=NOW)
    await pipeline.close()

    assert SNDKB_ADDR.lower() not in quoted_tokens
    assert SOL_ADDR.lower() in quoted_tokens
    assert summary.quarantined_count == 0
    assert summary.handoff_snapshot_path is not None
    snap = HandoffCycleSnapshot.model_validate_json(
        Path(summary.handoff_snapshot_path).read_text(encoding="utf-8")
    )
    assert all(p.target_symbol.upper() != "SNDKB" for p in snap.all_candidates)
    assert any(p.target_symbol.upper() == "SOL" for p in snap.all_candidates)
