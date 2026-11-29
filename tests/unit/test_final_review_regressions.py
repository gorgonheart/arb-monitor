from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import ccxt
import httpx
import pytest
import respx

from arb_monitor.ai import AIAnalyst
from arb_monitor.collectors import (
    CEXCollector,
    DexQuoteCollector,
    DexScreenerCollector,
    GoPlusSecurityCollector,
    LifiBridgeCollector,
)
from arb_monitor.config import AppSettings, CEXVenueConfig, LLMConfig, WebhookConfig
from arb_monitor.engine import compute_stability_metrics, scan_coarse_candidates
from arb_monitor.mapping import ChainRegistry
from arb_monitor.models import (
    AIDiligenceResult,
    AnomalyCandidate,
    CapacityProfile,
    ChainInfo,
    CoarseQuote,
    QuoteTokenInfo,
    RawSpreadCandidate,
    SpreadSimulation,
    StabilityMetrics,
    VenueAssetMapping,
)
from arb_monitor.notifier import WebhookNotifier, format_feishu_card, format_telegram_markdown
from arb_monitor.pipeline import (
    MonitorPipeline,
    _derive_quote_usd_rate,
    _expand_cex_mapping_symbols,
)
from arb_monitor.state import AnomalyFSM, AnomalyState
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
NOW = datetime(2026, 11, 26, 12, 0, 0, tzinfo=timezone.utc)

BASE_CHAIN = ChainInfo(
    chain_id="eip155:8453",
    name="Base",
    aliases=["BASE"],
    dexscreener_id="base",
    geckoterminal_id="base",
    goplus_chain_id="8453",
    lifi_chain_id=8453,
    quote_token=QuoteTokenInfo(
        symbol="USDC",
        address="0x833589fcd6edb6e08f4c7c32d4f71b54bda02913",
        decimals=6,
    ),
)

SOL_CHAIN = ChainInfo(
    chain_id="solana:mainnet",
    name="Solana",
    aliases=["SOL"],
    dexscreener_id="solana",
    geckoterminal_id="solana",
    goplus_chain_id="solana",
    lifi_chain_id=1151111081099710,
    quote_token=QuoteTokenInfo(
        symbol="USDC",
        address="EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        decimals=6,
    ),
)


class _MultiMarketExchange:
    def __init__(self, *, raise_auth_on_currencies: bool = False) -> None:
        self.raise_auth_on_currencies = raise_auth_on_currencies

    async def fetch_currencies(self) -> dict[str, Any]:
        if self.raise_auth_on_currencies:
            raise ccxt.AuthenticationError("key required")
        return {
            "ARB": {
                "code": "ARB",
                "deposit": True,
                "withdraw": True,
                "networks": {
                    "ARBITRUM": {
                        "network": "ARBITRUM",
                        "contractAddress": "0x912ce59144191c1204e64559fe8253a0e49e6548",
                        "decimals": 18,
                        "deposit": True,
                        "withdraw": True,
                    }
                },
            }
        }

    async def load_markets(self) -> dict[str, Any]:
        return {
            "ARB/USDT:USDT": {
                "symbol": "ARB/USDT:USDT",
                "base": "ARB",
                "quote": "USDT",
                "active": True,
                "spot": False,
                "swap": True,
                "future": False,
            },
            "ARB/USDT": {
                "symbol": "ARB/USDT",
                "base": "ARB",
                "quote": "USDT",
                "active": True,
                "spot": True,
                "swap": False,
                "future": False,
            },
            "ARB/USDC": {
                "symbol": "ARB/USDC",
                "base": "ARB",
                "quote": "USDC",
                "active": True,
                "spot": True,
                "swap": False,
                "future": False,
            },
            "ARB/BTC": {
                "symbol": "ARB/BTC",
                "base": "ARB",
                "quote": "BTC",
                "active": True,
                "spot": True,
                "swap": False,
                "future": False,
            },
        }

    async def fetch_tickers(self) -> dict[str, Any]:
        return {
            "BTC/USDT": {"last": 100_000.0, "bid": 99_990.0, "ask": 100_010.0, "quoteVolume": 1e9},
            "ARB/USDT:USDT": {"last": 9.99, "bid": 9.98, "ask": 10.0, "quoteVolume": 9_000_000.0},
            "ARB/USDT": {"last": 1.00, "bid": 0.999, "ask": 1.001, "quoteVolume": 2_000_000.0},
            "ARB/USDC": {"last": 1.01, "bid": 1.009, "ask": 1.011, "quoteVolume": 1_000_000.0},
            "ARB/BTC": {"last": 0.0000102, "bid": 0.0000101, "ask": 0.0000103, "quoteVolume": 5.0},
        }

    async def close(self) -> None:
        return None


@pytest.mark.asyncio
async def test_ccxt_load_markets_ignores_swap_symbols_and_expands_multi_quote_spot_pairs(
    tmp_path: Path,
) -> None:
    cfg = CEXVenueConfig(id="gate", ccxt_id="gateio", rate_limit_rps=20.0, timeout_s=2.0)
    exchange = _MultiMarketExchange(raise_auth_on_currencies=True)
    collector = CEXCollector(cfg, exchange_client=exchange, chain_registry=CHAIN_REGISTRY)

    # Guarded fetch_currencies catches AuthenticationError without tripping circuit breaker.
    currencies = await collector.fetch_currencies_guarded()
    assert currencies is None
    assert collector.circuit_breaker.is_open is False

    # Bare symbol mapping scans spot candidate pairs and caches quote USD rates.
    bare_mapping = VenueAssetMapping(
        canonical_id="arbitrum",
        venue_type="CEX",
        venue_name="gate",
        venue_symbol="ARB",
        base_symbol="ARB",
        chain_id="eip155:42161",
        contract_address="0x912ce59144191c1204e64559fe8253a0e49e6548",
    )
    quotes = await collector.fetch_coarse_quotes([bare_mapping], now_ts=NOW)
    pairs = {q.pool_or_pair: q for q in quotes}
    assert set(pairs.keys()) == {"ARB/USDT", "ARB/USDC", "ARB/BTC"}
    assert "ARB/USDT:USDT" not in pairs
    assert pairs["ARB/BTC"].price_usd == pytest.approx(1.02)
    assert collector.last_quote_usd_rates["BTC"] == pytest.approx(100_000.0)

    # _derive_quote_usd_rate uses collector rates for BTC and returns 0.0 (not 1.0) for unknown FOO.
    assert _derive_quote_usd_rate("ARB/BTC", collector.last_quote_usd_rates, quotes) == pytest.approx(
        100_000.0
    )
    assert _derive_quote_usd_rate("ARB/FOO", collector.last_quote_usd_rates, quotes) == 0.0

    # Stage 0 _fetch_live_mappings skips "ARB/USDT:USDT" without ValueError and expands all 3 spot pairs.
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="gate", ccxt_id="gateio", enabled=True)],
        enabled_chains=["eip155:42161"],
    )
    settings.storage.data_dir = str(tmp_path)
    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    live_exchange = _MultiMarketExchange(raise_auth_on_currencies=False)
    live_collector = CEXCollector(
        settings.cexs[0],
        exchange_client=live_exchange,
        chain_registry=CHAIN_REGISTRY,
    )
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[live_collector],
        dex_screener=DexScreenerCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[])))),
        dex_quote=DexQuoteCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404)))),
        bridge_collector=LifiBridgeCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404)))),
        goplus_collector=GoPlusSecurityCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"result": {}})))),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
    )

    with respx.mock(assert_all_called=False) as mock:
        mock.get("https://api.coingecko.com/api/v3/coins/list").mock(
            return_value=httpx.Response(
                200,
                json=[
                    {
                        "id": "arbitrum",
                        "symbol": "arb",
                        "name": "Arbitrum",
                        "platforms": {"arbitrum-one": "0x912ce59144191c1204e64559fe8253a0e49e6548"},
                    }
                ],
            )
        )
        mock.get("https://li.quest/v1/tokens").mock(
            return_value=httpx.Response(
                200,
                json={
                    "tokens": {
                        "42161": [
                            {
                                "address": "0x912ce59144191c1204e64559fe8253a0e49e6548",
                                "symbol": "ARB",
                                "decimals": 18,
                                "name": "Arbitrum",
                            }
                        ]
                    }
                },
            )
        )
        expanded = await pipeline._fetch_live_mappings()

    cex_symbols = [m.venue_symbol for m in expanded if m.venue_type == "CEX" and m.venue_name == "gate"]
    assert set(cex_symbols) == {"ARB/USDT", "ARB/USDC", "ARB/BTC"}
    assert "ARB/USDT:USDT" not in cex_symbols

    # _expand_cex_mapping_symbols supports both str and list[str]
    str_expanded = _expand_cex_mapping_symbols([bare_mapping], {"gate": {"ARB": "ARB/USDC"}})
    assert [m.venue_symbol for m in str_expanded] == ["ARB/USDC"]

    # Check _build_ccxt_client sets defaultType: spot
    built_client = CEXCollector._build_ccxt_client(cfg)
    assert built_client.options.get("defaultType") == "spot"
    await built_client.close()
    await pipeline.close()
    await collector.close()


@pytest.mark.asyncio
async def test_lifi_bridge_collector_uses_solana_base58_placeholder_on_cross_family_routes() -> None:
    collector = LifiBridgeCollector(base_url="https://li.quest/v1", rate_limit_rps=50.0, max_retries=0)
    captured_params: list[dict[str, str]] = []

    with respx.mock(assert_all_called=True) as mock:
        def _handle(request: httpx.Request) -> httpx.Response:
            params = dict(request.url.params)
            captured_params.append(params)
            from_addr = params.get("fromAddress", "")
            to_addr = params.get("toAddress", "")
            from_chain = params.get("fromChain", "")
            to_chain = params.get("toChain", "")
            if from_chain == "1151111081099710" and from_addr.startswith("0x"):
                return httpx.Response(400, json={"message": "invalid solana fromAddress"})
            if to_chain == "1151111081099710" and (not to_addr or to_addr.startswith("0x")):
                return httpx.Response(400, json={"message": "invalid solana toAddress"})
            if to_chain == "8453" and not to_addr.startswith("0x"):
                return httpx.Response(400, json={"message": "invalid evm toAddress"})
            return httpx.Response(
                200,
                json={
                    "estimate": {
                        "toAmount": params["fromAmount"],
                        "feeCosts": [{"amountUSD": "1.0"}],
                        "gasCosts": [{"amountUSD": "0.5"}],
                        "executionDuration": 60,
                    }
                },
            )

        mock.get("https://li.quest/v1/quote").mock(side_effect=_handle)

        sol_to_base = await collector.fetch_bridge_ladder(
            SOL_CHAIN,
            BASE_CHAIN,
            from_token="SolMint111111111111111111111111111111111111",
            to_token="0x1111111111111111111111111111111111111111",
            from_decimals=6,
            to_decimals=6,
            anchor_token_amounts=[100.0],
        )
        assert sol_to_base is not None

        base_to_sol = await collector.fetch_bridge_ladder(
            BASE_CHAIN,
            SOL_CHAIN,
            from_token="0x1111111111111111111111111111111111111111",
            to_token="SolMint111111111111111111111111111111111111",
            from_decimals=6,
            to_decimals=6,
            anchor_token_amounts=[100.0],
        )
        assert base_to_sol is not None

    assert len(captured_params) == 2
    assert not captured_params[0]["fromAddress"].startswith("0x")
    assert len(captured_params[0]["fromAddress"]) >= 32
    assert captured_params[0]["toAddress"].startswith("0x")

    assert captured_params[1]["fromAddress"].startswith("0x")
    assert not captured_params[1]["toAddress"].startswith("0x")
    assert len(captured_params[1]["toAddress"]) >= 32
    await collector.close()


@pytest.mark.asyncio
async def test_stage2_5000_tier_succeeds_when_stage2_buy_price_beats_stage1_ref_price(
    tmp_path: Path,
) -> None:
    # Stage 1 ref_price = $1.00 (5000 / 1.00 = 5000 tokens),
    # while Stage 2 buy book fills $5,000 at $0.98 (~5102.04 tokens) ->
    # Wave 2 bridge/sell DEX ladders must include headroom above 5102.04 tokens!
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", taker_fee=0.0, enabled=True)],
        enabled_chains=["eip155:8453", "solana:mainnet"],
    )
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.min_duration_minutes = 1

    base_addr = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    sol_addr = "So1Token11111111111111111111111111111111111"

    class _CheapAskExchange:
        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {
                "bids": [[0.97, 20_000.0]],
                "asks": [[0.98, 20_000.0]],
            }

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"timestamp": int(NOW.timestamp() * 1000), "cost": 50_000.0}]

        async def close(self) -> None:
            return None

    def _dex_quote_handler(request: httpx.Request) -> httpx.Response:
        params = request.url.params
        if request.url.host in {"lite-api.jup.ag", "quote-api.jup.ag"}:
            in_mint = params.get("inputMint", "")
            amt_raw = int(params.get("amount", "0"))
            if in_mint == SOL_CHAIN.quote_token.address:
                # Buy on Solana at $0.98/token -> out_tokens = usd / 0.98
                usd_in = amt_raw / 1e6
                out_raw = int(round((usd_in / 0.98) * 1e6))
            else:
                # Sell on Solana at $1.35/token
                tokens_in = amt_raw / 1e6
                out_raw = int(round((tokens_in * 1.35) * 1e6))
            return httpx.Response(200, json={"outAmount": str(out_raw), "prioritizationFeeUsd": 0.05})

        # Base LI.FI sell quote at $1.35/token
        from_amt = int(params.get("fromAmount", "0"))
        tokens_in = from_amt / 1e18
        out_raw = int(round((tokens_in * 1.35) * 1e6))
        return httpx.Response(
            200,
            json={"estimate": {"toAmount": str(out_raw), "gasCosts": [{"amountUSD": "0.10"}]}},
        )

    def _bridge_handler(request: httpx.Request) -> httpx.Response:
        from_amt = int(request.url.params.get("fromAmount", "0"))
        # 1:1 bridge in 6-dec -> 18-dec tokens with 99% arrival
        tokens_in = from_amt / 1e6
        to_raw = int(round((tokens_in * 0.99) * 1e18))
        return httpx.Response(
            200,
            json={
                "estimate": {
                    "toAmount": str(to_raw),
                    "feeCosts": [{"amountUSD": "1.0"}],
                    "gasCosts": [{"amountUSD": "0.5"}],
                    "executionDuration": 60,
                }
            },
        )

    def _goplus_handler(request: httpx.Request) -> httpx.Response:
        addr = request.url.params.get("contract_addresses", "")
        return httpx.Response(200, json={"result": {addr: {"buy_tax": "0", "sell_tax": "0", "is_honeypot": "0"}}})

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    cex_collector = CEXCollector(
        settings.cexs[0],
        exchange_client=_CheapAskExchange(),
        chain_registry=CHAIN_REGISTRY,
        max_retries=0,
    )
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[cex_collector],
        dex_screener=DexScreenerCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))), owns_client=True),
        dex_quote=DexQuoteCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_quote_handler)), owns_client=True, max_retries=0),
        bridge_collector=LifiBridgeCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(_bridge_handler)), owns_client=True, max_retries=0),
        goplus_collector=GoPlusSecurityCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(_goplus_handler)), owns_client=True, max_retries=0),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
    )
    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address=base_addr,
            decimals=18,
            withdraw_enabled=True,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address=base_addr,
            decimals=18,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="solana:mainnet",
            contract_address=sol_addr,
            decimals=6,
        ),
    ]

    # Case A: CEX_DEX where Stage 1 ref_price = 1.00, Stage 2 CEX ask fills at $0.98 (~5102 tokens)
    cex_buy_q = CoarseQuote(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        venue_type="CEX",
        venue_name="binance",
        venue_key="binance",
        pool_or_pair="TOK/USDT",
        price_usd=1.00,
        ask_usd=1.00,
        volume_24h_usd=500_000.0,
        withdraw_ok=True,
    )
    base_sell_q = CoarseQuote(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        venue_type="DEX",
        venue_name="aerodrome",
        venue_key="aerodrome:eip155:8453",
        chain_id="eip155:8453",
        pool_or_pair="0xpool",
        price_usd=1.35,
        volume_24h_usd=100_000.0,
        liquidity_usd=200_000.0,
    )
    sol_buy_q = CoarseQuote(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        venue_type="DEX",
        venue_name="raydium",
        venue_key="raydium:solana:mainnet",
        chain_id="solana:mainnet",
        pool_or_pair="SolPool",
        price_usd=1.00,
        volume_24h_usd=100_000.0,
        liquidity_usd=200_000.0,
    )

    await sink.enqueue_coarse_quotes([cex_buy_q, base_sell_q, sol_buy_q])

    cex_dex_cand = RawSpreadCandidate(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        buy_quote=cex_buy_q,
        sell_quote=base_sell_q,
        route_type="CEX_DEX",
        transfer_chain_id="eip155:8453",
        dest_chain_id="eip155:8453",
        raw_spread_pct=0.35,
    )
    await pipeline._evaluate_candidate(cex_dex_cand, [cex_buy_q, base_sell_q], NOW, set())

    cross_cand = RawSpreadCandidate(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        buy_quote=sol_buy_q,
        sell_quote=base_sell_q,
        route_type="DEX_DEX_CROSSCHAIN",
        transfer_chain_id="solana:mainnet",
        dest_chain_id="eip155:8453",
        raw_spread_pct=0.35,
    )
    await pipeline._evaluate_candidate(cross_cand, [sol_buy_q, base_sell_q], NOW, set())

    rows = repo.query_verified_anomalies(limit=10)
    assert rows.height == 2
    assert rows["optimal_size_usd"].to_list() == [5000.0, 5000.0]
    await pipeline.close()


def test_stability_calc_and_fsm_handle_mixed_naive_and_aware_timestamps() -> None:
    naive_now = datetime(2026, 11, 26, 12, 5, 0)
    aware_now = datetime(2026, 11, 26, 12, 5, 0, tzinfo=timezone.utc)

    # Mix naive and aware timestamps in stability calculation
    series = [
        (datetime(2026, 11, 26, 12, 3, 15), 0.25),  # naive
        (datetime(2026, 11, 26, 12, 4, 20, tzinfo=timezone.utc), 0.24),  # aware
        (datetime(2026, 11, 26, 12, 5, 10), 0.23),  # naive
    ]
    metrics = compute_stability_metrics(
        spread_series=series,
        now_ts=aware_now,
        buy_vol_15m_usd=10_000.0,
        sell_vol_15m_usd=10_000.0,
        optimal_size_usd=500.0,
        coarse_threshold_pct=0.15,
    )
    assert metrics.consecutive_duration_min == 3

    # Mix naive and aware timestamps in AnomalyFSM
    fsm = AnomalyFSM(cooldown_minutes=30.0, resolve_after_minutes=5.0)
    key = ("tok", "binance", "raydium:solana:mainnet")
    d1 = fsm.evaluate_candidate(key, 0.25, naive_now)
    assert d1.should_invoke_ai is True
    fsm.record_ai_outcome(key, "OPPORTUNITY", 0.25, aware_now)
    d2 = fsm.evaluate_candidate(key, 0.25, naive_now + timedelta(minutes=2))
    assert d2.should_invoke_ai is False
    assert d2.state == AnomalyState.COOLDOWN
    resolved = fsm.mark_missing_resolved(set(), naive_now + timedelta(minutes=8))
    assert resolved == [key]

    # Mix naive and aware timestamps in coarse_scanner
    mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="eip155:8453",
            contract_address="0x1111111111111111111111111111111111111111",
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="solana:mainnet",
            contract_address="SolTok1111111111111111111111111111111111111",
        ),
    ]
    q_naive = CoarseQuote(
        ts=naive_now,
        canonical_id="tok",
        symbol="TOK",
        venue_type="DEX",
        venue_name="aerodrome",
        venue_key="aerodrome:eip155:8453",
        chain_id="eip155:8453",
        pool_or_pair="0xpool",
        price_usd=1.0,
        volume_24h_usd=50_000.0,
        liquidity_usd=20_000.0,
    )
    q_aware = CoarseQuote(
        ts=aware_now + timedelta(seconds=10),
        canonical_id="tok",
        symbol="TOK",
        venue_type="DEX",
        venue_name="raydium",
        venue_key="raydium:solana:mainnet",
        chain_id="solana:mainnet",
        pool_or_pair="SolPool",
        price_usd=1.30,
        volume_24h_usd=50_000.0,
        liquidity_usd=20_000.0,
    )
    cands = scan_coarse_candidates([q_naive, q_aware], mappings)
    assert len(cands) == 1
    assert cands[0].ts.tzinfo == timezone.utc


@pytest.mark.asyncio
async def test_crosschain_dual_goplus_merge_and_unavailable_audit_flag(tmp_path: Path) -> None:
    base_addr = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    sol_addr = "SolScam111111111111111111111111111111111111"

    settings = AppSettings(enabled_chains=["eip155:8453", "solana:mainnet"])
    settings.storage.data_dir = str(tmp_path)
    settings.thresholds.min_duration_minutes = 1

    def _dex_quote_handler(request: httpx.Request) -> httpx.Response:
        if request.url.host in {"lite-api.jup.ag", "quote-api.jup.ag"}:
            amt_raw = int(request.url.params.get("amount", "0"))
            return httpx.Response(200, json={"outAmount": str(amt_raw), "prioritizationFeeUsd": 0.05})
        amt_raw = int(request.url.params.get("fromAmount", "0"))
        out_raw = int(round((amt_raw / 1e18) * 1.35 * 1e6))
        return httpx.Response(200, json={"estimate": {"toAmount": str(out_raw), "gasCosts": [{"amountUSD": "0.10"}]}})

    def _bridge_handler(request: httpx.Request) -> httpx.Response:
        amt_raw = int(request.url.params.get("fromAmount", "0"))
        to_raw = int(round((amt_raw / 1e6) * 0.99 * 1e18))
        return httpx.Response(200, json={"estimate": {"toAmount": str(to_raw), "feeCosts": [{"amountUSD": "1.0"}], "gasCosts": [{"amountUSD": "0.5"}], "executionDuration": 60}})

    goplus_mode = {"mode": "buy_honeypot"}

    def _goplus_handler(request: httpx.Request) -> httpx.Response:
        if goplus_mode["mode"] == "unavailable":
            return httpx.Response(200, json={"result": {}})
        addr = request.url.params.get("contract_addresses", "")
        if "/solana/" in request.url.path:
            # Buy leg on Solana is a honeypot!
            return httpx.Response(200, json={"result": {addr: {"is_honeypot": "1", "transfer_fee": {"current_fee_rate": "0"}}}})
        # Sell leg on Base is completely clean!
        return httpx.Response(200, json={"result": {addr: {"buy_tax": "0", "sell_tax": "0", "is_honeypot": "0"}}})

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[],
        dex_screener=DexScreenerCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[]))), owns_client=True),
        dex_quote=DexQuoteCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_quote_handler)), owns_client=True, max_retries=0),
        bridge_collector=LifiBridgeCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(_bridge_handler)), owns_client=True, max_retries=0),
        goplus_collector=GoPlusSecurityCollector(client=httpx.AsyncClient(transport=httpx.MockTransport(_goplus_handler)), owns_client=True, max_retries=0),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
    )
    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="scam",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="SCAM",
            base_symbol="SCAM",
            chain_id="solana:mainnet",
            contract_address=sol_addr,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="scam",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="SCAM",
            base_symbol="SCAM",
            chain_id="eip155:8453",
            contract_address=base_addr,
            decimals=18,
        ),
    ]

    buy_q = CoarseQuote(
        ts=NOW,
        canonical_id="scam",
        symbol="SCAM",
        venue_type="DEX",
        venue_name="raydium",
        venue_key="raydium:solana:mainnet",
        chain_id="solana:mainnet",
        pool_or_pair="SolPool",
        price_usd=1.00,
        volume_24h_usd=50_000.0,
        liquidity_usd=50_000.0,
    )
    sell_q = CoarseQuote(
        ts=NOW,
        canonical_id="scam",
        symbol="SCAM",
        venue_type="DEX",
        venue_name="aerodrome",
        venue_key="aerodrome:eip155:8453",
        chain_id="eip155:8453",
        pool_or_pair="0xpool",
        price_usd=1.35,
        volume_24h_usd=50_000.0,
        liquidity_usd=50_000.0,
    )
    await sink.enqueue_coarse_quotes([buy_q, sell_q])
    cand = RawSpreadCandidate(
        ts=NOW,
        canonical_id="scam",
        symbol="SCAM",
        buy_quote=buy_q,
        sell_quote=sell_q,
        route_type="DEX_DEX_CROSSCHAIN",
        transfer_chain_id="solana:mainnet",
        dest_chain_id="eip155:8453",
        raw_spread_pct=0.35,
    )

    # 1. Buy-chain honeypot caught even when sell-chain is clean -> TRAP
    await pipeline._evaluate_candidate(cand, [buy_q, sell_q], NOW, set())

    # 2. GoPlus unavailable -> records ["GOPLUS_UNAVAILABLE"] in goplus_risk_flags
    goplus_mode["mode"] = "unavailable"
    await pipeline._evaluate_candidate(cand, [buy_q, sell_q], NOW + timedelta(minutes=1), set())

    df = repo.query_verified_anomalies(limit=10)
    assert df.height == 2
    verdicts = df["ai_verdict"].to_list()
    flags = df["goplus_risk_flags"].to_list()
    # Query is ordered ts DESC -> row 0 is unavailable, row 1 is buy_honeypot
    assert verdicts[1] == "TRAP"
    assert "HONEYPOT" in flags[1]
    assert json.loads(flags[0]) == ["GOPLUS_UNAVAILABLE"]
    await pipeline.close()


@pytest.mark.asyncio
async def test_telegram_dispatch_escapes_underscores_and_surfaces_unverified_wallet_status() -> None:
    buy_quote = CoarseQuote(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        venue_type="CEX",
        venue_name="gate",
        venue_key="gate",
        pool_or_pair="TOK/USDT",
        price_usd=1.00,
        ask_usd=1.00,
        volume_24h_usd=100_000.0,
    )
    sell_quote = CoarseQuote(
        ts=NOW,
        canonical_id="tok",
        symbol="TOK",
        venue_type="DEX",
        venue_name="uniswap_v3",
        venue_key="uniswap_v3:eip155:8453",
        chain_id="eip155:8453",
        pool_or_pair="0xpool",
        price_usd=1.30,
        volume_24h_usd=100_000.0,
        liquidity_usd=50_000.0,
    )
    candidate = AnomalyCandidate(
        raw_candidate=RawSpreadCandidate(
            ts=NOW,
            canonical_id="tok",
            symbol="TOK",
            buy_quote=buy_quote,
            sell_quote=sell_quote,
            route_type="CEX_DEX",
            transfer_chain_id="eip155:8453",
            dest_chain_id="eip155:8453",
            raw_spread_pct=0.30,
        ),
        capacity=CapacityProfile(
            simulations=[
                SpreadSimulation(
                    capital_usd=500.0,
                    feasible=True,
                    net_profit_usd=125.0,
                    net_spread_pct=0.25,
                )
            ],
            optimal_size_usd=500.0,
            max_viable_capital_usd=500.0,
            max_single_profit_usd=125.0,
            sweet_spot_label="MICRO",
        ),
        stability=StabilityMetrics(
            consecutive_duration_min=3,
            decay_slope_10m=-0.01,
            bilateral_turnover_15m_usd=(20_000.0, 200.0),
            low_sell_turnover_warning=True,
        ),
        security=None,
        trigger_net_spread_pct=0.25,
        wallet_status_verified=False,
    )
    diligence = AIDiligenceResult(
        verdict="SPECULATIVE_OPPORTUNITY",
        risk_score=6,
        root_cause_category="BRIDGE_LIQUIDITY_IMBALANCE",
        recommended_max_capital_usd=500.0,
        stability_assessment="Stable for 3m.",
        red_flags=["UNVERIFIED_WALLET_STATUS"],
        evidence_summary="Pool token_a_b <10% depth & *bold* [link]",
        verification_checklist_for_human=["Check token_a_b <withdraw> status"],
    )

    md_text = format_telegram_markdown(candidate, "OPPORTUNITY", diligence)
    assert "UNVERIFIED_WALLET_STATUS" in md_text
    feishu_card = format_feishu_card(candidate, "OPPORTUNITY", diligence)
    assert "UNVERIFIED_WALLET_STATUS" in json.dumps(feishu_card)

    notifier = WebhookNotifier(
        WebhookConfig(telegram_bot_token="123:abc", telegram_chat_id="-1001")
    )
    captured: list[dict[str, Any]] = []

    with respx.mock(assert_all_called=True) as mock:
        def _tg_handler(request: httpx.Request) -> httpx.Response:
            payload = json.loads(request.content.decode("utf-8"))
            captured.append(payload)
            return httpx.Response(200, json={"ok": True})

        mock.post("https://api.telegram.org/bot123:abc/sendMessage").mock(side_effect=_tg_handler)
        outcomes = await notifier.dispatch(candidate, "OPPORTUNITY", diligence)

    assert outcomes == [True]
    assert len(captured) == 1
    tg_payload = captured[0]
    assert tg_payload["parse_mode"] == "HTML"
    text = tg_payload["text"]
    assert "uniswap_v3" in text
    assert "UNVERIFIED_WALLET_STATUS" in text
    assert "LOW_SELL_TURNOVER_WARNING" in text
    assert "&lt;10%" in text
    assert "&amp;" in text
    assert "<10%" not in text


@pytest.mark.asyncio
async def test_config_aggregators_close_isolation_and_cadence_compensated_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from arb_monitor.config import AggregatorsConfig

    settings = AppSettings.from_yaml(REPO_ROOT / "config" / "settings.example.yaml")
    settings.scheduler.chain_registry_path = str(REPO_ROOT / "config" / "chain_registry.yaml")
    settings.storage.data_dir = ".tmp-rel-data"
    settings.aggregators = AggregatorsConfig(
        zerox_api_key="zx-key",
        oneinch_api_key="1i-key",
        lifi_api_key="lifi-key",
    )

    pipeline = MonitorPipeline.from_settings(settings, repo_root=tmp_path)
    assert pipeline.mapping_path == tmp_path / ".tmp-rel-data" / "mapping" / "asset_mapping.parquet"
    assert pipeline.dex_quote.zerox_api_key == "zx-key"
    assert pipeline.dex_quote.oneinch_api_key == "1i-key"
    assert pipeline.dex_quote.lifi_api_key == "lifi-key"
    assert pipeline.bridge_collector.api_key == "lifi-key"

    # Exception-isolated close(): even if sink.flush_all() raises, all collectors still close.
    closed_flags = {"dex_quote": False, "goplus": False}
    orig_dq_close = pipeline.dex_quote.close
    orig_gp_close = pipeline.goplus_collector.close

    async def _raise_flush() -> list[Path]:
        raise RuntimeError("disk full")

    async def _dq_close() -> None:
        closed_flags["dex_quote"] = True
        await orig_dq_close()

    async def _gp_close() -> None:
        closed_flags["goplus"] = True
        await orig_gp_close()
        raise RuntimeError("close failure")

    pipeline.sink.flush_all = _raise_flush  # type: ignore[method-assign]
    pipeline.dex_quote.close = _dq_close  # type: ignore[method-assign]
    pipeline.goplus_collector.close = _gp_close  # type: ignore[method-assign]

    with pytest.raises(RuntimeError, match="disk full"):
        await pipeline.close()

    assert closed_flags["dex_quote"] is True
    assert closed_flags["goplus"] is True

    # Cadence-compensated run_loop subtracts cycle duration from poll_interval
    settings2 = AppSettings(cexs=[], enabled_chains=[])
    settings2.storage.data_dir = str(tmp_path / "loop")
    settings2.scheduler.poll_interval_s = 10.0
    p2 = MonitorPipeline.from_settings(settings2, repo_root=REPO_ROOT)

    from types import SimpleNamespace
    sleep_calls: list[float] = []
    clock_vals = iter([100.0, 103.5, 110.0, 112.0])

    async def _fake_run_cycle() -> Any:
        from arb_monitor.pipeline import CycleSummary

        return CycleSummary(
            ts=NOW,
            coarse_quotes_count=0,
            raw_candidates_count=0,
            verified_records_count=0,
            ai_calls_count=0,
            alerts_dispatched=0,
        )

    async def _fake_sleep(secs: float) -> None:
        sleep_calls.append(secs)

    p2.run_cycle = _fake_run_cycle  # type: ignore[method-assign]
    monkeypatch.setattr("arb_monitor.pipeline.time", SimpleNamespace(monotonic=lambda: next(clock_vals, 200.0)))
    monkeypatch.setattr("arb_monitor.pipeline.asyncio.sleep", _fake_sleep)

    await p2.run_loop(max_cycles=2)
    assert sleep_calls == [pytest.approx(6.5)]
    await p2.close()
