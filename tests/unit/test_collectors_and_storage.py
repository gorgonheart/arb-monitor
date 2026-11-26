from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import httpx
import polars as pl
import pyarrow.parquet as pq
import pytest
import respx

from arb_monitor.collectors import (
    AbstractBaseCollector,
    CEXCollector,
    CollectorHttpError,
    DexQuoteCollector,
    DexScreenerCollector,
    GoPlusSecurityCollector,
    LifiBridgeCollector,
)
from arb_monitor.config import CEXVenueConfig
from arb_monitor.models import (
    ChainInfo,
    CoarseQuote,
    QuoteTokenInfo,
    VenueAssetMapping,
    VerifiedSpreadRecord,
)
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

NOW = datetime(2026, 11, 26, 12, 5, 0, tzinfo=timezone.utc)

ETH_CHAIN = ChainInfo(
    chain_id="eip155:1",
    name="Ethereum",
    aliases=["ETH", "ERC20"],
    dexscreener_id="ethereum",
    geckoterminal_id="eth",
    goplus_chain_id="1",
    lifi_chain_id=1,
    quote_token=QuoteTokenInfo(
        symbol="USDC",
        address="0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
        decimals=6,
    ),
)

ARB_CHAIN = ChainInfo(
    chain_id="eip155:42161",
    name="Arbitrum One",
    aliases=["ARBITRUM", "ARB"],
    dexscreener_id="arbitrum",
    geckoterminal_id="arbitrum",
    goplus_chain_id="42161",
    lifi_chain_id=42161,
    quote_token=QuoteTokenInfo(
        symbol="USDC",
        address="0xaf88d065e77c8cc2239327c5edb3a432268e5831",
        decimals=6,
    ),
)

SOL_CHAIN = ChainInfo(
    chain_id="solana:mainnet",
    name="Solana",
    aliases=["SOL", "SOLANA"],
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


class _HealthyExchange:
    def __init__(self) -> None:
        self.currency_calls = 0

    async def fetch_currencies(self) -> dict:
        self.currency_calls += 1
        return {
            "PEPE": {
                "code": "PEPE",
                "deposit": True,
                "withdraw": True,
                "networks": {
                    "ERC20": {
                        "network": "ERC20",
                        "deposit": True,
                        "withdraw": True,
                    }
                },
            }
        }

    async def fetch_tickers(self) -> dict:
        return {
            "ETH/USDT": {"last": 2000.0, "bid": 1999.0, "ask": 2001.0, "quoteVolume": 50_000_000.0},
            "1000PEPE/USDT": {
                "last": 0.010,
                "bid": 0.0099,
                "ask": 0.0101,
                "quoteVolume": 1_500_000.0,
            },
        }

    async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict:
        return {
            "bids": [[0.0099, 1000.0], [0.0098, 2000.0]],
            "asks": [[0.0101, 1000.0], [0.0102, 2000.0]],
        }

    async def fetch_trades(self, symbol: str) -> list[dict]:
        recent_ms = int((NOW - timedelta(minutes=2)).timestamp() * 1000)
        stale_ms = int((NOW - timedelta(minutes=25)).timestamp() * 1000)
        return [
            {"timestamp": recent_ms, "price": 0.010, "amount": 50_000.0},
            {"timestamp": stale_ms, "price": 0.010, "amount": 999_999.0},
        ]

    async def close(self) -> None:
        return None


class _HangingExchange:
    async def fetch_currencies(self) -> dict:
        await asyncio.sleep(10.0)
        return {}

    async def fetch_tickers(self) -> dict:
        await asyncio.sleep(10.0)
        return {}

    async def close(self) -> None:
        return None


class _Http429ProbeCollector(AbstractBaseCollector):
    def __init__(self, base_url: str = "https://mock-429.local") -> None:
        super().__init__(
            name="rate_limited_cex",
            rate_limit_rps=50.0,
            timeout_s=0.5,
            max_retries=1,
            failure_threshold=2,
            recovery_timeout_s=60.0,
            retry_wait_min_s=0.01,
            retry_wait_max_s=0.02,
        )
        self.base_url = base_url

    async def ping(self) -> dict | None:
        return await self._get_json("ping", f"{self.base_url}/tickers")


@pytest.mark.asyncio
async def test_stage1_fault_isolated_concurrent_cycle_and_parquet_flush(tmp_path: Path):
    healthy_cfg = CEXVenueConfig(id="binance", ccxt_id="binance", rate_limit_rps=20.0, timeout_s=1.0)
    hanging_cfg = CEXVenueConfig(id="okx", ccxt_id="okx", rate_limit_rps=20.0, timeout_s=0.25)

    healthy_exchange = _HealthyExchange()
    healthy_cex = CEXCollector(
        healthy_cfg,
        exchange_client=healthy_exchange,
        max_retries=1,
        retry_wait_min_s=0.01,
        retry_wait_max_s=0.02,
    )
    hanging_cex = CEXCollector(
        hanging_cfg,
        exchange_client=_HangingExchange(),
        max_retries=0,
        failure_threshold=2,
        retry_wait_min_s=0.01,
        retry_wait_max_s=0.02,
    )
    http429_collector = _Http429ProbeCollector()
    dex_collector = DexScreenerCollector(
        base_url="https://api.dexscreener.com",
        rate_limit_rps=20.0,
        timeout_s=1.0,
        max_retries=1,
        retry_wait_min_s=0.01,
        retry_wait_max_s=0.02,
    )

    cex_mappings = [
        VenueAssetMapping(
            canonical_id="pepe",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="1000PEPE/USDT",
            base_symbol="PEPE",
            unit_multiplier=Decimal("1000"),
            chain_id="eip155:1",
            contract_address="0x6982508145454ce325ddbe47a25d4ec3d2311933",
        ),
        VenueAssetMapping(
            canonical_id="pepe",
            venue_type="CEX",
            venue_name="okx",
            venue_symbol="PEPE/USDT",
            base_symbol="PEPE",
            unit_multiplier=Decimal("1"),
            chain_id="eip155:1",
            contract_address="0x6982508145454ce325ddbe47a25d4ec3d2311933",
        ),
    ]

    # 35 unique addresses + 1 duplicate -> must batch into 30 + 5
    addresses = [f"0x{i:040x}" for i in range(1, 36)]
    dex_mappings = [
        VenueAssetMapping(
            canonical_id=f"tok-{i}",
            venue_type="DEX",
            venue_name="uniswap_v3",
            venue_symbol=f"TOK{i}/USDC",
            base_symbol=f"TOK{i}",
            chain_id="eip155:1",
            contract_address=addr.upper() if i == 1 else addr,
        )
        for i, addr in enumerate(addresses, start=1)
    ]
    # Duplicate address to test deduplication
    dex_mappings.append(dex_mappings[0].model_copy(update={"venue_name": "sushiswap"}))

    requested_urls: list[str] = []
    rate_limit_hits = 0

    with respx.mock(assert_all_called=False) as mock:
        def _handle_429(request: httpx.Request) -> httpx.Response:
            nonlocal rate_limit_hits
            rate_limit_hits += 1
            return httpx.Response(429, text="Too Many Requests")

        mock.get("https://mock-429.local/tickers").mock(side_effect=_handle_429)

        def _handle_dexscreener(request: httpx.Request) -> httpx.Response:
            requested_urls.append(str(request.url))
            addr_segment = request.url.path.rsplit("/", 1)[-1]
            addrs = addr_segment.split(",")
            pairs = []
            for idx, addr in enumerate(addrs):
                if idx == 0:
                    pairs.append(
                        {
                            "chainId": "ethereum",
                            "dexId": "uniswap_v3",
                            "pairAddress": f"0xpair{addr[-6:]}",
                            "baseToken": {"address": addr, "symbol": "TOK"},
                            "priceUsd": "1.25",
                            "liquidity": {"usd": 25000.0},
                            "volume": {"h24": 120000.0, "m5": 500.0, "h1": 8000.0},
                        }
                    )
                elif idx == 1:
                    # Malformed entry should be skipped cleanly without crashing
                    pairs.append({"chainId": "ethereum", "dexId": "uniswap_v3", "priceUsd": "not-a-float"})
            return httpx.Response(200, json=pairs)

        mock.get(url__startswith="https://api.dexscreener.com/tokens/v1/ethereum/").mock(
            side_effect=_handle_dexscreener
        )

        t0 = time.monotonic()
        cex_ok, cex_hang, http_res, dex_ok = await asyncio.gather(
            healthy_cex.fetch_coarse_quotes(cex_mappings, now_ts=NOW),
            hanging_cex.fetch_coarse_quotes(cex_mappings, now_ts=NOW),
            http429_collector.ping(),
            dex_collector.fetch_pool_quotes(ETH_CHAIN, dex_mappings, now_ts=NOW, chunk_size=30),
        )
        elapsed = time.monotonic() - t0

        # Trigger one more failure on http429_collector so circuit breaker trips (failure_threshold=2)
        await http429_collector.ping()
        assert http429_collector.circuit_breaker.is_open is True
        hits_before_open_call = rate_limit_hits
        assert await http429_collector.ping() is None
        assert rate_limit_hits == hits_before_open_call

    assert elapsed < 3.0
    assert len(cex_ok) == 1
    assert cex_ok[0].price_usd == pytest.approx(0.000010)
    assert cex_ok[0].venue_key == "binance"
    assert cex_hang == []
    assert http_res is None

    # Verify DexScreener batched 35 addresses into 30 + 5
    assert len(requested_urls) == 2
    chunk1_count = len(requested_urls[0].rsplit("/", 1)[-1].split(","))
    chunk2_count = len(requested_urls[1].rsplit("/", 1)[-1].split(","))
    assert sorted([chunk1_count, chunk2_count]) == [5, 30]
    assert len(dex_ok) == 2
    assert all(q.venue_type == "DEX" for q in dex_ok)
    assert all(q.vol_15m_usd == pytest.approx(1500.0) for q in dex_ok)

    # Orderbook + 15m trade volume check
    book, vol_15m = await healthy_cex.fetch_orderbook_and_vol15m(
        "1000PEPE/USDT",
        quote_usd_rate=1.0,
        unit_multiplier=Decimal("1000"),
        now_ts=NOW,
        limit=50,
    )
    assert book is not None
    assert book.bids[0].price_usd == pytest.approx(0.0000099)
    assert book.bids[0].qty == pytest.approx(1_000_000.0)
    assert vol_15m == pytest.approx(500.0)

    # Flush quotes to Hive-partitioned Parquet
    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    await sink.enqueue_coarse_quotes([*cex_ok, *dex_ok])
    assert len(sink.peek_coarse_quotes()) == 3

    written_files = await sink.flush_all()
    assert len(written_files) == 1
    parquet_path = written_files[0]
    assert parquet_path.exists()
    assert "timeseries" in parquet_path.parts
    assert "coarse_quotes" in parquet_path.parts
    assert "dt=2026-11-26" in parquet_path.parts
    assert sink.peek_coarse_quotes() == []

    table = pq.read_table(parquet_path)
    assert table.num_rows == 3

    await healthy_cex.close()
    await hanging_cex.close()
    await http429_collector.close()
    await dex_collector.close()


@pytest.mark.asyncio
async def test_duckdb_repository_empty_dir_and_hybrid_flushed_plus_buffer_stability(tmp_path: Path):
    empty_repo = DuckDBRepository(base_dir=tmp_path)
    empty_metrics = empty_repo.query_route_stability(
        canonical_id="pepe",
        buy_venue="binance",
        sell_venue="uniswap_v3:eip155:1",
        now_ts=NOW,
        optimal_size_usd=0.0,
    )
    assert empty_metrics.consecutive_duration_min == 0
    assert empty_metrics.decay_slope_10m == 0.0
    assert empty_metrics.bilateral_turnover_15m_usd == (0.0, 0.0)
    assert empty_metrics.low_sell_turnover_warning is False
    assert empty_repo.query_recent_price_trajectory(
        "pepe", "binance", "uniswap_v3:eip155:1", NOW
    ) == []
    assert empty_repo.query_verified_anomalies().is_empty()

    sink = BufferedParquetSink(base_dir=tmp_path, max_rows=5000, flush_interval_s=300.0)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)

    # 5 consecutive minutes ending at NOW: spreads 0.40, 0.35, 0.30, 0.25, 0.20 (slope = -0.05/min)
    spreads = [0.40, 0.35, 0.30, 0.25, 0.20]
    flushed_quotes: list[CoarseQuote] = []
    buffered_quotes: list[CoarseQuote] = []

    for idx, spread in enumerate(spreads):
        ts = NOW - timedelta(minutes=(4 - idx))
        buy_q = CoarseQuote(
            ts=ts,
            canonical_id="pepe",
            symbol="PEPE",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            chain_id=None,
            pool_or_pair="PEPE/USDT",
            price_usd=1.0,
            bid_usd=0.99,
            ask_usd=1.0,
            volume_24h_usd=500_000.0,
            vol_15m_usd=25_000.0,
            deposit_ok=True,
            withdraw_ok=True,
        )
        sell_q = CoarseQuote(
            ts=ts,
            canonical_id="pepe",
            symbol="PEPE",
            venue_type="DEX",
            venue_name="uniswap_v3",
            venue_key="uniswap_v3:eip155:1",
            chain_id="eip155:1",
            pool_or_pair="0xpoolpepe",
            price_usd=1.0 + spread,
            volume_24h_usd=80_000.0,
            vol_15m_usd=200.0,
            liquidity_usd=50_000.0,
        )
        if idx < 3:
            flushed_quotes.extend([buy_q, sell_q])
        else:
            buffered_quotes.extend([buy_q, sell_q])

    await sink.enqueue_coarse_quotes(flushed_quotes)
    await sink.flush_all()
    await sink.enqueue_coarse_quotes(buffered_quotes)

    metrics = repo.query_route_stability(
        canonical_id="pepe",
        buy_venue="binance",
        sell_venue="uniswap_v3:eip155:1",
        now_ts=NOW,
        optimal_size_usd=1000.0,
        coarse_threshold_pct=0.15,
    )
    assert metrics.consecutive_duration_min == 5
    assert metrics.decay_slope_10m == pytest.approx(-0.05, abs=1e-6)
    assert metrics.bilateral_turnover_15m_usd == pytest.approx((25_000.0, 200.0))
    assert metrics.low_sell_turnover_warning is True

    trajectory = repo.query_recent_price_trajectory(
        canonical_id="pepe",
        buy_venue="binance",
        sell_venue="uniswap_v3:eip155:1",
        now_ts=NOW,
        window_minutes=15,
    )
    assert len(trajectory) == 5
    assert trajectory[-1]["raw_spread_pct"] == pytest.approx(0.20)

    # Also test verified_anomalies union (1 flushed + 1 buffered)
    rec1 = VerifiedSpreadRecord(
        ts=NOW - timedelta(minutes=1),
        canonical_id="pepe",
        buy_venue="binance",
        sell_venue="uniswap_v3:eip155:1",
        route_type="CEX_DEX",
        raw_spread_pct=0.25,
        net_spread_500_pct=0.21,
        optimal_size_usd=500.0,
        max_single_profit_usd=105.0,
        consecutive_duration_min=4,
        decay_slope_10m=-0.05,
        sell_venue_vol_15m_usd=200.0,
        goplus_risk_flags='["HONEYPOT"]',
        ai_verdict="TRAP",
        ai_report_json='{"source":"goplus"}',
    )
    rec2 = rec1.model_copy(update={"ts": NOW, "ai_verdict": "OPPORTUNITY"})
    await sink.enqueue_verified_anomaly(rec1)
    await sink.flush_all()
    await sink.enqueue_verified_anomaly(rec2)

    df = repo.query_verified_anomalies(limit=10)
    assert isinstance(df, pl.DataFrame)
    assert df.height == 2
    assert df["ai_verdict"].to_list() == ["OPPORTUNITY", "TRAP"]


@pytest.mark.asyncio
async def test_goplus_dex_quote_and_lifi_bridge_collectors():
    goplus = GoPlusSecurityCollector(
        base_url="https://api.gopluslabs.io",
        rate_limit_rps=20.0,
        max_retries=0,
    )
    dex_quote = DexQuoteCollector(
        jupiter_base_url="https://quote-api.jup.ag/v6",
        lifi_base_url="https://li.quest/v1",
        rate_limit_rps=20.0,
        max_retries=0,
    )
    bridge_lifi = LifiBridgeCollector(
        base_url="https://li.quest/v1",
        rate_limit_rps=20.0,
        max_retries=0,
    )

    evm_token = "0xdeadbeef00000000000000000000000000001234"
    sol_token = "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN"

    with respx.mock(assert_all_called=True) as mock:
        # GoPlus EVM honeypot + high tax
        mock.get(
            f"https://api.gopluslabs.io/api/v1/token_security/1",
            params={"contract_addresses": evm_token},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": 1,
                    "result": {
                        evm_token: {
                            "buy_tax": "0.05",
                            "sell_tax": "0.20",
                            "transfer_tax": "0",
                            "is_honeypot": "1",
                            "transfer_pausable": "0",
                            "is_mintable": "1",
                            "can_take_back_ownership": "1",
                            "is_blacklisted": "1",
                        }
                    },
                },
            )
        )

        # GoPlus Solana Token-2022 transfer_fee
        mock.get(
            "https://api.gopluslabs.io/api/v1/solana/token_security",
            params={"contract_addresses": sol_token},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "code": 1,
                    "result": {
                        sol_token: {
                            "transfer_fee": {"current_fee_rate": "0.08"},
                            "mintable": {"status": "0"},
                            "is_honeypot": "0",
                        }
                    },
                },
            )
        )

        # Jupiter v6 buy & sell quotes
        def _handle_jup(request: httpx.Request) -> httpx.Response:
            in_mint = request.url.params["inputMint"]
            amt = int(request.url.params["amount"])
            if in_mint == SOL_CHAIN.quote_token.address:
                # 1 USDC (1e6) -> 2 JUP (2e6)
                return httpx.Response(200, json={"outAmount": str(amt * 2)})
            # Sell: 1 JUP (1e6) -> 0.45 USDC (0.45e6)
            return httpx.Response(200, json={"outAmount": str(int(amt * 0.45))})

        mock.get("https://quote-api.jup.ag/v6/quote").mock(side_effect=_handle_jup)

        # Keyless EVM LI.FI same-chain + cross-chain quotes
        def _handle_lifi(request: httpx.Request) -> httpx.Response:
            from_chain = request.url.params["fromChain"]
            to_chain = request.url.params["toChain"]
            from_amt = int(request.url.params["fromAmount"])
            if from_chain == to_chain:
                # Same-chain EVM USDC (6 dec) -> token (18 dec) at $0.50/token => 2 tokens per $1
                out_raw = from_amt * 2 * (10**12)
                return httpx.Response(
                    200,
                    json={
                        "estimate": {
                            "toAmount": str(out_raw),
                            "gasCosts": [{"amountUSD": "0.35"}],
                        }
                    },
                )
            # Cross-chain bridge: 98% arrives after bridge fee
            to_raw = int(from_amt * 0.98)
            return httpx.Response(
                200,
                json={
                    "estimate": {
                        "toAmount": str(to_raw),
                        "feeCosts": [{"amountUSD": "1.20"}],
                        "gasCosts": [{"amountUSD": "0.80"}],
                        "executionDuration": 90,
                    }
                },
            )

        mock.get("https://li.quest/v1/quote").mock(side_effect=_handle_lifi)

        evm_sec = await goplus.fetch_security_report("eip155:1", "1", evm_token)
        assert evm_sec is not None
        assert evm_sec.hard_reject is True
        assert evm_sec.buy_tax == pytest.approx(0.05)
        assert evm_sec.sell_tax == pytest.approx(0.20)
        assert set(evm_sec.risk_flags) >= {
            "HONEYPOT",
            "HIGH_COMBINED_TAX",
            "MINTABLE",
            "OWNERSHIP_RECLAIMABLE",
            "BLACKLIST_ENABLED",
        }

        sol_sec = await goplus.fetch_security_report("solana:mainnet", "solana", sol_token)
        assert sol_sec is not None
        assert sol_sec.transfer_fee == pytest.approx(0.08)
        assert sol_sec.effective_transfer_tax == pytest.approx(0.08)
        assert sol_sec.hard_reject is False

        sol_buy = await dex_quote.fetch_buy_ladder(
            SOL_CHAIN, sol_token, token_decimals=6, anchor_sizes_usd=(100.0, 500.0)
        )
        assert sol_buy is not None
        assert sol_buy.side == "BUY"
        assert sol_buy.quote_for_input(250.0).amount_out == pytest.approx(500.0)

        sol_sell = await dex_quote.fetch_sell_ladder(
            SOL_CHAIN, sol_token, token_decimals=6, anchor_token_amounts=(100.0, 500.0)
        )
        assert sol_sell is not None
        assert sol_sell.side == "SELL"
        assert sol_sell.quote_for_input(100.0).amount_out == pytest.approx(45.0)

        evm_buy = await dex_quote.fetch_buy_ladder(
            ETH_CHAIN, evm_token, token_decimals=18, anchor_sizes_usd=(100.0, 500.0)
        )
        assert evm_buy is not None
        tier_250 = evm_buy.quote_for_input(250.0)
        assert tier_250 is not None
        assert tier_250.amount_out == pytest.approx(500.0)
        assert tier_250.gas_cost_usd == pytest.approx(0.35)

        bridge = await bridge_lifi.fetch_bridge_ladder(
            ETH_CHAIN,
            ARB_CHAIN,
            from_token=evm_token,
            to_token=evm_token,
            from_decimals=18,
            to_decimals=18,
            anchor_token_amounts=(100.0, 1000.0),
        )
        assert bridge is not None
        assert bridge.from_chain_id == "eip155:1"
        assert bridge.to_chain_id == "eip155:42161"
        b_tier = bridge.quote_for_input(550.0)
        assert b_tier is not None
        assert b_tier.to_amount_tokens == pytest.approx(539.0)
        assert b_tier.bridge_fee_usd == pytest.approx(1.20)
        assert b_tier.gas_cost_usd == pytest.approx(0.80)
        assert b_tier.estimated_seconds == 90

    await goplus.close()
    await dex_quote.close()
    await bridge_lifi.close()
