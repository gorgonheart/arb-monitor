from __future__ import annotations

import json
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
from arb_monitor.state import AnomalyFSM
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import HandoffCycleSnapshot
from arb_monitor.notifier.webhook import WebhookNotifier
from arb_monitor.pipeline import MonitorPipeline
from arb_monitor.storage.repository import DuckDBRepository
from arb_monitor.storage.sink import BufferedParquetSink

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
ARB_USDT = "0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9"


def _make_tok_addr(idx: int) -> str:
    return f"0x{idx:040x}"


async def _run_golden_cycle(
    tmp_path: Path,
    *,
    enable_two_stage: bool,
) -> tuple[HandoffCycleSnapshot, int]:
    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    settings = AppSettings.from_yaml(CONFIG_PATH)
    settings.storage.data_dir = str(tmp_path)
    settings.enabled_chains = ["eip155:1", "eip155:42161"]
    settings.cexs = [
        CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, taker_fee=0.001, rate_limit_rps=100.0)
    ]
    settings.thresholds.min_duration_minutes = 1
    settings.thresholds.max_stage2_candidates_per_cycle = 30
    settings.thresholds.quote_anchor_sizes_usd = [100.0, 500.0, 5000.0]
    settings.thresholds.ladder_sizes_usd = [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]
    settings.thresholds.amm_fallback_chains = []
    settings.aggregators.enable_kyberswap = True
    settings.aggregators.provider_rate_limits = {"kyberswap": 1000.0, "lifi": 1000.0}
    settings.llm.enabled = False
    settings.scheduler.enable_two_stage_dex_probing = enable_two_stage

    micro_addr = _make_tok_addr(101)
    highwd_addr = _make_tok_addr(102)
    mhop_eth_addr = _make_tok_addr(103)
    mhop_arb_addr = _make_tok_addr(104)
    noise_addrs = {f"noise{i}": _make_tok_addr(200 + i) for i in range(15)}

    mappings: list[VenueAssetMapping] = [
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
            canonical_id="micro",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="MICRO/USDT",
            base_symbol="MICRO",
            chain_id="eip155:1",
            contract_address=micro_addr,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=0.0,
            min_withdraw_tokens=1.0,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="micro",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="MICRO",
            base_symbol="MICRO",
            chain_id="eip155:1",
            contract_address=micro_addr,
            decimals=6,
            pool_address=_make_tok_addr(901),
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="highwd",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="HIGHWD/USDT",
            base_symbol="HIGHWD",
            chain_id="eip155:1",
            contract_address=highwd_addr,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=0.0,
            min_withdraw_tokens=1200.0,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="highwd",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="HIGHWD",
            base_symbol="HIGHWD",
            chain_id="eip155:1",
            contract_address=highwd_addr,
            decimals=6,
            pool_address=_make_tok_addr(902),
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="mhop",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="MHOP/USDT",
            base_symbol="MHOP",
            chain_id="eip155:42161",
            contract_address=mhop_arb_addr,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=0.0,
            min_withdraw_tokens=1.0,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="mhop",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="MHOP",
            base_symbol="MHOP",
            chain_id="eip155:1",
            contract_address=mhop_eth_addr,
            decimals=6,
            pool_address=_make_tok_addr(903),
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="mhop",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="MHOP",
            base_symbol="MHOP",
            chain_id="eip155:42161",
            contract_address=mhop_arb_addr,
            decimals=6,
            pool_address=_make_tok_addr(904),
            wallet_status_verified=True,
        ),
    ]
    for name, addr in noise_addrs.items():
        sym = name.upper()
        mappings.extend(
            [
                VenueAssetMapping(
                    canonical_id=name,
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"{sym}/USDT",
                    base_symbol=sym,
                    chain_id="eip155:1",
                    contract_address=addr,
                    decimals=6,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee_tokens=0.0,
                    min_withdraw_tokens=1.0,
                    wallet_status_verified=True,
                ),
                VenueAssetMapping(
                    canonical_id=name,
                    venue_type="DEX",
                    venue_name="uniswap",
                    venue_symbol=sym,
                    base_symbol=sym,
                    chain_id="eip155:1",
                    contract_address=addr,
                    decimals=6,
                    pool_address=_make_tok_addr(1000 + int(name.removeprefix("noise"))),
                    wallet_status_verified=True,
                ),
            ]
        )

    class _BinanceStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            out: dict[str, Any] = {
                "MICRO/USDT": {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0},
                "HIGHWD/USDT": {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0},
                "MHOP/USDT": {"last": 1.30, "bid": 1.30, "ask": 1.30, "quoteVolume": 500_000.0},
            }
            for name in noise_addrs:
                sym = name.upper()
                out[f"{sym}/USDT"] = {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0}
            return out

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            if symbol == "MHOP/USDT":
                return {"bids": [[1.30, 50_000.0]], "asks": [[1.30, 50_000.0]]}
            return {"bids": [[1.00, 50_000.0]], "asks": [[1.00, 50_000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"cost": 50_000.0}]

        async def close(self) -> None:
            return None

    ds_pools = [
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": _make_tok_addr(901),
            "baseToken": {"address": micro_addr, "symbol": "MICRO"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "0.80",
            "liquidity": {"usd": 50_000.0},
            "volume": {"h24": 100_000.0, "h1": 10_000.0},
        },
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": _make_tok_addr(902),
            "baseToken": {"address": highwd_addr, "symbol": "HIGHWD"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "1.30",
            "liquidity": {"usd": 200_000.0},
            "volume": {"h24": 500_000.0, "h1": 20_000.0},
        },
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": _make_tok_addr(903),
            "baseToken": {"address": mhop_eth_addr, "symbol": "MHOP"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "1.00",
            "liquidity": {"usd": 500_000.0},
            "volume": {"h24": 800_000.0, "h1": 30_000.0},
        },
    ]
    for name, addr in noise_addrs.items():
        idx = int(name.removeprefix("noise"))
        ds_pools.append(
            {
                "chainId": "ethereum",
                "dexId": "uniswap",
                "pairAddress": _make_tok_addr(1000 + idx),
                "baseToken": {"address": addr, "symbol": name.upper()},
                "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
                "priceUsd": "0.80",
                "liquidity": {"usd": 100_000.0},
                "volume": {"h24": 100_000.0, "h1": 10_000.0},
            }
        )

    dex_quote_calls = {"count": 0}

    def _dex_quote_handler(request: httpx.Request) -> httpx.Response:
        dex_quote_calls["count"] += 1
        token_in = request.url.params["tokenIn"].lower()
        token_out = request.url.params["tokenOut"].lower()
        amt_in_raw = int(request.url.params["amountIn"])
        amt_in_usd = amt_in_raw / 1_000_000.0

        if token_out == micro_addr.lower():
            # Profitable at $100 (+45%), slight -0.5% slippage at $500, bad at >=$5000
            if amt_in_usd <= 150.0:
                out_raw = int(round(amt_in_raw * 1.45))
            elif amt_in_usd <= 600.0:
                out_raw = int(round(amt_in_raw * 0.996))
            else:
                out_raw = int(round(amt_in_raw * 0.50))
        elif token_in == highwd_addr.lower():
            # Viable $2,500+ CEX->DEX arb (+30%)
            out_raw = int(round(amt_in_raw * 1.30))
        elif token_out == mhop_eth_addr.lower():
            # Viable $5,000 multi-hop arb (1.00 USD -> 1.00 MHOP)
            out_raw = amt_in_raw
        else:
            # Noise DEX-CEX paths: -8% negative spread at every size
            out_raw = int(round(amt_in_raw * 0.92))

        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"routeSummary": {"amountOut": str(out_raw), "gasUsd": "0.20"}},
            },
        )

    def _bridge_handler(request: httpx.Request) -> httpx.Response:
        amt_in_raw = int(request.url.params["fromAmount"])
        return httpx.Response(
            200,
            json={
                "estimate": {
                    "toAmount": str(amt_in_raw),
                    "feeCosts": [{"amountUSD": "1.0"}],
                    "gasCosts": [{"amountUSD": "0.5"}],
                    "executionDuration": 60,
                }
            },
        )

    sink = BufferedParquetSink(tmp_path)
    repo = DuckDBRepository(tmp_path, sink=sink)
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
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_quote_handler)),
            owns_client=True,
            rate_limit_rps=1000.0,
            max_retries=0,
            enable_kyberswap=True,
            provider_rate_limits={"kyberswap": 1000.0, "lifi": 1000.0},
        ),
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_bridge_handler)),
            owns_client=True,
            rate_limit_rps=1000.0,
            max_retries=0,
            provider_rate_limits={"lifi": 1000.0},
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"result": {}})))
        ),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(
            cooldown_minutes=settings.fsm.cooldown_minutes,
            uncertain_cooldown_minutes=settings.fsm.uncertain_cooldown_minutes,
            spread_jump_threshold=settings.fsm.spread_jump_threshold,
            resolve_after_minutes=settings.fsm.resolve_after_minutes,
        ),
        ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        mapping_fetcher=lambda: _async_val(mappings),
        clock=lambda: NOW,
    )
    summary = await pipeline.run_cycle(now_ts=NOW)
    await pipeline.close()
    assert summary.handoff_snapshot_path is not None
    snapshot = HandoffCycleSnapshot.model_validate_json(
        Path(summary.handoff_snapshot_path).read_text(encoding="utf-8")
    )
    return snapshot, dex_quote_calls["count"]


async def _async_val(val: Any) -> Any:
    return val


@pytest.mark.asyncio
async def test_two_stage_dex_probing_matches_full_ladder_and_halves_quote_calls(
    tmp_path: Path,
) -> None:
    baseline_snap, baseline_calls = await _run_golden_cycle(
        tmp_path / "baseline",
        enable_two_stage=False,
    )
    two_stage_snap, two_stage_calls = await _run_golden_cycle(
        tmp_path / "two_stage",
        enable_two_stage=True,
    )

    assert two_stage_calls <= 0.5 * baseline_calls

    base_viable = {
        p.path_signature: p
        for p in baseline_snap.all_candidates
        if p.handoff_tier != "REJECTED"
    }
    two_viable = {
        p.path_signature: p
        for p in two_stage_snap.all_candidates
        if p.handoff_tier != "REJECTED"
    }
    assert {"micro", "highwd", "mhop"}.issubset(
        {p.target_canonical_id for p in base_viable.values()}
    )
    assert set(two_viable.keys()) == set(base_viable.keys())
    for sig, base_pkt in base_viable.items():
        two_pkt = two_viable[sig]
        assert two_pkt.handoff_tier == base_pkt.handoff_tier
        assert two_pkt.actionability_score == pytest.approx(base_pkt.actionability_score)
        assert two_pkt.optimal_capital_usd == pytest.approx(base_pkt.optimal_capital_usd)
        assert two_pkt.expected_net_profit_usd == pytest.approx(base_pkt.expected_net_profit_usd)
        base_impact = max((leg.price_impact_pct for leg in base_pkt.legs), default=0.0)
        two_impact = max((leg.price_impact_pct for leg in two_pkt.legs), default=0.0)
        assert two_impact == pytest.approx(base_impact)


@pytest.mark.asyncio
async def test_two_stage_preserves_fixed_cost_5000_and_small_pool_routes_and_nonstandard_probe(
    tmp_path: Path,
) -> None:
    reg = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
    fixed_addr = _make_tok_addr(301)
    small_addr = _make_tok_addr(302)
    noise_addrs = {f"n{i}": _make_tok_addr(400 + i) for i in range(6)}

    def _build_settings(data_dir: Path, enable_two_stage: bool) -> AppSettings:
        s = AppSettings.from_yaml(CONFIG_PATH)
        s.storage.data_dir = str(data_dir)
        s.enabled_chains = ["eip155:1"]
        s.cexs = [
            CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True, taker_fee=0.001, rate_limit_rps=100.0)
        ]
        s.thresholds.min_duration_minutes = 1
        s.thresholds.min_dex_liquidity_usd = 5000.0
        s.thresholds.max_stage2_candidates_per_cycle = 20
        s.thresholds.quote_anchor_sizes_usd = [100.0, 500.0, 5000.0]
        s.thresholds.ladder_sizes_usd = [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]
        s.thresholds.amm_fallback_chains = []
        s.aggregators.enable_kyberswap = True
        s.aggregators.provider_rate_limits = {"kyberswap": 1000.0, "lifi": 1000.0}
        s.llm.enabled = False
        s.scheduler.enable_two_stage_dex_probing = enable_two_stage
        # Non-standard probe capital not in quote_anchor_sizes_usd
        s.scheduler.two_stage_probe_capital_usd = 300.0
        return s

    mappings: list[VenueAssetMapping] = [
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
        # Fixed-cost-heavy route: withdraw fee = 18 tokens ($18 at $1), min_withdraw = 10 (< $300 probe!)
        VenueAssetMapping(
            canonical_id="fixed5k",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="FIXED5K/USDT",
            base_symbol="FIXED5K",
            chain_id="eip155:1",
            contract_address=fixed_addr,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=30.0,
            min_withdraw_tokens=10.0,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="fixed5k",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="FIXED5K",
            base_symbol="FIXED5K",
            chain_id="eip155:1",
            contract_address=fixed_addr,
            decimals=6,
            pool_address=_make_tok_addr(950),
            wallet_status_verified=True,
        ),
        # Small micro-pool ($8k liq): +25% at $100, -8% at $300/$500
        VenueAssetMapping(
            canonical_id="smallpool",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="SMALL/USDT",
            base_symbol="SMALL",
            chain_id="eip155:1",
            contract_address=small_addr,
            decimals=6,
            deposit_enabled=True,
            withdraw_enabled=True,
            withdraw_fee_tokens=0.0,
            min_withdraw_tokens=1.0,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="smallpool",
            venue_type="DEX",
            venue_name="uniswap",
            venue_symbol="SMALL",
            base_symbol="SMALL",
            chain_id="eip155:1",
            contract_address=small_addr,
            decimals=6,
            pool_address=_make_tok_addr(951),
            wallet_status_verified=True,
        ),
    ]
    for name, addr in noise_addrs.items():
        idx = int(name.removeprefix("n"))
        mappings.extend(
            [
                VenueAssetMapping(
                    canonical_id=name,
                    venue_type="CEX",
                    venue_name="binance",
                    venue_symbol=f"{name.upper()}/USDT",
                    base_symbol=name.upper(),
                    chain_id="eip155:1",
                    contract_address=addr,
                    decimals=6,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee_tokens=0.0,
                    min_withdraw_tokens=1.0,
                    wallet_status_verified=True,
                ),
                VenueAssetMapping(
                    canonical_id=name,
                    venue_type="DEX",
                    venue_name="uniswap",
                    venue_symbol=name.upper(),
                    base_symbol=name.upper(),
                    chain_id="eip155:1",
                    contract_address=addr,
                    decimals=6,
                    pool_address=_make_tok_addr(1100 + idx),
                    wallet_status_verified=True,
                ),
            ]
        )

    class _BinanceStub:
        async def fetch_currencies(self) -> dict[str, Any]:
            return {}

        async def load_markets(self) -> dict[str, Any]:
            return {}

        async def fetch_tickers(self, params: dict[str, Any] | None = None) -> dict[str, Any]:
            out = {
                "FIXED5K/USDT": {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0},
                "SMALL/USDT": {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0},
            }
            for name in noise_addrs:
                out[f"{name.upper()}/USDT"] = {"last": 1.0, "bid": 1.0, "ask": 1.0, "quoteVolume": 500_000.0}
            return out

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[1.0, 50_000.0]], "asks": [[1.0, 50_000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"cost": 50_000.0}]

        async def close(self) -> None:
            return None

    ds_pools = [
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": _make_tok_addr(950),
            "baseToken": {"address": fixed_addr, "symbol": "FIXED5K"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "1.25",
            "liquidity": {"usd": 500_000.0},
            "volume": {"h24": 500_000.0, "h1": 20_000.0},
        },
        {
            "chainId": "ethereum",
            "dexId": "uniswap",
            "pairAddress": _make_tok_addr(951),
            "baseToken": {"address": small_addr, "symbol": "SMALL"},
            "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
            "priceUsd": "0.80",
            "liquidity": {"usd": 8_000.0},
            "volume": {"h24": 50_000.0, "h1": 5_000.0},
        },
    ]
    for name, addr in noise_addrs.items():
        idx = int(name.removeprefix("n"))
        ds_pools.append(
            {
                "chainId": "ethereum",
                "dexId": "uniswap",
                "pairAddress": _make_tok_addr(1100 + idx),
                "baseToken": {"address": addr, "symbol": name.upper()},
                "quoteToken": {"address": ETH_USDT, "symbol": "USDT"},
                "priceUsd": "0.80",
                "liquidity": {"usd": 200_000.0},
                "volume": {"h24": 100_000.0, "h1": 10_000.0},
            }
        )

    def _quote_handler(request: httpx.Request) -> httpx.Response:
        tok_in = request.url.params["tokenIn"].lower()
        tok_out = request.url.params["tokenOut"].lower()
        amt_raw = int(request.url.params["amountIn"])
        amt_usd = amt_raw / 1_000_000.0
        if tok_in == fixed_addr.lower():
            # +6.0% gross at $5k -> ~$263 (+5.25%), vs at $300 -> -$12.2 (-4.07% < -2%)
            out_raw = int(round(amt_raw * 1.06))
        elif tok_out == small_addr.lower():
            # Profitable at $100 (+30%), -8% at $300/$500
            out_raw = int(round(amt_raw * (1.30 if amt_usd <= 150.0 else 0.92)))
        else:
            out_raw = int(round(amt_raw * 0.92))
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(out_raw), "gasUsd": "0.20"}}},
        )

    async def _run_one(sub_dir: Path, two_stage: bool) -> HandoffCycleSnapshot:
        settings = _build_settings(sub_dir, two_stage)
        sink = BufferedParquetSink(sub_dir)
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
            repo=DuckDBRepository(sub_dir, sink=sink),
            fsm=AnomalyFSM(
                cooldown_minutes=settings.fsm.cooldown_minutes,
                uncertain_cooldown_minutes=settings.fsm.uncertain_cooldown_minutes,
                spread_jump_threshold=settings.fsm.spread_jump_threshold,
                resolve_after_minutes=settings.fsm.resolve_after_minutes,
            ),
            ai_analyst=AIAnalyst(settings.llm.model_copy(update={"enabled": False})),
            webhook_notifier=WebhookNotifier(WebhookConfig()),
            mapping_fetcher=lambda: _async_val(mappings),
            clock=lambda: NOW,
        )
        summary = await pipeline.run_cycle(now_ts=NOW)
        await pipeline.close()
        assert summary.handoff_snapshot_path is not None
        return HandoffCycleSnapshot.model_validate_json(
            Path(summary.handoff_snapshot_path).read_text(encoding="utf-8")
        )

    base_snap = await _run_one(tmp_path / "base", False)
    two_snap = await _run_one(tmp_path / "two", True)
    base_by_cid = {p.target_canonical_id: p for p in base_snap.all_candidates}
    two_by_cid = {p.target_canonical_id: p for p in two_snap.all_candidates}

    for cid in ("fixed5k", "smallpool"):
        assert base_by_cid[cid].optimal_capital_usd > 0.0
        assert two_by_cid[cid].handoff_tier == base_by_cid[cid].handoff_tier
        assert two_by_cid[cid].optimal_capital_usd == pytest.approx(base_by_cid[cid].optimal_capital_usd)
        assert two_by_cid[cid].expected_net_profit_usd == pytest.approx(
            base_by_cid[cid].expected_net_profit_usd
        )
