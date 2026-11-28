from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.ai import AIAnalyst
from arb_monitor.collectors import (
    CEXCollector,
    DexQuoteCollector,
    DexScreenerCollector,
    GoPlusSecurityCollector,
    LifiBridgeCollector,
)
from arb_monitor.config import AppSettings, CEXVenueConfig, LLMConfig, ThresholdsConfig, WebhookConfig
from arb_monitor.diagnostics.report import generate_shadow_run_report
from arb_monitor.engine.path_graph import _stage1_priority_score, discover_multihop_paths
from arb_monitor.engine.scoring import score_and_classify_candidate
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.market import CoarseQuote
from arb_monitor.models.path import CandidatePath, PathLegSpec
from arb_monitor.notifier import WebhookNotifier
from arb_monitor.pipeline import MonitorPipeline
from arb_monitor.state import AnomalyFSM
from arb_monitor.storage import BufferedParquetSink, DuckDBRepository

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


def _sample_path(canonical_id: str = "tok", symbol: str = "TOK") -> CandidatePath:
    return CandidatePath(
        ts=datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc),
        target_canonical_id=canonical_id,
        target_symbol=symbol,
        route_type="CEX_DEX",
        path_signature=f"sig_{canonical_id}",
        path_summary=f"USDT->{symbol}->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=67,
        coarse_net_spread_pct=0.25,
        raw_spread_pct=0.26,
        entry_venue="binance",
        exit_venue="raydium:solana:mainnet",
        legs=[
            PathLegSpec(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route=f"{symbol}/USDT",
                in_asset_id="usdt",
                out_asset_id=canonical_id,
                in_symbol="USDT",
                out_symbol=symbol,
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=2,
                kind="ONCHAIN_WITHDRAW",
                venue="binance",
                chain_id="solana:mainnet",
                pair_or_route=f"withdraw:{symbol}",
                in_asset_id=canonical_id,
                out_asset_id=canonical_id,
                in_symbol=symbol,
                out_symbol=symbol,
                estimated_seconds=60,
                wallet_status_verified=True,
            ),
            PathLegSpec(
                step=3,
                kind="DEX_SWAP",
                venue="raydium",
                chain_id="solana:mainnet",
                pair_or_route=f"{symbol}->USDC",
                in_asset_id=canonical_id,
                out_asset_id="usdc",
                in_symbol=symbol,
                out_symbol="USDC",
                estimated_seconds=5,
                pool_liquidity_usd=250_000.0,
            ),
        ],
    )


def test_stage1_anti_starvation_quota_and_liquidity_ranking() -> None:
    now = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)
    noisy_addr = "NoisyMint1111111111111111111111111111111111"
    liq_addr = "LiqMint111111111111111111111111111111111111"

    mappings: list[VenueAssetMapping] = [
        VenueAssetMapping(
            canonical_id="noisy",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="NOISY",
            base_symbol="NOISY",
            chain_id="solana:mainnet",
            contract_address=noisy_addr,
            decimals=6,
        ),
        VenueAssetMapping(
            canonical_id="liq",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="LIQ",
            base_symbol="LIQ",
            chain_id="solana:mainnet",
            contract_address=liq_addr,
            decimals=6,
        ),
    ]
    quotes: list[CoarseQuote] = [
        CoarseQuote(
            ts=now,
            canonical_id="noisy",
            symbol="NOISY",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="raydium:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="pool_noisy",
            price_usd=4.0,
            volume_24h_usd=50_000.0,
            liquidity_usd=6_000.0,
        ),
        CoarseQuote(
            ts=now,
            canonical_id="liq",
            symbol="LIQ",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="raydium:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="pool_liq",
            price_usd=1.24,
            volume_24h_usd=500_000.0,
            liquidity_usd=250_000.0,
        ),
    ]

    for cex in ("binance", "okx", "gate", "mexc"):
        mappings.append(
            VenueAssetMapping(
                canonical_id="noisy",
                venue_type="CEX",
                venue_name=cex,
                venue_symbol="NOISY/USDT",
                base_symbol="NOISY",
                chain_id="solana:mainnet",
                contract_address=noisy_addr,
                decimals=6,
                wallet_status_verified=False,
            )
        )
        quotes.append(
            CoarseQuote(
                ts=now,
                canonical_id="noisy",
                symbol="NOISY",
                venue_type="CEX",
                venue_name=cex,
                venue_key=cex,
                pool_or_pair="NOISY/USDT",
                price_usd=1.0,
                bid_usd=0.999,
                ask_usd=1.001,
                volume_24h_usd=500_000.0,
                deposit_ok=True,
                withdraw_ok=True,
            )
        )

    for cex in ("binance", "okx"):
        mappings.append(
            VenueAssetMapping(
                canonical_id="liq",
                venue_type="CEX",
                venue_name=cex,
                venue_symbol="LIQ/USDT",
                base_symbol="LIQ",
                chain_id="solana:mainnet",
                contract_address=liq_addr,
                decimals=6,
                wallet_status_verified=True,
            )
        )
        quotes.append(
            CoarseQuote(
                ts=now,
                canonical_id="liq",
                symbol="LIQ",
                venue_type="CEX",
                venue_name=cex,
                venue_key=cex,
                pool_or_pair="LIQ/USDT",
                price_usd=1.0,
                bid_usd=0.999,
                ask_usd=1.001,
                volume_24h_usd=1_500_000.0,
                deposit_ok=True,
                withdraw_ok=True,
            )
        )

    paths = discover_multihop_paths(
        quotes,
        mappings,
        CHAIN_REGISTRY,
        cex_taker_fees={"binance": 0.001, "okx": 0.001, "gate": 0.002, "mexc": 0.001},
        core_hub_symbols=["USDT", "USDC", "SOL"],
        max_paths=5,
        max_paths_per_target=3,
    )
    assert len(paths) == 5
    noisy_count = sum(1 for p in paths if p.target_canonical_id == "noisy")
    liq_count = sum(1 for p in paths if p.target_canonical_id == "liq")
    assert noisy_count <= 3
    assert liq_count >= 2
    assert _stage1_priority_score(paths[0]) > 0.0


def test_score_and_classify_candidate_preserves_granular_infeasible_reasons() -> None:
    path = _sample_path()
    cap = CapacityProfile(
        simulations=[SpreadSimulation(capital_usd=100.0, feasible=False, infeasible_reason="no_bridge_route")],
        optimal_size_usd=0.0,
        max_viable_capital_usd=0.0,
        max_single_profit_usd=0.0,
        sweet_spot_label="NONE",
    )
    stab = StabilityMetrics(
        consecutive_duration_min=0,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(0.0, 0.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier, risk_granular, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=None,
        trigger_net_spread_pct=-1.0,
        wallet_status_verified=True,
        estimated_total_duration_s=67,
        max_leg_price_impact_pct=0.0,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=ThresholdsConfig(),
        infeasible_reasons=["no_bridge_route", "no_bridge_route"],
    )
    assert tier == "REJECTED"
    assert risk_granular.hard_reject_reasons == ["no_bridge_route"]

    _, _, _, risk_legacy, _ = score_and_classify_candidate(
        path=path,
        capacity=cap,
        stability=stab,
        security=None,
        trigger_net_spread_pct=-1.0,
        wallet_status_verified=True,
        estimated_total_duration_s=67,
        max_leg_price_impact_pct=0.0,
        dex_pool_liquidity_usd=250_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=ThresholdsConfig(),
    )
    assert risk_legacy.hard_reject_reasons == ["insufficient_liquidity"]


@pytest.mark.asyncio
async def test_pipeline_surfaces_granular_reject_reason_in_report(tmp_path: Path) -> None:
    tok_addr = "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr"
    now = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)
    settings = AppSettings(
        cexs=[CEXVenueConfig(id="binance", ccxt_id="binance", enabled=True)],
        enabled_chains=["solana:mainnet"],
    )
    settings.storage.data_dir = str(tmp_path)

    class _DummyExchange:
        async def fetch_tickers(self) -> dict[str, Any]:
            return {
                "TOK/USDT": {"last": 1.0, "bid": 0.999, "ask": 1.001, "quoteVolume": 500_000.0}
            }

        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            return {"bids": [[0.999, 10_000.0]], "asks": [[1.001, 10_000.0]]}

        async def fetch_trades(self, symbol: str) -> list[dict[str, Any]]:
            return [{"timestamp": int(now.timestamp() * 1000), "cost": 50_000.0}]

        async def close(self) -> None:
            return None

    def _dex_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {
                    "chainId": "solana",
                    "dexId": "raydium",
                    "pairAddress": "pool_tok",
                    "baseToken": {"address": tok_addr, "symbol": "TOK"},
                    "priceUsd": "1.30",
                    "liquidity": {"usd": 100_000.0},
                    "volume": {"h24": 250_000.0},
                }
            ],
        )

    sink = BufferedParquetSink(base_dir=tmp_path)
    repo = DuckDBRepository(base_dir=tmp_path, sink=sink)
    pipeline = MonitorPipeline(
        settings=settings,
        chain_registry=CHAIN_REGISTRY,
        cex_collectors=[CEXCollector(settings.cexs[0], exchange_client=_DummyExchange(), max_retries=0)],
        dex_screener=DexScreenerCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_dex_handler)),
            owns_client=True,
            max_retries=0,
        ),
        dex_quote=DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
            max_retries=0,
            failure_threshold=1000,
        ),
        bridge_collector=LifiBridgeCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(404))),
            owns_client=True,
            max_retries=0,
        ),
        goplus_collector=GoPlusSecurityCollector(
            client=httpx.AsyncClient(
                transport=httpx.MockTransport(lambda r: httpx.Response(200, json={"result": {}}))
            ),
            owns_client=True,
            max_retries=0,
        ),
        sink=sink,
        repo=repo,
        fsm=AnomalyFSM(),
        ai_analyst=AIAnalyst(LLMConfig(enabled=False)),
        webhook_notifier=WebhookNotifier(WebhookConfig()),
        clock=lambda: now,
    )
    pipeline.mappings = [
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="CEX",
            venue_name="binance",
            venue_symbol="TOK/USDT",
            base_symbol="TOK",
            chain_id="solana:mainnet",
            contract_address=tok_addr,
            decimals=6,
            wallet_status_verified=True,
        ),
        VenueAssetMapping(
            canonical_id="tok",
            venue_type="DEX",
            venue_name="onchain",
            venue_symbol="TOK",
            base_symbol="TOK",
            chain_id="solana:mainnet",
            contract_address=tok_addr,
            decimals=6,
            wallet_status_verified=True,
        ),
    ]
    pipeline._last_mapping_refresh = now

    await pipeline.run_cycle(now_ts=now)
    await pipeline.close()

    report = generate_shadow_run_report(tmp_path, hours=72.0)
    assert report.top_hard_reject_reasons.get("insufficient_dex_liquidity", 0) >= 1
