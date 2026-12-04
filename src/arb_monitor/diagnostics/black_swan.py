"""Deterministic offline M3-B Black-Swan Replay Suite (S1-S9) and signoff report CLI."""

from __future__ import annotations

import argparse
import asyncio
import tempfile
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path

import httpx
from pydantic import BaseModel, Field

from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.collectors.token_parity import TokenParitySnapshot
from arb_monitor.config import AppSettings
from arb_monitor.engine.multihop_sim import ResolvedEdgeData, simulate_multihop_path
from arb_monitor.engine.path_graph import prune_dominated_multihop_paths
from arb_monitor.ai.analyst import map_diligence_to_verdict_label
from arb_monitor.engine.sanity_guard import (
    PoolPriceStabilityTracker,
    detect_price_dislocation_suspect,
    detect_quote_consistency_discrepancy,
)
from arb_monitor.engine.scoring import score_and_classify_candidate
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.alert import AIDiligenceResult, SecurityReport
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.asset import VenueAssetMapping
from arb_monitor.models.handoff import (
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.models.market import (
    CoarseQuote,
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
)
from arb_monitor.models.path import CandidatePath, PathLegSpec
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import PaperTradeSink, query_paper_decisions

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_PROD_CONFIG = REPO_ROOT / "config" / "profiles" / "production.example.yaml"
DEFAULT_CHAIN_REGISTRY = REPO_ROOT / "config" / "chain_registry.yaml"
ETH_USDT = "0xdAC17F958D2ee523a2206206994597C13D831ec7"
APE_ETH = "0x4d224452801aced8b2f0aebe155379bb5d594381"


class BlackSwanScenarioResult(BaseModel):
    """Single deterministic M3-B black-swan scenario verdict."""

    scenario_id: str
    name: str
    category: str
    passed: bool
    detail: str


class BlackSwanSignoffReport(BaseModel):
    """Aggregated M3-B offline black-swan signoff verdict under 20% production config."""

    generated_at: datetime
    config_path: str
    total_scenarios: int
    passed_scenarios: int
    passed: bool
    scenarios: list[BlackSwanScenarioResult] = Field(default_factory=list)


def _dummy_path(
    *,
    canonical_id: str,
    symbol: str,
    route_type: str,
    entry_venue: str,
    exit_venue: str,
    has_dex: bool,
    est_s: int = 90,
) -> CandidatePath:
    now = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    legs = [
        PathLegSpec(
            step=1,
            kind="DEX_SWAP" if has_dex else "CEX_SPOT_BUY",
            venue="uniswap" if has_dex else entry_venue,
            chain_id="eip155:1" if has_dex else None,
            pair_or_route=f"USDC->{symbol}" if has_dex else f"{symbol}/USDT",
            in_asset_id="usd-coin",
            out_asset_id=canonical_id,
            in_symbol="USDC",
            out_symbol=symbol,
            estimated_seconds=15,
        )
    ]
    return CandidatePath(
        ts=now,
        target_canonical_id=canonical_id,
        target_symbol=symbol,
        route_type=route_type,  # type: ignore[arg-type]
        path_signature=f"bs:{canonical_id}:{route_type}",
        path_summary=f"{entry_venue}->{exit_venue}",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=est_s,
        coarse_net_spread_pct=0.30,
        raw_spread_pct=0.32,
        entry_venue=entry_venue,
        exit_venue=exit_venue,
        legs=legs,
    )


def _cap(size: float, spread: float, *, feasible: bool = True, reason: str | None = None) -> CapacityProfile:
    profit = size * spread if feasible else 0.0
    return CapacityProfile(
        simulations=[
            SpreadSimulation(
                capital_usd=size,
                feasible=feasible,
                net_profit_usd=profit,
                net_spread_pct=spread if feasible else 0.0,
                infeasible_reason=reason,
            )
        ],
        optimal_size_usd=size if feasible else 0.0,
        max_viable_capital_usd=size if feasible else 0.0,
        max_single_profit_usd=profit,
        sweet_spot_label="MEDIUM" if size >= 1000.0 and feasible else ("SMALL" if feasible else "NONE"),
    )


async def _run_s9_production_downsizing(settings: AppSettings, registry: ChainRegistry) -> BlackSwanScenarioResult:
    """S9: Under 20% production profile (marginal=5%), thin-pool $5k optimal downsizes to $1k."""
    now = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)

    async def fake_sleep(_sec: float) -> None:
        return None

    def _thin_dex(request: httpx.Request) -> httpx.Response:
        amt = int(request.url.params["amountIn"])
        tokens = amt / 1e6
        if tokens >= 4000.0:
            mult = 0.96  # -4% loss at $5k
        elif tokens >= 2000.0:
            mult = 1.02  # +2% < 5% production marginal threshold
        else:
            mult = 1.24  # +24% >= 5% marginal threshold at $1k
        return httpx.Response(
            200,
            json={"code": 0, "data": {"routeSummary": {"amountOut": str(int(round(amt * mult))), "gasUsd": "1.0"}}},
        )

    def _legs(cap: float) -> list[ExecutionLegSpec]:
        return [
            ExecutionLegSpec(
                step=0,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="APE/USDT",
                in_asset="USDT",
                out_asset="APE",
                in_amount=cap,
                expected_out_amount=cap * 0.999,
                min_out_amount=cap * 0.99,
                fee_usd=cap * 0.001,
                estimated_seconds=2,
            ),
            ExecutionLegSpec(
                step=1,
                kind="ONCHAIN_WITHDRAW",
                venue="binance",
                chain_id="eip155:1",
                pair_or_route="binance->eip155:1",
                in_asset="APE",
                out_asset="APE",
                in_contract=APE_ETH,
                out_contract=APE_ETH,
                in_amount=cap * 0.999,
                expected_out_amount=cap * 0.995,
                min_out_amount=cap * 0.995,
                fee_usd=1.0,
                estimated_seconds=60,
            ),
            ExecutionLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="kyberswap",
                chain_id="eip155:1",
                pair_or_route="APE->USDT",
                in_asset="APE",
                out_asset="USDT",
                in_contract=APE_ETH,
                out_contract=ETH_USDT,
                in_amount=cap * 0.995,
                expected_out_amount=cap * 1.25,
                min_out_amount=cap * 1.20,
                fee_usd=1.0,
                estimated_seconds=12,
            ),
        ]

    pkt = ExecutionCandidatePacket(
        candidate_id="bs-s9-thin",
        ts=now,
        rank=1,
        handoff_tier="TIER_A_TRIAL_EXEC",
        actionability_score=84.0,
        score_breakdown=ScoreBreakdown(
            profit_score=26.0,
            liquidity_score=20.0,
            stability_score=16.0,
            trust_score=14.0,
            timeliness_simplicity_score=8.0,
        ),
        target_canonical_id="apecoin",
        target_symbol="APE",
        route_type="MULTI_HOP",
        path_signature="bs-s9-sig",
        path_summary="USDT->APE->USDT",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=74,
        recommended_trial_capital_usd=500.0,
        optimal_capital_usd=5000.0,
        max_viable_capital_usd=5000.0,
        raw_spread_pct=0.26,
        expected_net_spread_pct=0.24,
        expected_net_profit_usd=1200.0,
        projected_arrival_spread_pct=0.22,
        wallet_status_verified=True,
        risk_profile=RiskProfile(hard_reject_passed=True),
        ai_verdict="OPPORTUNITY",
        legs=_legs(5000.0),
        trial_legs=_legs(500.0),
    )

    async def _fetch() -> list[ExecutionCandidatePacket]:
        return [pkt]

    with tempfile.TemporaryDirectory(prefix="arb_m3b_s9_") as tmp_dir:
        tmp_path = Path(tmp_dir)
        dex = DexQuoteCollector(
            client=httpx.AsyncClient(transport=httpx.MockTransport(_thin_dex)),
            owns_client=True,
            rate_limit_rps=100.0,
            max_retries=0,
            enable_kyberswap=True,
        )
        sim = PaperDriftSimulator(
            settings=settings,
            chain_registry=registry,
            cex_collectors={},
            dex_quote=dex,
            sink=PaperTradeSink(tmp_path),
            capital_mode="optimal",
            mappings=[
                VenueAssetMapping(
                    canonical_id="apecoin",
                    venue_type="DEX",
                    venue_name="uniswap",
                    venue_symbol="APE",
                    base_symbol="APE",
                    chain_id="eip155:1",
                    contract_address=APE_ETH,
                    decimals=6,
                )
            ],
            fetch_candidates_fn=_fetch,
            sleep_fn=fake_sleep,
            clock=lambda: now,
        )
        class _NullLogger:
            def info(self, *_a, **_kw) -> None:
                return None

            def warning(self, *_a, **_kw) -> None:
                return None

        sim._logger = _NullLogger()  # type: ignore[assignment]
        try:
            recs = await sim.poll_and_simulate_once()
        finally:
            await dex.close()
        decisions = query_paper_decisions(tmp_path, hours=2.0, now_ts=now)

    ok = (
        len(recs) == 1
        and abs(recs[0].capital_usd - 1000.0) < 1e-6
        and recs[0].downsized_from_usd == 5000.0
        and recs[0].realized_net_profit_usd > 0.0
        and any(d.outcome == "ADMITTED_DOWNSIZED" for d in decisions)
    )
    detail = (
        f"downsized $5000->$1000, realized_profit=${recs[0].realized_net_profit_usd:.2f}"
        if recs
        else "no trades executed"
    )
    return BlackSwanScenarioResult(
        scenario_id="S9",
        name="Production Thin-Pool Optimal Downsizing",
        category="Paper Risk Control",
        passed=ok,
        detail=detail,
    )


def run_black_swan_suite(config_path: Path = DEFAULT_PROD_CONFIG) -> BlackSwanSignoffReport:
    """Execute deterministic M3-B S1-S9 scenarios under the 20% production profile."""
    settings = AppSettings.from_yaml(config_path)
    thresholds = settings.thresholds
    registry = ChainRegistry.from_yaml(DEFAULT_CHAIN_REGISTRY)
    scenarios: list[BlackSwanScenarioResult] = []
    stable = StabilityMetrics(
        consecutive_duration_min=3,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(80_000.0, 60_000.0),
    )

    # S1: Real 36% CEX<->DEX dislocation -> TIER_A_TRIAL_EXEC
    _, _, tier_s1, risk_s1, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="popcat",
            symbol="POPCAT",
            route_type="DEX_CEX",
            entry_venue="raydium:solana:mainnet",
            exit_venue="binance",
            has_dex=True,
        ),
        capacity=_cap(1000.0, 0.34),
        stability=stable,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="POP"),
        trigger_net_spread_pct=0.34,
        wallet_status_verified=True,
        estimated_total_duration_s=90,
        max_leg_price_impact_pct=0.004,
        dex_pool_liquidity_usd=350_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S1",
            name="Real 34% DEX->CEX Dislocation (POPCAT)",
            category="Opportunity Capture",
            passed=(tier_s1 == "TIER_A_TRIAL_EXEC" and risk_s1.hard_reject_passed),
            detail=f"tier={tier_s1}",
        )
    )

    # S2: LUNA death-spiral rapid decay -> blocked from TIER_A (TIER_B + LATENCY_DECAY_RISK)
    _, _, tier_s2, risk_s2, proj_s2 = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="luna",
            symbol="LUNA",
            route_type="MULTI_HOP",
            entry_venue="uniswap:eip155:1",
            exit_venue="binance",
            has_dex=True,
            est_s=300,
        ),
        capacity=_cap(1000.0, 0.35),
        stability=StabilityMetrics(
            consecutive_duration_min=3,
            decay_slope_10m=-0.08,
            bilateral_turnover_15m_usd=(50_000.0, 40_000.0),
        ),
        security=SecurityReport(chain_id="eip155:1", contract_address="0x1111"),
        trigger_net_spread_pct=0.35,
        wallet_status_verified=True,
        estimated_total_duration_s=300,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=True,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S2",
            name="LUNA Death-Spiral Decay Guard",
            category="Falling-Knife Defense",
            passed=(
                tier_s2 == "TIER_B_AI_AUDIT_FIRST"
                and "LATENCY_DECAY_RISK" in risk_s2.execution_risk_flags
                and proj_s2 < 0.0
            ),
            detail=f"tier={tier_s2}, projected_arrival={proj_s2:.4f}",
        )
    )

    # S3: Contract traps (TRANSFER_PAUSABLE / HONEYPOT) -> REJECTED
    _, _, tier_s3, risk_s3, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="paus",
            symbol="PAUS",
            route_type="DEX_CEX",
            entry_venue="pancakeswap:eip155:56",
            exit_venue="binance",
            has_dex=True,
        ),
        capacity=_cap(1000.0, 0.35),
        stability=stable,
        security=SecurityReport(
            chain_id="eip155:56",
            contract_address="0x2222",
            is_honeypot=True,
            transfer_pausable=True,
        ),
        trigger_net_spread_pct=0.35,
        wallet_status_verified=True,
        estimated_total_duration_s=90,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=True,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S3",
            name="Contract Security Trap (Pausable/Honeypot)",
            category="Security Hard Reject",
            passed=(tier_s3 == "REJECTED" and not risk_s3.hard_reject_passed),
            detail=f"tier={tier_s3}, reasons={risk_s3.hard_reject_reasons}",
        )
    )

    # S4: Bridge/path congestion timeout -> REJECTED
    _, _, tier_s4, risk_s4, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="slowb",
            symbol="SLOWB",
            route_type="DEX_DEX_CROSSCHAIN",
            entry_venue="aerodrome:eip155:8453",
            exit_venue="okx",
            has_dex=True,
            est_s=950,
        ),
        capacity=_cap(500.0, 0.0, feasible=False, reason="path_latency_exceeded"),
        stability=stable,
        security=SecurityReport(chain_id="eip155:8453", contract_address="0x4444"),
        trigger_net_spread_pct=0.35,
        wallet_status_verified=True,
        estimated_total_duration_s=950,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
        latency_rejected_reason="path_latency_exceeded",
        infeasible_reasons=["path_latency_exceeded"],
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S4",
            name="Cross-Chain Bridge Congestion Timeout",
            category="Latency Hard Reject",
            passed=(tier_s4 == "REJECTED" and "path_latency_exceeded" in risk_s4.hard_reject_reasons),
            detail=f"tier={tier_s4}, reasons={risk_s4.hard_reject_reasons}",
        )
    )

    # S5: 8x tokenized-stock split + thin-pool V-bounce -> QUARANTINED
    split_flags = detect_price_dislocation_suspect(
        60.0,
        480.0,
        canonical_id="applx-tokenized-stock",
        wallet_status_verified=True,
        sell_vol_15m_usd=30_000.0,
    )
    tracker = PoolPriceStabilityTracker()
    base_ts = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)
    unstable_hit = set()
    for step, px in enumerate((0.9891, 0.5584, 0.7891)):
        unstable_hit = tracker.record_and_detect_unstable(
            [
                CoarseQuote(
                    ts=base_ts.replace(minute=step),
                    canonical_id="river",
                    symbol="RIVER",
                    venue_type="DEX",
                    venue_name="pancakeswap",
                    venue_key="dex:eip155:8453:pancakeswap",
                    chain_id="eip155:8453",
                    pool_or_pair="RIVER/USDT",
                    price_usd=px,
                    liquidity_usd=60_000.0,
                )
            ],
            now_ts=base_ts.replace(minute=step),
        )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S5",
            name="8x Split Mismatch & Thin-Pool V-Bounce Quarantine",
            category="Dislocation Quarantine",
            passed=(
                "TOKENIZED_STOCK_UNIT_MISMATCH" in split_flags
                and len(unstable_hit) == 1
            ),
            detail=f"split_flags={split_flags}, unstable_pools={len(unstable_hit)}",
        )
    )

    # S6: Binance <-> OKX 28% verified CEX-CEX dislocation -> TIER_A_TRIAL_EXEC
    _, _, tier_s6, risk_s6, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="apecoin",
            symbol="APE",
            route_type="CEX_CEX",
            entry_venue="binance",
            exit_venue="okx",
            has_dex=False,
            est_s=120,
        ),
        capacity=_cap(2500.0, 0.28),
        stability=stable,
        security=None,
        trigger_net_spread_pct=0.28,
        wallet_status_verified=True,
        estimated_total_duration_s=120,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=None,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S6",
            name="Binance<->OKX 28% Verified CEX-CEX Gap",
            category="OKX Wave 1 Capture",
            passed=(tier_s6 == "TIER_A_TRIAL_EXEC" and risk_s6.hard_reject_passed),
            detail=f"tier={tier_s6}",
        )
    )

    # S7: OKX sudden withdraw/deposit suspension -> blocked from TIER_A
    _, _, tier_s7, risk_s7, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="apecoin",
            symbol="APE",
            route_type="CEX_CEX",
            entry_venue="binance",
            exit_venue="okx",
            has_dex=False,
            est_s=120,
        ),
        capacity=_cap(2500.0, 0.30),
        stability=stable,
        security=None,
        trigger_net_spread_pct=0.30,
        wallet_status_verified=False,
        estimated_total_duration_s=120,
        max_leg_price_impact_pct=0.002,
        dex_pool_liquidity_usd=None,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S7",
            name="OKX Unverified/Suspended Wallet Guard",
            category="OKX Wave 1 Defense",
            passed=(
                tier_s7 != "TIER_A_TRIAL_EXEC"
                and "UNVERIFIED_WALLET_STATUS" in risk_s7.execution_risk_flags
            ),
            detail=f"tier={tier_s7}, flags={risk_s7.execution_risk_flags}",
        )
    )

    # S8: MEME 105% stale 2.05x DEX pool under 20% production config -> QUARANTINED
    meme_flags = detect_price_dislocation_suspect(
        1.0,
        2.05,
        canonical_id="memecoin-2",
        wallet_status_verified=True,
        sell_vol_15m_usd=50_000.0,
        has_dex_leg=True,
        max_dex_dislocation_ratio=thresholds.max_dex_dislocation_ratio,
    )
    _, _, tier_s8, _, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="memecoin-2",
            symbol="MEME",
            route_type="CEX_DEX",
            entry_venue="binance",
            exit_venue="uniswap:eip155:1",
            has_dex=True,
        ),
        capacity=_cap(2500.0, 1.05),
        stability=stable,
        security=SecurityReport(chain_id="eip155:1", contract_address="0x5555"),
        trigger_net_spread_pct=1.05,
        wallet_status_verified=True,
        estimated_total_duration_s=74,
        max_leg_price_impact_pct=0.005,
        dex_pool_liquidity_usd=60_000.0,
        chain_public_mempool=True,
        dislocation_flags=meme_flags,
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S8",
            name="MEME 105% Stale 2.05x DEX Pool Quarantine",
            category="Stale Pool Defense",
            passed=(
                tier_s8 == "QUARANTINED"
                and "EXTREME_DEX_DISLOCATION_SUSPECT" in meme_flags
            ),
            detail=f"tier={tier_s8}, flags={meme_flags}",
        )
    )

    # S9: Production-profile thin-pool $5k optimal dynamic downsizing
    scenarios.append(asyncio.run(_run_s9_production_downsizing(settings, registry)))

    # S10: XSTRC Token-2022 ScaledUiAmount (1.10882) multiplier parity calibration
    now_v2 = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    strcx_mint = "Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH"
    usdc_sol = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    s10_path = CandidatePath(
        ts=now_v2,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="CEX_DEX",
        path_signature="bs:s10:xstrc:okx->raydium",
        path_summary="okx -> raydium",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=60,
        coarse_net_spread_pct=0.1066,
        raw_spread_pct=0.1128,
        entry_venue="okx",
        exit_venue="raydium",
        legs=[
            PathLegSpec(
                step=0,
                kind="CEX_SPOT_BUY",
                venue="okx",
                pair_or_route="XSTRC/USDT",
                in_asset_id="tether",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="USDT",
                out_symbol="XSTRC",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=1,
                kind="ONCHAIN_WITHDRAW",
                venue="okx",
                chain_id="solana:mainnet",
                pair_or_route="okx->solana:mainnet",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="XSTRC",
                out_symbol="XSTRC",
                in_contract=strcx_mint,
                out_contract=strcx_mint,
                fixed_fee_tokens=0.0,
                estimated_seconds=45,
            ),
            PathLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="raydium",
                chain_id="solana:mainnet",
                pair_or_route="STRCx->USDC",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="usd-coin",
                in_symbol="STRCx",
                out_symbol="USDC",
                in_contract=strcx_mint,
                out_contract=usdc_sol,
                fee_rate=0.0025,
                estimated_seconds=12,
            ),
        ],
    )
    s10_sim = simulate_multihop_path(
        capital_usd=5000.0,
        path=s10_path,
        edge_data=ResolvedEdgeData(
            cex_books_usd={
                ("okx", "XSTRC/USDT"): OrderBookSnapshot(
                    ts=now_v2,
                    venue_name="okx",
                    symbol="XSTRC/USDT",
                    bids=[OrderBookLevel(price_usd=93.70, qty=500.0)],
                    asks=[OrderBookLevel(price_usd=93.79, qty=500.0)],
                )
            },
            dex_ladders={
                ("solana:mainnet", strcx_mint, usdc_sol): DexQuoteLadder(
                    chain_id="solana:mainnet",
                    token_address=strcx_mint,
                    side="SELL",
                    quote_includes_dex_fee=True,
                    tiers=[
                        DexQuoteTier(amount_in=1.0, amount_out=104.21, gas_cost_usd=0.05),
                        DexQuoteTier(amount_in=100.0, amount_out=10200.0, gas_cost_usd=0.05),
                    ],
                )
            },
            token_parity={
                ("solana:mainnet", strcx_mint): TokenParitySnapshot(
                    chain_id="solana:mainnet",
                    contract_address=strcx_mint,
                    token_standard="SPL-Token-2022",
                    effective_multiplier=1.10882,
                    has_scaled_ui_amount=True,
                    probe_succeeded=True,
                )
            },
            cex_unit_basis={("okx", "strcx-tokenized-stock"): "SHARE_EQUIVALENT"},
        ),
    )
    s10_spread = s10_sim.simulation.net_spread_pct
    _, _, tier_s10, _, _ = score_and_classify_candidate(
        path=s10_path,
        capacity=_cap(5000.0, s10_spread),
        stability=stable,
        security=SecurityReport(chain_id="solana:mainnet", contract_address=strcx_mint),
        trigger_net_spread_pct=s10_spread,
        wallet_status_verified=True,
        estimated_total_duration_s=60,
        max_leg_price_impact_pct=0.02,
        dex_pool_liquidity_usd=80_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S10",
            name="XSTRC Token-2022 ScaledUiAmount (1.10882) Parity Trap",
            category="Unit Parity Defense",
            passed=(s10_spread < 0.005 and tier_s10 in ("REJECTED", "WATCHLIST")),
            detail=f"calibrated_net_spread={s10_spread:.4%}, tier={tier_s10}",
        )
    )

    # S11: 32m flat 10.66% phantom spread -> capped stability & quarantined if parity unverified
    s11_stab = StabilityMetrics(
        consecutive_duration_min=32.0,
        decay_slope_10m=-0.0001,
        bilateral_turnover_15m_usd=(5000.0, 5000.0),
        low_sell_turnover_warning=False,
    )
    _, bd_s11, tier_s11, rp_s11, _ = score_and_classify_candidate(
        path=s10_path,
        capacity=_cap(5000.0, 0.1066),
        stability=s11_stab,
        security=SecurityReport(chain_id="solana:mainnet", contract_address=strcx_mint),
        trigger_net_spread_pct=0.1066,
        wallet_status_verified=True,
        estimated_total_duration_s=84,
        max_leg_price_impact_pct=0.01,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
        unit_parity_verified=False,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S11",
            name="32m Flat 10.66% Phantom Spread Quarantine",
            category="Phantom Spread Defense",
            passed=(
                bd_s11.stability_score <= 6.0
                and tier_s11 == "QUARANTINED"
                and "PHANTOM_PERSISTENT_SPREAD" in rp_s11.dislocation_flags
            ),
            detail=f"stability_score={bd_s11.stability_score}, tier={tier_s11}, flags={rp_s11.dislocation_flags}",
        )
    )

    # S12: Asymmetric thin buy turnover ($109 buy vs $1,458 sell vs $5,000 clip)
    s12_stab = StabilityMetrics(
        consecutive_duration_min=5.0,
        decay_slope_10m=-0.005,
        bilateral_turnover_15m_usd=(109.0, 1458.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier_s12, rp_s12, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="thin-buy-token",
            symbol="THIN",
            route_type="CEX_DEX",
            entry_venue="okx",
            exit_venue="raydium",
            has_dex=True,
        ),
        capacity=_cap(5000.0, 0.25),
        stability=s12_stab,
        security=SecurityReport(chain_id="solana:mainnet", contract_address="Thin111"),
        trigger_net_spread_pct=0.25,
        wallet_status_verified=True,
        estimated_total_duration_s=60,
        max_leg_price_impact_pct=0.01,
        dex_pool_liquidity_usd=200_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=thresholds,
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S12",
            name="Asymmetric Thin Buy Turnover ($109 vs $5,000 Clip)",
            category="Bilateral Liquidity Defense",
            passed=(
                tier_s12 == "WATCHLIST"
                and "LOW_BUY_TURNOVER" in rp_s12.execution_risk_flags
                and "CLIP_EXCEEDS_TURNOVER" in rp_s12.execution_risk_flags
            ),
            detail=f"tier={tier_s12}, flags={rp_s12.execution_risk_flags}",
        )
    )

    # S13: Dominated trailing-CEX multi-hop route pruned vs same-chain direct DEX exit
    s13_direct = CandidatePath(
        ts=now_v2,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="CEX_DEX",
        path_signature="bs:s13:direct",
        path_summary="okx -> jupiter(USDC)",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=12,
        coarse_net_spread_pct=0.078,
        raw_spread_pct=0.082,
        entry_venue="okx",
        exit_venue="jupiter",
        legs=[
            PathLegSpec(
                step=0, kind="CEX_SPOT_BUY", venue="okx", pair_or_route="XSTRC/USDT",
                in_asset_id="tether", out_asset_id="strcx-tokenized-stock",
                in_symbol="USDT", out_symbol="XSTRC", estimated_seconds=2,
            ),
            PathLegSpec(
                step=1, kind="ONCHAIN_WITHDRAW", venue="okx", chain_id="solana:mainnet",
                pair_or_route="okx->solana:mainnet",
                in_asset_id="strcx-tokenized-stock", out_asset_id="strcx-tokenized-stock",
                in_symbol="XSTRC", out_symbol="XSTRC", estimated_seconds=8,
            ),
            PathLegSpec(
                step=2, kind="DEX_SWAP", venue="jupiter", chain_id="solana:mainnet",
                pair_or_route="STRCx->USDC",
                in_asset_id="strcx-tokenized-stock", out_asset_id="usd-coin",
                in_symbol="STRCx", out_symbol="USDC", estimated_seconds=2,
            ),
        ],
    )
    s13_dominated = CandidatePath(
        ts=now_v2,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="MULTI_HOP",
        path_signature="bs:s13:dominated",
        path_summary="okx -> raydium(CBBTC) -> backpack",
        hop_count=3,
        leg_count=5,
        estimated_total_duration_s=84,
        coarse_net_spread_pct=0.080,
        raw_spread_pct=0.086,
        entry_venue="okx",
        exit_venue="backpack",
        legs=[
            *s13_direct.legs[:2],
            PathLegSpec(
                step=2, kind="DEX_SWAP", venue="raydium", chain_id="solana:mainnet",
                pair_or_route="STRCx->CBBTC",
                in_asset_id="strcx-tokenized-stock", out_asset_id="coinbase-wrapped-btc",
                in_symbol="STRCx", out_symbol="CBBTC", estimated_seconds=2,
            ),
            PathLegSpec(
                step=3, kind="ONCHAIN_DEPOSIT", venue="backpack", chain_id="solana:mainnet",
                pair_or_route="solana:mainnet->backpack",
                in_asset_id="coinbase-wrapped-btc", out_asset_id="bitcoin",
                in_symbol="CBBTC", out_symbol="BTC", estimated_seconds=70,
            ),
            PathLegSpec(
                step=4, kind="CEX_SPOT_SELL", venue="backpack", pair_or_route="BTC/USDC",
                in_asset_id="bitcoin", out_asset_id="usd-coin",
                in_symbol="BTC", out_symbol="USDC", estimated_seconds=2,
            ),
        ],
    )
    s13_kept, s13_pruned = prune_dominated_multihop_paths(
        [s13_dominated, s13_direct], latency_hurdle_bps_per_s=1.0
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S13",
            name="Dominated 84s Trailing-CEX Multi-Hop Pruned vs 12s Direct DEX",
            category="Route Dominance Pruning",
            passed=(
                s13_pruned == 1
                and len(s13_kept) == 1
                and s13_kept[0].path_signature == s13_direct.path_signature
            ),
            detail=f"pruned={s13_pruned}, kept={[p.path_signature for p in s13_kept]}",
        )
    )

    # S14: GRAM +19.90% dead-bridge orphan wrapped TONCOIN trap (unverified persistent channel +
    # ref-vs-sim quote discrepancy + thin $24 buy turnover + TOKEN_MIGRATION_MISMATCH clamp)
    s14_qflags = detect_quote_consistency_discrepancy(
        0.7303, 0.8269, 0.2276, max_abs_diff_pct=thresholds.max_ref_vs_sim_gross_spread_diff_pct
    )
    s14_stab = StabilityMetrics(
        consecutive_duration_min=57.0,
        decay_slope_10m=-0.0012,
        bilateral_turnover_15m_usd=(24.0, 6294.0),
        low_sell_turnover_warning=False,
    )
    _, _, tier_s14, rp_s14, _ = score_and_classify_candidate(
        path=_dummy_path(
            canonical_id="toncoin-gram",
            symbol="GRAM",
            route_type="MULTI_HOP",
            entry_venue="uniswap",
            exit_venue="okx",
            has_dex=True,
            est_s=499,
        ),
        capacity=_cap(5000.0, 0.1990),
        stability=s14_stab,
        security=SecurityReport(
            chain_id="eip155:1",
            contract_address="0x582d872a1b094fc48f5de31d3b73f2d9be47def1",
            is_mintable=True,
        ),
        trigger_net_spread_pct=0.1990,
        wallet_status_verified=False,
        estimated_total_duration_s=499,
        max_leg_price_impact_pct=0.03,
        dex_pool_liquidity_usd=40_000.0,
        chain_public_mempool=True,
        dislocation_flags=s14_qflags,
        thresholds=thresholds,
    )
    s14_llm_clamped = map_diligence_to_verdict_label(
        AIDiligenceResult(
            verdict="SPECULATIVE_OPPORTUNITY",
            risk_score=5,
            root_cause_category="TOKEN_MIGRATION_MISMATCH",
            recommended_max_capital_usd=5000.0,
        )
    )
    scenarios.append(
        BlackSwanScenarioResult(
            scenario_id="S14",
            name="GRAM +19.90% Dead-Bridge Orphan Wrapped TONCOIN Trap",
            category="Dead-Bridge & Migration Defense",
            passed=(
                tier_s14 == "QUARANTINED"
                and "UNVERIFIED_PERSISTENT_CHANNEL" in rp_s14.dislocation_flags
                and "QUOTE_CONSISTENCY_MISMATCH" in rp_s14.dislocation_flags
                and "LOW_BUY_TURNOVER" in rp_s14.execution_risk_flags
                and s14_llm_clamped == "TRAP"
            ),
            detail=f"tier={tier_s14}, disloc={rp_s14.dislocation_flags}, llm={s14_llm_clamped}",
        )
    )

    passed_count = sum(1 for s in scenarios if s.passed)
    return BlackSwanSignoffReport(
        generated_at=datetime.now(timezone.utc),
        config_path=str(config_path),
        total_scenarios=len(scenarios),
        passed_scenarios=passed_count,
        passed=(passed_count == len(scenarios)),
        scenarios=scenarios,
    )


def render_black_swan_markdown(report: BlackSwanSignoffReport) -> str:
    """Render a GFM Markdown M3-B Black-Swan Signoff Report."""
    lines = [
        "# M3-B Black-Swan Replay Signoff Report",
        "",
        f"- **Generated At (UTC)**: `{report.generated_at.isoformat()}`",
        f"- **Config Profile**: `{report.config_path}`",
        f"- **Overall Verdict**: `{'PASS' if report.passed else 'FAIL'}` ({report.passed_scenarios}/{report.total_scenarios})",
        "",
        "| ID | Scenario | Category | Status | Detail |",
        "| :--- | :--- | :--- | :---: | :--- |",
    ]
    for sc in report.scenarios:
        status = "PASS" if sc.passed else "FAIL"
        lines.append(f"| {sc.scenario_id} | {sc.name} | {sc.category} | {status} | {sc.detail} |")
    lines.append("")
    return "\n".join(lines)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-monitor-blackswan",
        description="Run deterministic M3-B Black-Swan replay suite (S1-S9) under 20% production profile.",
    )
    parser.add_argument(
        "--config",
        default=str(DEFAULT_PROD_CONFIG),
        help="Production YAML profile path.",
    )
    parser.add_argument("--json", dest="as_json", action="store_true", help="Emit JSON report.")
    parser.add_argument("--output", default=None, help="Optional Markdown signoff output path.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(list(argv) if argv is not None else None)
    report = run_black_swan_suite(Path(args.config))
    md = render_black_swan_markdown(report)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(md, encoding="utf-8")
    if args.as_json:
        print(report.model_dump_json(indent=2))
    elif args.output:
        print(
            f"M3-B Black-Swan signoff report written to {args.output} "
            f"({report.passed_scenarios}/{report.total_scenarios}, passed={report.passed})"
        )
    else:
        print(md)
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
