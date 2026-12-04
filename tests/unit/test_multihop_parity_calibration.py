"""Unit tests for parity-adjusted multi-hop simulation (Token-2022 / ERC-4626 calibration)."""

from __future__ import annotations

from datetime import datetime, timezone
import pytest

from arb_monitor.collectors.token_parity import (
    TokenParitySnapshot,
    detect_parity_dislocation_flags,
)
from arb_monitor.engine.multihop_sim import ResolvedEdgeData, simulate_multihop_path
from arb_monitor.models.market import (
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
)
from arb_monitor.models.path import CandidatePath, PathLegSpec

STRCX_MINT = "Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH"
USDC_SOL = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def test_xstrc_withdraw_applies_scaled_multiplier_and_turns_spread_negative() -> None:
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="CEX_DEX",
        path_signature="xstrc:okx->raydium",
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
                in_contract=STRCX_MINT,
                out_contract=STRCX_MINT,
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
                in_contract=STRCX_MINT,
                out_contract=USDC_SOL,
                fee_rate=0.0025,
                estimated_seconds=12,
            ),
        ],
    )

    parity = TokenParitySnapshot(
        chain_id="solana:mainnet",
        contract_address=STRCX_MINT,
        token_standard="SPL-Token-2022",
        effective_multiplier=1.10882,
        has_scaled_ui_amount=True,
        probe_succeeded=True,
    )
    edge_data = ResolvedEdgeData(
        cex_books_usd={
            ("okx", "XSTRC/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="okx",
                symbol="XSTRC/USDT",
                bids=[OrderBookLevel(price_usd=93.70, qty=100.0)],
                asks=[OrderBookLevel(price_usd=93.79, qty=100.0)],
            )
        },
        dex_ladders={
            ("solana:mainnet", STRCX_MINT, USDC_SOL): DexQuoteLadder(
                chain_id="solana:mainnet",
                token_address=STRCX_MINT,
                side="SELL",
                quote_includes_dex_fee=True,
                tiers=[
                    DexQuoteTier(amount_in=1.0, amount_out=104.21, gas_cost_usd=0.05),
                    DexQuoteTier(amount_in=10.0, amount_out=1042.10, gas_cost_usd=0.05),
                ],
            )
        },
        token_parity={("solana:mainnet", STRCX_MINT): parity},
        cex_unit_basis={("okx", "strcx-tokenized-stock"): "SHARE_EQUIVALENT"},
    )

    sim = simulate_multihop_path(capital_usd=500.0, path=path, edge_data=edge_data)
    assert sim.simulation.feasible is True
    withdraw_leg = sim.leg_results[1]
    assert "parity_withdraw_div:1.108820" in withdraw_leg.guard_note
    # 500 USD / 93.79 * (1 - 0.001) = 5.32572769 shares -> / 1.10882 = 4.803059 raw STRCx
    expected_raw = (500.0 / 93.79) * (1.0 - 0.001) / 1.10882
    assert withdraw_leg.out_amount == pytest.approx(expected_raw, rel=1e-3)
    # 4.803059 * 104.21 = ~500.53 USD gross, minus gas/fees -> near zero or slight negative/tiny
    assert sim.simulation.net_spread_pct < 0.005  # No longer phantom +10.66%!


def test_deposit_applies_scaled_multiplier_inverse() -> None:
    now = datetime(2026, 12, 4, 12, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="strcx-tokenized-stock",
        target_symbol="XSTRC",
        route_type="DEX_CEX",
        path_signature="xstrc:raydium->okx",
        path_summary="raydium -> okx",
        hop_count=2,
        leg_count=3,
        estimated_total_duration_s=60,
        coarse_net_spread_pct=0.02,
        raw_spread_pct=0.03,
        entry_venue="raydium",
        exit_venue="okx",
        legs=[
            PathLegSpec(
                step=0,
                kind="DEX_SWAP",
                venue="raydium",
                chain_id="solana:mainnet",
                pair_or_route="USDC->STRCx",
                in_asset_id="usd-coin",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="USDC",
                out_symbol="STRCx",
                in_contract=USDC_SOL,
                out_contract=STRCX_MINT,
                fee_rate=0.0025,
                estimated_seconds=12,
            ),
            PathLegSpec(
                step=1,
                kind="ONCHAIN_DEPOSIT",
                venue="okx",
                chain_id="solana:mainnet",
                pair_or_route="solana:mainnet->okx",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="strcx-tokenized-stock",
                in_symbol="STRCx",
                out_symbol="XSTRC",
                in_contract=STRCX_MINT,
                out_contract=STRCX_MINT,
                estimated_seconds=45,
            ),
            PathLegSpec(
                step=2,
                kind="CEX_SPOT_SELL",
                venue="okx",
                pair_or_route="XSTRC/USDT",
                in_asset_id="strcx-tokenized-stock",
                out_asset_id="tether",
                in_symbol="XSTRC",
                out_symbol="USDT",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
        ],
    )

    parity = TokenParitySnapshot(
        chain_id="solana:mainnet",
        contract_address=STRCX_MINT,
        token_standard="SPL-Token-2022",
        effective_multiplier=1.10882,
        has_scaled_ui_amount=True,
        probe_succeeded=True,
    )
    edge_data = ResolvedEdgeData(
        dex_ladders={
            ("solana:mainnet", USDC_SOL, STRCX_MINT): DexQuoteLadder(
                chain_id="solana:mainnet",
                token_address=STRCX_MINT,
                side="BUY",
                quote_includes_dex_fee=True,
                tiers=[
                    DexQuoteTier(amount_in=500.0, amount_out=5.0, gas_cost_usd=0.05),
                ],
            )
        },
        cex_books_usd={
            ("okx", "XSTRC/USDT"): OrderBookSnapshot(
                ts=now,
                venue_name="okx",
                symbol="XSTRC/USDT",
                bids=[OrderBookLevel(price_usd=93.79, qty=100.0)],
                asks=[OrderBookLevel(price_usd=93.90, qty=100.0)],
            )
        },
        token_parity={("solana:mainnet", STRCX_MINT): parity},
        cex_unit_basis={("okx", "strcx-tokenized-stock"): "SHARE_EQUIVALENT"},
    )

    sim = simulate_multihop_path(capital_usd=500.0, path=path, edge_data=edge_data)
    assert sim.simulation.feasible is True
    deposit_leg = sim.leg_results[1]
    assert "parity_deposit_mul:1.108820" in deposit_leg.guard_note
    assert deposit_leg.out_amount == pytest.approx(5.0 * 1.10882, rel=1e-4)


def test_unverified_parity_or_failed_probe_emits_quarantine_flag() -> None:
    scaled = TokenParitySnapshot(
        chain_id="solana:mainnet",
        contract_address=STRCX_MINT,
        has_scaled_ui_amount=True,
        effective_multiplier=1.10882,
        probe_succeeded=True,
    )
    failed = TokenParitySnapshot(
        chain_id="solana:mainnet",
        contract_address=STRCX_MINT,
        probe_succeeded=False,
        probe_error="timeout",
    )
    assert detect_parity_dislocation_flags(scaled, "UNKNOWN") == ["UNIT_PARITY_UNVERIFIED"]
    assert detect_parity_dislocation_flags(failed, "SHARE_EQUIVALENT", is_tokenized_stock=True) == [
        "UNIT_PARITY_UNVERIFIED"
    ]
    assert detect_parity_dislocation_flags(scaled, "SHARE_EQUIVALENT", is_tokenized_stock=True) == []
