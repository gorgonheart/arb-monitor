from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import (
    ChainRegistry,
    normalize_contract_address,
    parse_multiplier_symbol,
)
from arb_monitor.models.alert import AIDiligenceResult, AnomalyCandidate, SecurityReport
from arb_monitor.models.analysis import (
    CapacityProfile,
    RawSpreadCandidate,
    SpreadSimulation,
    StabilityMetrics,
    VerifiedSpreadRecord,
)
from arb_monitor.models.asset import CanonicalAsset, VenueAssetMapping
from arb_monitor.models.market import (
    BridgeQuoteLadder,
    BridgeQuoteTier,
    CoarseQuote,
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
)


def test_chain_normalizer_aliases_direct_ids_and_address_casing():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))

    assert reg.normalize_chain("BEP20") == "eip155:56"
    assert reg.normalize_chain("BNB Smart Chain") == "eip155:56"
    assert reg.normalize_chain("  bnb_smart_chain  ") == "eip155:56"
    assert reg.normalize_chain("ARBONE") == "eip155:42161"
    assert reg.normalize_chain("ERC20") == "eip155:1"
    assert reg.normalize_chain("Base Mainnet") == "eip155:8453"
    assert reg.normalize_chain("SPL") == "solana:mainnet"
    assert reg.normalize_chain("eip155:56") == "eip155:56"
    assert reg.normalize_chain("solana:mainnet") == "solana:mainnet"
    assert reg.normalize_chain("UNKNOWN_CHAIN") is None

    eth_info = reg.get_chain("eip155:1")
    assert eth_info is not None
    assert eth_info.dexscreener_id == "ethereum"
    assert eth_info.geckoterminal_id == "eth"
    assert eth_info.goplus_chain_id == "1"
    assert eth_info.lifi_chain_id == 1
    assert eth_info.quote_token.symbol == "USDC"

    sol_info = reg.get_chain("solana:mainnet")
    assert sol_info is not None
    assert sol_info.lifi_chain_id == 1151111081099710

    assert (
        normalize_contract_address("eip155:1", " 0x6982508145454Ce325dDbE47a25d4ec3d2311933 ")
        == "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    )
    sol_mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    assert normalize_contract_address("solana:mainnet", f"  {sol_mint}  ") == sol_mint


def test_parse_multiplier_symbol():
    assert parse_multiplier_symbol("1000PEPE") == (Decimal("1000"), "PEPE")
    assert parse_multiplier_symbol("1000pepe") == (Decimal("1000"), "PEPE")
    assert parse_multiplier_symbol("1000000MOG") == (Decimal("1000000"), "MOG")
    assert parse_multiplier_symbol("PEPE") == (Decimal("1"), "PEPE")
    assert parse_multiplier_symbol("1INCH") == (Decimal("1"), "1INCH")
    assert parse_multiplier_symbol("10SET") == (Decimal("1"), "10SET")


def test_security_report_hard_reject_and_risk_flags():
    safe = SecurityReport(
        chain_id="eip155:8453",
        contract_address="0xabc",
        buy_tax=0.02,
        sell_tax=0.03,
    )
    assert safe.effective_transfer_tax == 0.0
    assert safe.hard_reject is False
    assert safe.risk_flags == []

    high_tax = SecurityReport(
        chain_id="eip155:8453",
        contract_address="0xabc",
        buy_tax=0.08,
        sell_tax=0.09,
    )
    assert high_tax.hard_reject is True
    assert "HIGH_COMBINED_TAX" in high_tax.risk_flags

    token_2022_fee = SecurityReport(
        chain_id="solana:mainnet",
        contract_address="So11111111111111111111111111111111111111112",
        transfer_fee=0.16,
    )
    assert token_2022_fee.effective_transfer_tax == 0.16
    assert token_2022_fee.hard_reject is True
    assert "HIGH_COMBINED_TAX" in token_2022_fee.risk_flags

    honeypot = SecurityReport(
        chain_id="eip155:56",
        contract_address="0xdef",
        is_honeypot=True,
        is_mintable=True,
        can_take_back_ownership=True,
        is_blacklisted=True,
    )
    assert honeypot.hard_reject is True
    assert "HONEYPOT" in honeypot.risk_flags
    assert "MINTABLE" in honeypot.risk_flags
    assert "OWNERSHIP_RECLAIMABLE" in honeypot.risk_flags
    assert "BLACKLIST_ENABLED" in honeypot.risk_flags

    pausable = SecurityReport(
        chain_id="eip155:42161",
        contract_address="0x123",
        transfer_pausable=True,
    )
    assert pausable.hard_reject is True
    assert "TRANSFER_PAUSABLE" in pausable.risk_flags


def test_ai_diligence_result_bounds():
    valid = AIDiligenceResult(
        verdict="HIGH_CONFIDENCE_OPPORTUNITY",
        risk_score=2,
        root_cause_category="NEW_LISTING_FRAGMENTATION",
        recommended_max_capital_usd=1000.0,
        stability_assessment="Spread narrowing steadily over 5m.",
        red_flags=[],
        evidence_summary="No security flags; CEX and DEX liquidity verified.",
        verification_checklist_for_human=["Check CEX deposit memo", "Verify pool depth"],
    )
    assert valid.risk_score == 2

    with pytest.raises(ValidationError):
        AIDiligenceResult(
            verdict="LIKELY_TRAP",
            risk_score=11,
            root_cause_category="UNKNOWN",
            recommended_max_capital_usd=0.0,
            stability_assessment="ok",
            red_flags=[],
            evidence_summary="ok",
            verification_checklist_for_human=[],
        )

    with pytest.raises(ValidationError):
        AIDiligenceResult(
            verdict="LIKELY_TRAP",
            risk_score=0,
            root_cause_category="UNKNOWN",
            recommended_max_capital_usd=0.0,
            stability_assessment="ok",
            red_flags=[],
            evidence_summary="ok",
            verification_checklist_for_human=[],
        )

    with pytest.raises(ValidationError):
        AIDiligenceResult(
            verdict="LIKELY_TRAP",
            risk_score=5,
            root_cause_category="UNKNOWN",
            recommended_max_capital_usd=0.0,
            stability_assessment="x" * 301,
            red_flags=[],
            evidence_summary="ok",
            verification_checklist_for_human=[],
        )

    with pytest.raises(ValidationError):
        AIDiligenceResult(
            verdict="LIKELY_TRAP",
            risk_score=5,
            root_cause_category="UNKNOWN",
            recommended_max_capital_usd=0.0,
            stability_assessment="ok",
            red_flags=[],
            evidence_summary="x" * 501,
            verification_checklist_for_human=[],
        )


def test_dex_and_bridge_quote_ladder_interpolation():
    dex_ladder = DexQuoteLadder(
        chain_id="eip155:8453",
        token_address="0xabc",
        side="BUY",
        tiers=[
            DexQuoteTier(amount_in=500.0, amount_out=450.0, gas_cost_usd=0.04),
            DexQuoteTier(amount_in=100.0, amount_out=100.0, gas_cost_usd=0.02),
            DexQuoteTier(amount_in=5000.0, amount_out=4000.0, gas_cost_usd=0.10),
        ],
    )
    # Exact anchor
    exact = dex_ladder.quote_for_input(100.0)
    assert exact is not None
    assert exact.amount_out == pytest.approx(100.0)
    assert exact.gas_cost_usd == pytest.approx(0.02)

    # Piecewise-linear interpolation of rate (amount_out/amount_in) and gas_cost_usd
    # Between 100 (rate=1.0, gas=0.02) and 500 (rate=0.9, gas=0.04) at 300 (t=0.5):
    # rate = 0.95 -> amount_out = 285.0, gas = 0.03
    mid = dex_ladder.quote_for_input(300.0)
    assert mid is not None
    assert mid.amount_in == pytest.approx(300.0)
    assert mid.amount_out == pytest.approx(285.0)
    assert mid.gas_cost_usd == pytest.approx(0.03)

    # Below min anchor scales proportionally using min_tier rate and gas_cost_usd
    below = dex_ladder.quote_for_input(50.0)
    assert below is not None
    assert below.amount_in == pytest.approx(50.0)
    assert below.amount_out == pytest.approx(50.0)
    assert below.gas_cost_usd == pytest.approx(0.02)

    # Above max anchor or non-positive returns None
    assert dex_ladder.quote_for_input(5001.0) is None
    assert dex_ladder.quote_for_input(0.0) is None
    assert dex_ladder.quote_for_input(-10.0) is None

    empty_dex = DexQuoteLadder(chain_id="eip155:8453", token_address="0xabc", side="SELL", tiers=[])
    assert empty_dex.quote_for_input(100.0) is None

    bridge_ladder = BridgeQuoteLadder(
        from_chain_id="eip155:8453",
        to_chain_id="solana:mainnet",
        tiers=[
            BridgeQuoteTier(
                amount_in_tokens=100.0,
                to_amount_tokens=99.0,
                bridge_fee_usd=1.0,
                gas_cost_usd=0.20,
                estimated_seconds=60,
            ),
            BridgeQuoteTier(
                amount_in_tokens=500.0,
                to_amount_tokens=485.0,
                bridge_fee_usd=3.0,
                gas_cost_usd=0.40,
                estimated_seconds=120,
            ),
        ],
    )
    b_exact = bridge_ladder.quote_for_input(500.0)
    assert b_exact is not None
    assert b_exact.to_amount_tokens == pytest.approx(485.0)

    # Midpoint 300 (t=0.5): rate = (0.99 + 0.97)/2 = 0.98 -> 294.0; fee=2.0; gas=0.30
    b_mid = bridge_ladder.quote_for_input(300.0)
    assert b_mid is not None
    assert b_mid.to_amount_tokens == pytest.approx(294.0)
    assert b_mid.bridge_fee_usd == pytest.approx(2.0)
    assert b_mid.gas_cost_usd == pytest.approx(0.30)

    # Below min anchor (50): rate=0.99 -> 49.5; fee=1.0; gas=0.20
    b_below = bridge_ladder.quote_for_input(50.0)
    assert b_below is not None
    assert b_below.to_amount_tokens == pytest.approx(49.5)
    assert b_below.bridge_fee_usd == pytest.approx(1.0)
    assert b_below.gas_cost_usd == pytest.approx(0.20)

    assert bridge_ladder.quote_for_input(600.0) is None


def test_settings_example_loads_initial_4_cexs_and_4_chains(monkeypatch):
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    cex_ids = [c.id for c in settings.cexs if c.enabled and c.venue_class == "CEX"]
    all_cex_ids = [c.id for c in settings.cexs if c.venue_class == "CEX"]
    hybrid_ids = [c.id for c in settings.cexs if c.enabled and c.venue_class == "HYBRID_DEX"]
    assert cex_ids == ["binance"]
    assert all_cex_ids == ["binance", "okx", "gate", "mexc"]
    assert hybrid_ids == ["hyperliquid", "aster", "backpack"]
    gate_cfg = next(c for c in settings.cexs if c.id == "gate")
    assert gate_cfg.ccxt_id == "gate"
    assert gate_cfg.coingecko_exchange_id == "gate"
    assert gate_cfg.taker_fee == pytest.approx(0.002)
    assert settings.enabled_chains == [
        "eip155:1",
        "solana:mainnet",
        "eip155:56",
        "tron:mainnet",
        "eip155:42161",
        "eip155:8453",
        "eip155:999",
    ]
    assert settings.thresholds.coarse_spread_pct == pytest.approx(0.15)
    assert settings.thresholds.net_spread_pct == pytest.approx(0.20)
    assert settings.thresholds.ladder_sizes_usd == [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]
    assert settings.fsm.cooldown_minutes == pytest.approx(30.0)
    assert settings.scheduler.chain_registry_path == "config/chain_registry.yaml"

    monkeypatch.setenv("ARB_MONITOR__THRESHOLDS__NET_SPREAD_PCT", "0.25")
    overridden = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    assert overridden.thresholds.net_spread_pct == pytest.approx(0.25)


def test_pyproject_declares_required_runtime_dependencies() -> None:
    import tomllib

    data = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    deps = data["project"]["dependencies"]
    joined = "\n".join(deps)
    for pkg in ("rich", "fastapi", "uvicorn", "python-dotenv"):
        assert pkg in joined
    assert any(d.startswith("ccxt>=4.0,<5.0") for d in deps)


def test_domain_models_smoke_construction():
    now = datetime(2026, 11, 26, 9, 0, tzinfo=timezone.utc)
    asset = CanonicalAsset(canonical_id="pepe", symbol="PEPE", coingecko_id="pepe")
    mapping = VenueAssetMapping(
        canonical_id="pepe",
        venue_type="CEX",
        venue_name="binance",
        venue_symbol="1000PEPE/USDT",
        base_symbol="PEPE",
        unit_multiplier=Decimal("1000"),
        chain_id="eip155:1",
        contract_address="0x6982508145454ce325ddbe47a25d4ec3d2311933",
    )
    buy_q = CoarseQuote(
        ts=now,
        canonical_id=asset.canonical_id,
        symbol="PEPE",
        venue_type="CEX",
        venue_name="binance",
        venue_key="binance",
        pool_or_pair="1000PEPE/USDT",
        price_usd=0.000010,
    )
    sell_q = CoarseQuote(
        ts=now,
        canonical_id=asset.canonical_id,
        symbol="PEPE",
        venue_type="DEX",
        venue_name="uniswap_v3",
        venue_key="uniswap_v3:eip155:1",
        chain_id="eip155:1",
        pool_or_pair="0xpool",
        price_usd=0.000013,
        liquidity_usd=50000.0,
    )
    book = OrderBookSnapshot(
        ts=now,
        venue_name="binance",
        symbol="1000PEPE/USDT",
        bids=[OrderBookLevel(price_usd=0.000010, qty=1000.0)],
        asks=[OrderBookLevel(price_usd=0.000011, qty=1000.0)],
    )
    cand = RawSpreadCandidate(
        ts=now,
        canonical_id="pepe",
        symbol="PEPE",
        buy_quote=buy_q,
        sell_quote=sell_q,
        route_type="CEX_DEX",
        transfer_chain_id="eip155:1",
        raw_spread_pct=0.30,
    )
    sim = SpreadSimulation(capital_usd=500.0, feasible=True, net_profit_usd=120.0, net_spread_pct=0.24)
    cap = CapacityProfile(
        simulations=[sim],
        optimal_size_usd=500.0,
        max_viable_capital_usd=500.0,
        max_single_profit_usd=120.0,
        sweet_spot_label="MICRO",
    )
    stab = StabilityMetrics(consecutive_duration_min=3, decay_slope_10m=-0.01)
    anomaly = AnomalyCandidate(
        raw_candidate=cand,
        capacity=cap,
        stability=stab,
        trigger_net_spread_pct=0.24,
    )
    record = VerifiedSpreadRecord(
        ts=now,
        canonical_id="pepe",
        buy_venue="binance",
        sell_venue="uniswap_v3:eip155:1",
        route_type="CEX_DEX",
        raw_spread_pct=0.30,
        net_spread_500_pct=0.24,
    )
    assert mapping.unit_multiplier == Decimal("1000")
    assert book.bids[0].price_usd == pytest.approx(0.000010)
    assert anomaly.trigger_net_spread_pct == pytest.approx(0.24)
    assert record.ai_verdict == "SKIPPED"


def test_parse_multiplier_symbol_handles_1m_and_1k_without_breaking_1inch() -> None:
    assert parse_multiplier_symbol("1MBABYDOGE") == (Decimal("1000000"), "BABYDOGE")
    assert parse_multiplier_symbol("1KPEPE") == (Decimal("1000"), "PEPE")
    assert parse_multiplier_symbol("10KSHIB") == (Decimal("10000"), "SHIB")
    assert parse_multiplier_symbol("100KSATS") == (Decimal("100000"), "SATS")
    assert parse_multiplier_symbol("1000PEPE") == (Decimal("1000"), "PEPE")
    assert parse_multiplier_symbol("1INCH") == (Decimal("1"), "1INCH")
    assert parse_multiplier_symbol("1M") == (Decimal("1"), "1M")


def test_chain_registry_loads_default_gas_and_withdraw_fallbacks() -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    expected = {
        "eip155:1": (4.50, 1.80, 5.00),
        "eip155:56": (0.15, 0.06, 0.50),
        "eip155:42161": (0.08, 0.03, 0.50),
        "eip155:8453": (0.03, 0.01, 0.50),
        "solana:mainnet": (0.02, 0.005, 0.50),
        "eip155:999": (0.05, 0.02, 0.50),
        "tron:mainnet": (1.80, 1.20, 1.00),
    }
    for chain_id, (swap_gas, transfer_gas, wd_fee) in expected.items():
        info = reg.get_chain(chain_id)
        assert info is not None
        assert info.default_swap_gas_usd == pytest.approx(swap_gas)
        assert info.default_transfer_gas_usd == pytest.approx(transfer_gas)
        assert info.default_withdraw_fee_usd == pytest.approx(wd_fee)


def test_legacy_leg_and_paper_models_deserialize_with_zero_cost_defaults() -> None:
    from arb_monitor.models.handoff import ExecutionLegSpec
    from arb_monitor.models.path import SimulatedLegResult
    from arb_monitor.paper.models import PaperTradeLegEval, PaperTradeRecord

    now = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)

    sim_leg = SimulatedLegResult.model_validate(
        {
            "step": 1,
            "kind": "CEX_SPOT_BUY",
            "venue": "binance",
            "pair_or_route": "SOL/USDT",
            "in_asset": "USDT",
            "out_asset": "SOL",
            "in_amount": 500.0,
            "out_amount": 2.5,
            "min_out_amount": 2.47,
            "fee_usd": 0.5,
            "estimated_seconds": 2,
        }
    )
    assert sim_leg.trading_fee_usd == 0.0
    assert sim_leg.gas_fee_usd == 0.0
    assert sim_leg.estimated_slippage_usd == 0.0

    exec_leg = ExecutionLegSpec.model_validate(
        {
            "step": 1,
            "kind": "DEX_SWAP",
            "venue": "raydium",
            "chain_id": "solana:mainnet",
            "pair_or_route": "SOL->USDC",
            "in_asset": "SOL",
            "out_asset": "USDC",
            "in_amount": 2.5,
            "expected_out_amount": 520.0,
            "min_out_amount": 514.8,
            "fee_usd": 0.02,
            "estimated_seconds": 5,
        }
    )
    assert exec_leg.trading_fee_usd == 0.0
    assert exec_leg.gas_fee_usd == 0.0
    assert exec_leg.estimated_slippage_usd == 0.0

    spread_sim = SpreadSimulation.model_validate(
        {"capital_usd": 500.0, "feasible": True, "net_profit_usd": 19.5, "net_spread_pct": 0.039}
    )
    assert spread_sim.total_trading_fee_usd == 0.0
    assert spread_sim.total_gas_fee_usd == 0.0
    assert spread_sim.total_slippage_usd == 0.0

    paper_leg = PaperTradeLegEval.model_validate(
        {
            "step": 1,
            "kind": "CEX_SPOT_BUY",
            "venue": "binance",
            "pair_or_route": "SOL/USDT",
            "phase": "ENTRY_LOCKED",
            "in_amount": 500.0,
            "predicted_out_amount": 2.5,
            "realized_out_amount": 2.5,
        }
    )
    assert paper_leg.trading_fee_usd == 0.0
    assert paper_leg.gas_fee_usd == 0.0
    assert paper_leg.estimated_slippage_usd == 0.0

    paper_rec = PaperTradeRecord.model_validate(
        {
            "trade_id": "t-1",
            "candidate_id": "c-1",
            "path_signature": "sig-1",
            "route_type": "CEX_DEX",
            "target_canonical_id": "solana",
            "target_symbol": "SOL",
            "handoff_tier": "TIER_A_TRIAL_EXEC",
            "capital_mode": "trial",
            "t0_ts": now,
            "t_exit_ts": now,
            "simulated_transit_s": 30.0,
            "capital_usd": 500.0,
            "predicted_net_spread_pct": 0.08,
            "predicted_net_profit_usd": 40.0,
            "realized_v_out_usd": 538.0,
            "realized_net_spread_pct": 0.076,
            "realized_net_profit_usd": 38.0,
            "drift_usd": -2.0,
            "drift_bps": -40.0,
            "exit_feasible": True,
            "win": True,
            "legs_json": "[]",
        }
    )
    assert paper_rec.total_trading_fee_usd == 0.0
    assert paper_rec.total_gas_fee_usd == 0.0
    assert paper_rec.total_slippage_usd == 0.0
