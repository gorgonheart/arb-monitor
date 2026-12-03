from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.collectors.dex_quote import DexQuoteCollector
from arb_monitor.config import AggregatorsConfig, AppSettings, CEXVenueConfig, ThresholdsConfig
from arb_monitor.engine.edge_cache import build_amm_reserve_fallback_ladder
from arb_monitor.engine.multihop_sim import ResolvedEdgeData, simulate_multihop_path
from arb_monitor.engine.scoring import score_and_classify_candidate
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.alert import SecurityReport
from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, StabilityMetrics
from arb_monitor.models.market import (
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
)
from arb_monitor.models.path import CandidatePath, PathLegSpec

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


def _encode_uint256_array(values: list[int]) -> str:
    # ABI dynamic uint256[] return: offset(32) + length(len) + elements
    parts = [f"{32:064x}", f"{len(values):064x}"]
    parts.extend(f"{v:064x}" for v in values)
    return "".join(parts)


@pytest.mark.asyncio
async def test_kyberswap_primary_and_isolated_breaker_fallback_to_lifi() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    tok = "0x6982508145454ce325ddbe47a25d4ec3d2311933"

    kyber_mode = {"fail": False}
    calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.host)
        if request.url.host == "aggregator-api.kyberswap.com":
            if kyber_mode["fail"]:
                return httpx.Response(503, json={"error": "kyber down"})
            amt_in = int(request.url.params["amountIn"])
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "routeSummary": {
                            "amountOut": str(amt_in * 2),
                            "gasUsd": "0.18",
                        }
                    },
                },
            )
        if request.url.host == "li.quest":
            amt_in = int(request.url.params["fromAmount"])
            return httpx.Response(
                200,
                json={
                    "estimate": {
                        "toAmount": str(amt_in * 2),
                        "gasCosts": [{"amountUSD": "0.35"}],
                    }
                },
            )
        return httpx.Response(404)

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        failure_threshold=3,
        enable_kyberswap=True,
    )
    try:
        ladder1 = await collector.fetch_buy_ladder(eth_chain, tok, 6, anchor_sizes_usd=[100.0])
        assert ladder1 is not None
        assert calls == ["aggregator-api.kyberswap.com"]
        assert ladder1.tiers[0].gas_cost_usd == pytest.approx(0.18)

        # Now KyberSwap fails 503 across 3 concurrent tiers -> kyberswap:eip155:1 trips,
        # but all 3 tiers still succeed immediately via li.quest fallback!
        kyber_mode["fail"] = True
        calls.clear()
        ladder2 = await collector.fetch_buy_ladder(
            eth_chain, tok, 6, anchor_sizes_usd=[100.0, 500.0, 5000.0]
        )
        assert ladder2 is not None
        assert len(ladder2.tiers) == 3
        assert collector.get_open_partitions() == ["dex_quote:kyberswap:eip155:1"]
        assert "li.quest" in calls
        assert all(t.gas_cost_usd == pytest.approx(0.35) for t in ladder2.tiers)
    finally:
        await collector.close()


@pytest.mark.asyncio
async def test_zerox_key_with_rejected_taker_falls_through_to_kyberswap() -> None:
    """0x v2 400s on a burn-address taker; that must not black out the other EVM sources."""
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    tok = "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    seen_hosts: list[str] = []
    seen_headers: dict[str, str] = {}

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_hosts.append(request.url.host)
        if request.url.host == "api.0x.org":
            return httpx.Response(
                400,
                json={
                    "name": "INPUT_INVALID",
                    "details": [{"field": "taker", "reason": "Invalid ethereum user address."}],
                },
            )
        if request.url.host == "aggregator-api.kyberswap.com":
            seen_headers.update(request.headers)
            amt_in = int(request.url.params["amountIn"])
            return httpx.Response(
                200,
                json={"code": 0, "data": {"routeSummary": {"amountOut": str(amt_in * 2), "gasUsd": "0.18"}}},
            )
        return httpx.Response(404)

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
        zerox_api_key="zx-key",
        enable_zerox=True,
    )
    try:
        ladder = await collector.fetch_buy_ladder(eth_chain, tok, 6, anchor_sizes_usd=[100.0])
    finally:
        await collector.close()

    assert ladder is not None
    assert ladder.tiers[0].amount_out > 0
    assert seen_hosts == ["api.0x.org", "aggregator-api.kyberswap.com"]
    assert seen_headers.get("x-client-id") == "arb-monitor"


@pytest.mark.asyncio
async def test_zerox_valid_taker_short_circuits_before_kyberswap() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    tok = "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    seen_hosts: list[str] = []
    seen_taker: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_hosts.append(request.url.host)
        seen_taker.append(request.url.params.get("taker", ""))
        amt_in = int(request.url.params["sellAmount"])
        return httpx.Response(200, json={"buyAmount": str(amt_in * 2), "gasCostUsd": "0.12"})

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
        zerox_api_key="zx-key",
        zerox_taker_address="0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045",
        enable_zerox=True,
    )
    try:
        ladder = await collector.fetch_buy_ladder(eth_chain, tok, 6, anchor_sizes_usd=[100.0])
    finally:
        await collector.close()

    assert ladder is not None
    assert seen_hosts == ["api.0x.org"]
    assert seen_taker == ["0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045"]
    assert ladder.tiers[0].gas_cost_usd == pytest.approx(0.12)


@pytest.mark.asyncio
async def test_zerox_disabled_never_calls_provider_even_with_a_key() -> None:
    """0x meters quote-only traffic; the kill switch must stop all 0x requests."""
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    tok = "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    seen_hosts: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_hosts.append(request.url.host)
        if request.url.host == "aggregator-api.kyberswap.com":
            amt_in = int(request.url.params["amountIn"])
            return httpx.Response(
                200, json={"code": 0, "data": {"routeSummary": {"amountOut": str(amt_in * 2)}}}
            )
        return httpx.Response(404)

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
        zerox_api_key="zx-key",
        zerox_taker_address="0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045",
    )
    try:
        assert collector.enable_zerox is False
        assert AggregatorsConfig().enable_zerox is False
        example_cfg = AppSettings.from_yaml(REPO_ROOT / "config" / "settings.example.yaml")
        assert example_cfg.aggregators.enable_zerox is False
        ladder = await collector.fetch_buy_ladder(eth_chain, tok, 6, anchor_sizes_usd=[100.0])
    finally:
        await collector.close()

    assert ladder is not None
    assert "api.0x.org" not in seen_hosts
    assert seen_hosts == ["aggregator-api.kyberswap.com"]


@pytest.mark.asyncio
async def test_trongrid_sunswap_v2_direct_and_wtrx_two_hop_quote() -> None:
    tron_chain = CHAIN_REGISTRY.get_chain("tron:mainnet")
    assert tron_chain is not None
    tok = "TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7"

    seen_payloads: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.trongrid.io"
        assert request.url.path == "/wallet/triggerconstantcontract"
        import json

        body = json.loads(request.content.decode("utf-8"))
        seen_payloads.append(body)
        param = body["parameter"]
        arr_len = int(param[128:192], 16)
        from_amt = int(param[0:64], 16)
        if arr_len == 2:
            # Direct [USDT, TOK] has no pool
            return httpx.Response(200, json={"result": {"result": False}})
        # 2-hop [USDT, WTRX, TOK] succeeds
        return httpx.Response(
            200,
            json={
                "result": {"result": True},
                "constant_result": [
                    _encode_uint256_array([from_amt, from_amt * 3, 250_000_000])
                ],
            },
        )

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
    )
    try:
        ladder = await collector.fetch_buy_ladder(
            tron_chain, tok, 6, anchor_sizes_usd=[100.0]
        )
    finally:
        await collector.close()

    assert ladder is not None
    assert len(ladder.tiers) == 1
    assert ladder.tiers[0].amount_out == pytest.approx(250.0)
    assert ladder.tiers[0].gas_cost_usd == pytest.approx(0.50)
    assert len(seen_payloads) == 2
    assert seen_payloads[0]["contract_address"] == "TKzxdSv2FZKQrEqkKVgp5DcwEXBEKMg2Ax"


def test_amm_reserve_fallback_drains_guard_and_blocks_tier_a_promotion() -> None:
    tok = "TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7"
    ladder = build_amm_reserve_fallback_ladder(
        chain_id="tron:mainnet",
        token_address=tok,
        side="BUY",
        anchor_inputs=[100.0, 500.0, 5000.0],
        spot_rate_out_per_in=2.0,
        in_token_usd=1.0,
        pool_liquidity_usd=20_000.0,  # $10,000 one-sided reserve
        estimated_gas_usd=0.50,
        haircut_bps=50,
    )
    assert ladder is not None
    assert ladder.is_amm_fallback is True
    assert ladder.quote_includes_dex_fee is False
    # $5,000 tier is 50% of $10k reserve -> excluded by >= 50% drain guard
    assert [t.amount_in for t in ladder.tiers] == [100.0, 500.0]
    # Check 100 USD tier: 100 * 2 * (10000 / 10100) * 0.995
    expected_100 = 100.0 * 2.0 * (10_000.0 / 10_100.0) * 0.995
    assert ladder.tiers[0].amount_out == pytest.approx(expected_100)

    # Simulate path using this AMM fallback ladder
    now = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
    path = CandidatePath(
        ts=now,
        target_canonical_id="tron-tok",
        target_symbol="TTOK",
        route_type="DEX_CEX",
        path_signature="DEX(sunswap)->CEX(binance)",
        path_summary="DEX(sunswap)->CEX(binance)",
        legs=[
            PathLegSpec(
                step=0,
                kind="DEX_SWAP",
                venue="sunswap",
                chain_id="tron:mainnet",
                pair_or_route="TTOK/USDT",
                in_asset_id="usdt",
                out_asset_id="tron-tok",
                in_symbol="USDT",
                out_symbol="TTOK",
                in_contract="TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
                out_contract=tok,
                in_decimals=6,
                out_decimals=6,
                coarse_rate=2.0,
                fee_rate=0.003,
                estimated_gas_usd=0.50,
                pool_liquidity_usd=20_000.0,
            ),
        ],
        hop_count=1,
        leg_count=1,
        estimated_total_duration_s=60,
        coarse_net_spread_pct=0.35,
        raw_spread_pct=0.36,
        entry_venue="sunswap:tron:mainnet",
        exit_venue="binance",
    )
    sim = simulate_multihop_path(
        100.0,
        path,
        ResolvedEdgeData(dex_ladders={("tron:mainnet", "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t", tok): ladder}),
    )
    assert sim.leg_results[0].guard_note == "amm_reserve_estimate"

    capacity = CapacityProfile(
        optimal_size_usd=500.0,
        max_viable_size_usd=500.0,
        max_single_profit_usd=150.0,
        simulations=[
            SpreadSimulation(
                capital_usd=500.0,
                feasible=True,
                net_profit_usd=150.0,
                net_spread_pct=0.30,
            )
        ],
    )
    stability = StabilityMetrics(
        observed_minutes_60m=10,
        consecutive_duration_min=5,
        decay_slope_10m=0.0,
        bilateral_turnover_15m_usd=(10_000.0, 10_000.0),
        low_sell_turnover_warning=False,
    )
    score, _breakdown, tier, risk_profile, _proj = score_and_classify_candidate(
        path=path,
        capacity=capacity,
        stability=stability,
        security=None,
        trigger_net_spread_pct=0.30,
        wallet_status_verified=True,
        estimated_total_duration_s=60,
        max_leg_price_impact_pct=0.01,
        dex_pool_liquidity_usd=20_000.0,
        chain_public_mempool=False,
        dislocation_flags=[],
        thresholds=ThresholdsConfig(),
        used_amm_fallback=True,
    )
    assert score > 85.0
    assert "AMM_RESERVE_ESTIMATE" in risk_profile.execution_risk_flags
    assert "verify_live_dex_quote_before_execution" in risk_profile.downstream_checks
    assert tier == "TIER_B_AI_AUDIT_FIRST"


@pytest.mark.asyncio
async def test_cex_orderbook_and_vol15m_run_concurrently() -> None:
    class _SlowExchange:
        async def fetch_order_book(self, symbol: str, limit: int = 50) -> dict[str, Any]:
            await asyncio.sleep(0.15)
            return {"bids": [[10.0, 100.0]], "asks": [[10.1, 100.0]]}

        async def fetch_trades(self, symbol: str, since: int | None = None, limit: int = 200) -> list[dict[str, Any]]:
            await asyncio.sleep(0.15)
            return [
                {
                    "timestamp": int(time.time() * 1000),
                    "price": 10.0,
                    "amount": 50.0,
                }
            ]

    cfg = CEXVenueConfig(id="binance", ccxt_id="binance", rate_limit_rps=100.0)
    collector = CEXCollector(cfg, exchange_client=_SlowExchange(), max_retries=0)
    try:
        t0 = time.perf_counter()
        usd_book, raw_book, vol15m = await collector.fetch_raw_orderbook_and_vol15m(
            "TOK/USDT",
            quote_usd_rate=1.0,
            now_ts=datetime.now(timezone.utc),
        )
        elapsed = time.perf_counter() - t0
    finally:
        await collector.close()

    assert usd_book is not None and raw_book is not None
    assert vol15m == pytest.approx(500.0)
    assert elapsed < 0.25


@pytest.mark.asyncio
async def test_trongrid_sunswap_sends_api_key_header_when_configured_and_omits_when_none() -> None:
    tron_chain = CHAIN_REGISTRY.get_chain("tron:mainnet")
    assert tron_chain is not None
    tok = "TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7"
    seen_headers: list[dict[str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append({k.lower(): v for k, v in request.headers.items()})
        return httpx.Response(
            200,
            json={
                "result": {"result": True},
                "constant_result": [_encode_uint256_array([100_000_000, 200_000_000])],
            },
        )

    col_keyed = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        trongrid_api_key="test-trongrid-secret-key",
    )
    col_keyless = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        trongrid_api_key=None,
    )
    try:
        await col_keyed.fetch_buy_ladder(tron_chain, tok, 6, anchor_sizes_usd=[100.0])
        assert len(seen_headers) >= 1
        assert all(h.get("tron-pro-api-key") == "test-trongrid-secret-key" for h in seen_headers)

        seen_headers.clear()
        await col_keyless.fetch_buy_ladder(tron_chain, tok, 6, anchor_sizes_usd=[100.0])
        assert len(seen_headers) >= 1
        assert all("tron-pro-api-key" not in h for h in seen_headers)
    finally:
        await col_keyed.close()
        await col_keyless.close()


def test_multihop_sim_treats_usdd_as_usd_stable_for_cex_book_and_tax_exemption() -> None:
    now = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
    usdd_contract = "TPYmHEhy5n8TCEfYGqW2rPxsghSfzghPDn"
    tok_contract = "TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7"
    path = CandidatePath(
        ts=now,
        target_canonical_id="tron-tok",
        target_symbol="TOK",
        route_type="CEX_DEX",
        path_signature="CEX(binance:TOK/USDD)->DEX(sunswap:TOK->USDD)",
        path_summary="CEX(binance:TOK/USDD)->DEX(sunswap:TOK->USDD)",
        legs=[
            PathLegSpec(
                step=1,
                kind="CEX_SPOT_BUY",
                venue="binance",
                pair_or_route="TOK/USDD",
                in_asset_id="usdd",
                out_asset_id="tron-tok",
                in_symbol="USDD",
                out_symbol="TOK",
                fee_rate=0.001,
                estimated_seconds=2,
            ),
            PathLegSpec(
                step=2,
                kind="DEX_SWAP",
                venue="sunswap",
                chain_id="tron:mainnet",
                pair_or_route="TOK->USDD",
                in_asset_id="tron-tok",
                out_asset_id="usdd",
                in_symbol="TOK",
                out_symbol="USDD",
                in_contract=tok_contract,
                out_contract=usdd_contract,
                in_decimals=6,
                out_decimals=18,
                fee_rate=0.003,
                estimated_gas_usd=0.50,
                estimated_seconds=6,
            ),
        ],
        hop_count=2,
        leg_count=2,
        estimated_total_duration_s=8,
        coarse_net_spread_pct=0.20,
        raw_spread_pct=0.21,
        entry_venue="binance",
        exit_venue="sunswap:tron:mainnet",
    )
    edge_data = ResolvedEdgeData(
        cex_books_usd={
            ("binance", "TOK/USDD"): OrderBookSnapshot(
                ts=now,
                venue_name="binance",
                symbol="TOK/USDD",
                bids=[OrderBookLevel(price_usd=0.99, qty=1000.0)],
                asks=[OrderBookLevel(price_usd=1.0, qty=1000.0)],
            )
        },
        dex_ladders={
            ("tron:mainnet", tok_contract, usdd_contract): DexQuoteLadder(
                chain_id="tron:mainnet",
                token_address=tok_contract,
                side="SELL",
                tiers=[DexQuoteTier(amount_in=99.9, amount_out=125.0, gas_cost_usd=0.50)],
                quote_includes_dex_fee=True,
            )
        },
        security_by_contract={
            ("tron:mainnet", usdd_contract): SecurityReport(
                chain_id="tron:mainnet",
                contract_address=usdd_contract,
                buy_tax=0.10,
                sell_tax=0.10,
            )
        },
    )
    sim = simulate_multihop_path(100.0, path, edge_data)
    assert sim.simulation.feasible is True
    assert sim.leg_results[0].fee_usd == pytest.approx(0.10)
    # USDD output must NOT be taxed by buy_tax=0.10 when treated as USD stablecoin
    assert sim.leg_results[1].out_amount == pytest.approx(125.0)


def test_dex_quote_collector_defaults_to_jupiter_swap_v1_and_high_pool_limits() -> None:
    collector = DexQuoteCollector()
    assert collector.jupiter_base_url == "https://lite-api.jup.ag/swap/v1"
    assert collector.max_connections == 200
    assert collector.max_keepalive_connections == 40
    client = collector.create_httpx_client()
    try:
        pool = client._transport._pool
        assert pool._max_connections == 200
        assert pool._max_keepalive_connections == 40
        assert client.timeout.pool is not None
        assert client.timeout.pool >= 30.0
    finally:
        asyncio.run(client.aclose())


@pytest.mark.asyncio
async def test_cex_wallet_refresh_failure_backs_off_instead_of_retrying_every_cycle() -> None:
    class _SlowCurrenciesExchange:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_currencies(self) -> dict[str, Any]:
            self.calls += 1
            raise asyncio.TimeoutError("slow currencies endpoint")

    exchange = _SlowCurrenciesExchange()
    cfg = CEXVenueConfig(id="hyperliquid", ccxt_id="hyperliquid", rate_limit_rps=100.0)
    collector = CEXCollector(
        cfg,
        exchange_client=exchange,
        max_retries=0,
        wallet_refresh_s=300.0,
    )
    try:
        await collector._maybe_refresh_wallet_status()
        await collector._maybe_refresh_wallet_status()
    finally:
        await collector.close()

    assert exchange.calls == 1


@pytest.mark.asyncio
async def test_zerox_uses_readonly_price_endpoint_optional_taker_and_liquidity_available_fallthrough() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    tok = "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    seen_requests: list[tuple[str, str, dict[str, str]]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append((request.url.host, request.url.path, dict(request.url.params)))
        if request.url.host == "api.0x.org":
            return httpx.Response(200, json={"liquidityAvailable": False, "buyAmount": "0"})
        if request.url.host == "aggregator-api.kyberswap.com":
            amt_in = int(request.url.params["amountIn"])
            return httpx.Response(
                200,
                json={"code": 0, "data": {"routeSummary": {"amountOut": str(amt_in * 3), "gasUsd": "0.15"}}},
            )
        return httpx.Response(404)

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
        zerox_api_key="zx-key",
        enable_zerox=True,
    )
    try:
        ladder = await collector.fetch_buy_ladder(eth_chain, tok, 6, anchor_sizes_usd=[100.0])
    finally:
        await collector.close()

    assert ladder is not None
    assert ladder.tiers[0].amount_out == pytest.approx(300.0)
    assert len(seen_requests) == 2
    zx_host, zx_path, zx_params = seen_requests[0]
    assert zx_host == "api.0x.org"
    assert zx_path == "/swap/allowance-holder/price"
    assert "taker" not in zx_params
    assert seen_requests[1][0] == "aggregator-api.kyberswap.com"


def test_ccxt_gateio_alias_falls_back_to_gate_when_missing(monkeypatch) -> None:
    import arb_monitor.collectors.cex_ccxt as cex_mod

    class _FakeGate:
        def __init__(self, options: dict[str, Any]) -> None:
            self.options = options

    class _FakeCcxtAsync:
        gate = _FakeGate

    monkeypatch.setattr(cex_mod, "ccxt_async", _FakeCcxtAsync)
    client = CEXCollector._build_ccxt_client(CEXVenueConfig(id="gate", ccxt_id="gateio"))
    assert isinstance(client, _FakeGate)


@pytest.mark.asyncio
async def test_lifi_quote_detects_from_decimals_mismatch_caches_and_requotes_once() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    gram_addr = "0x1111111111111111111111111111111111111111"
    usdc_addr = eth_chain.quote_token.address
    seen_from_amounts: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_from_amounts.append(request.url.params["fromAmount"])
        amt_raw = int(request.url.params["fromAmount"])
        # Real GRAM has 9 decimals, USDC has 6 decimals; price = 100 USDC/GRAM.
        out_raw = int((amt_raw / (10**9)) * 100.0 * (10**6))
        return httpx.Response(
            200,
            json={
                "action": {
                    "fromToken": {"address": gram_addr, "decimals": 9},
                    "toToken": {"address": usdc_addr, "decimals": 6},
                },
                "estimate": {
                    "toAmount": str(out_raw),
                    "gasCosts": [{"amountUSD": "0.5"}],
                },
            },
        )

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=False,
    )
    try:
        # Caller wrongly passes from_decimals=18 (stale mapping); collector must detect 9 and requote once.
        ladder = await collector.fetch_pair_ladder(
            eth_chain,
            from_token=gram_addr,
            from_decimals=18,
            to_token=usdc_addr,
            to_decimals=6,
            anchor_inputs=[2.0],
            side="SELL",
        )
        assert collector.get_verified_decimals("eip155:1", gram_addr) == 9
    finally:
        await collector.close()

    assert ladder is not None
    assert len(seen_from_amounts) == 2
    assert seen_from_amounts[0] == str(int(round(2.0 * (10**18))))
    assert seen_from_amounts[1] == str(int(round(2.0 * (10**9))))
    assert ladder.tiers[0].amount_out == pytest.approx(200.0)
    assert ladder.resolved_from_decimals == 9
    assert ladder.resolved_to_decimals == 6


@pytest.mark.asyncio
async def test_lifi_quote_uses_action_to_token_decimals_for_output_scaling() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    assert eth_chain is not None
    usdc_addr = eth_chain.quote_token.address
    gram_addr = "0x2222222222222222222222222222222222222222"

    def _handler(_request: httpx.Request) -> httpx.Response:
        # 500 USDC buys 5 GRAM (9 decimals => 5_000_000_000 raw).
        return httpx.Response(
            200,
            json={
                "action": {
                    "fromToken": {"address": usdc_addr, "decimals": 6},
                    "toToken": {"address": gram_addr, "decimals": 9},
                },
                "estimate": {
                    "toAmount": "5000000000",
                    "gasCosts": [{"amountUSD": "0.4"}],
                },
            },
        )

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=False,
    )
    try:
        # Caller wrongly passes to_decimals=18; collector must scale by LI.FI action.toToken.decimals=9.
        ladder = await collector.fetch_pair_ladder(
            eth_chain,
            from_token=usdc_addr,
            from_decimals=6,
            to_token=gram_addr,
            to_decimals=18,
            anchor_inputs=[500.0],
            side="BUY",
        )
        assert collector.get_verified_decimals("eip155:1", gram_addr) == 9
    finally:
        await collector.close()

    assert ladder is not None
    assert ladder.tiers[0].amount_out == pytest.approx(5.0)
    assert ladder.resolved_to_decimals == 9


@pytest.mark.asyncio
async def test_kyberswap_disabled_chains_skips_banned_chain_and_falls_back_to_lifi() -> None:
    eth_chain = CHAIN_REGISTRY.get_chain("eip155:1")
    bsc_chain = CHAIN_REGISTRY.get_chain("eip155:56")
    assert eth_chain is not None and bsc_chain is not None
    tok = "0x3333333333333333333333333333333333333333"
    seen_hosts: list[tuple[str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_hosts.append((request.url.host, request.url.path))
        if "kyberswap" in request.url.host:
            return httpx.Response(
                200,
                json={"code": 0, "data": {"routeSummary": {"amountOut": "200000000", "gasUsd": "0.1"}}},
            )
        return httpx.Response(
            200,
            json={"estimate": {"toAmount": "200000000", "gasCosts": [{"amountUSD": "0.5"}]}},
        )

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
        enable_kyberswap=True,
        kyberswap_disabled_chains=["eip155:1"],
    )
    try:
        eth_ladder = await collector.fetch_buy_ladder(eth_chain, tok, 6, anchor_sizes_usd=[100.0])
        bsc_ladder = await collector.fetch_buy_ladder(bsc_chain, tok, 6, anchor_sizes_usd=[100.0])
    finally:
        await collector.close()

    assert eth_ladder is not None and bsc_ladder is not None
    assert seen_hosts[0][0] == "li.quest"
    assert all("kyberswap" not in h for h, _ in seen_hosts[:1])
    assert seen_hosts[1][0] == "aggregator-api.kyberswap.com"


@pytest.mark.asyncio
async def test_solana_ladder_prefetches_authoritative_mint_decimals() -> None:
    """Jupiter /quote carries no decimals, so the collector must fetch them from token metadata.

    Without the prefetch the ladder divided outAmount by the mapping decimals (here 9) instead of
    the real SPL mint decimals (8), which is exactly the 10x phantom PnL seen on STRCX paper fills.
    """
    sol_chain = CHAIN_REGISTRY.get_chain("solana:mainnet")
    assert sol_chain is not None
    mint = "Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH"
    quote_mint = sol_chain.quote_token.address
    out_raw = 123_456_789  # 1.23456789 tokens at 8 decimals

    metadata_calls: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/quote"):
            return httpx.Response(
                200, json={"outAmount": str(out_raw), "prioritizationFeeUsd": 0.02}
            )
        if path.endswith("/tokens/v2/search"):
            target = request.url.params["query"]
            metadata_calls.append(target)
            decimals = 8 if target == mint else 6
            # Decoy entry first: the collector must match on id, not take payload[0].
            return httpx.Response(
                200,
                json=[
                    {"id": "SomeOtherMint111111111111111111111111111111", "decimals": 2},
                    {"id": target, "decimals": decimals, "symbol": "STRCx"},
                ],
            )
        return httpx.Response(404)

    collector = DexQuoteCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_handler)),
        owns_client=True,
        rate_limit_rps=100.0,
        max_retries=0,
    )
    try:
        ladder = await collector.fetch_buy_ladder(sol_chain, mint, 9, anchor_sizes_usd=[100.0])
        cached = collector.get_verified_decimals("solana:mainnet", mint)
        # A second ladder must reuse the cache instead of re-probing metadata.
        ladder_again = await collector.fetch_buy_ladder(
            sol_chain, mint, 9, anchor_sizes_usd=[100.0]
        )
    finally:
        await collector.close()

    assert cached == 8
    assert metadata_calls.count(mint) == 1
    assert quote_mint  # sanity: registry exposes a quote token
    assert ladder is not None and ladder_again is not None
    assert ladder.tiers[0].amount_out == pytest.approx(out_raw / 10**8)
    assert ladder_again.tiers[0].amount_out == pytest.approx(out_raw / 10**8)
