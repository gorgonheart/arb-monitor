from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from arb_monitor.collectors.gas_oracle import GasOracle, extract_native_prices_from_quotes
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.market import CoarseQuote
from datetime import datetime, timezone

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")


@pytest.mark.asyncio
async def test_gas_oracle_computes_evm_swap_and_transfer_usd_from_gwei_and_native_price() -> None:
    # 20 gwei = 20_000_000_000 wei = 0x4a817c800
    # ETH = $3,000 => 180_000 gas = 0.0036 ETH = $10.80; 65_000 gas = 0.0013 ETH = $3.90
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": "0x4a817c800"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    oracle = GasOracle(
        CHAIN_REGISTRY,
        ttl_s=60.0,
        client=client,
        owns_client=True,
        enable_live_rpc=True,
    )
    try:
        estimates = await oracle.refresh(["eip155:1"], {"ETH": 3000.0})
        assert "eip155:1" in estimates
        assert estimates["eip155:1"].is_fallback is False
        assert oracle.get_swap_gas_usd("eip155:1") == pytest.approx(10.80, rel=1e-4)
        assert oracle.get_transfer_gas_usd("eip155:1") == pytest.approx(3.90, rel=1e-4)
        assert oracle.get_withdraw_fallback_usd("eip155:1") == pytest.approx(5.00)
    finally:
        await oracle.close()


@pytest.mark.asyncio
async def test_gas_oracle_falls_back_to_chain_registry_on_rpc_timeout() -> None:
    def failing_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("rpc timeout", request=request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(failing_handler))
    oracle = GasOracle(
        CHAIN_REGISTRY,
        ttl_s=60.0,
        client=client,
        owns_client=True,
        enable_live_rpc=True,
    )
    try:
        estimates = await oracle.refresh(["eip155:1", "solana:mainnet", "tron:mainnet"], {"ETH": 3000.0, "SOL": 150.0})
        assert estimates["eip155:1"].is_fallback is True
        assert oracle.get_swap_gas_usd("eip155:1") == pytest.approx(4.50)
        assert oracle.get_transfer_gas_usd("eip155:1") == pytest.approx(1.80)
        assert oracle.get_withdraw_fallback_usd("eip155:1") == pytest.approx(5.00)
        assert oracle.get_swap_gas_usd("solana:mainnet") == pytest.approx(0.02)
        assert oracle.get_transfer_gas_usd("solana:mainnet") == pytest.approx(0.005)
        assert oracle.get_swap_gas_usd("tron:mainnet") == pytest.approx(1.80)
        assert oracle.get_transfer_gas_usd("tron:mainnet") == pytest.approx(1.20)
    finally:
        await oracle.close()


@pytest.mark.asyncio
async def test_gas_oracle_respects_ttl_cache() -> None:
    call_count = 0
    now_holder = [1000.0]

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        # First call: 10 gwei (0x2540be400); second call after TTL: 30 gwei (0x6fc23ac00)
        hex_wei = "0x2540be400" if call_count == 1 else "0x6fc23ac00"
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex_wei})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    oracle = GasOracle(
        CHAIN_REGISTRY,
        ttl_s=60.0,
        client=client,
        owns_client=True,
        enable_live_rpc=True,
        clock=lambda: now_holder[0],
    )
    try:
        await oracle.refresh(["eip155:1"], {"ETH": 2000.0})
        assert call_count == 1
        assert oracle.get_swap_gas_usd("eip155:1") == pytest.approx(3.60, rel=1e-4)

        # Within TTL (30s later) -> no RPC call
        now_holder[0] = 1030.0
        await oracle.refresh(["eip155:1"], {"ETH": 2000.0})
        assert call_count == 1
        assert oracle.get_swap_gas_usd("eip155:1") == pytest.approx(3.60, rel=1e-4)

        # Past TTL (61s after initial) -> refreshes RPC
        now_holder[0] = 1061.0
        await oracle.refresh(["eip155:1"], {"ETH": 2000.0})
        assert call_count == 2
        assert oracle.get_swap_gas_usd("eip155:1") == pytest.approx(10.80, rel=1e-4)
    finally:
        await oracle.close()


def test_extract_native_prices_from_quotes_prefers_cex_and_normalizes_wrapped_symbols() -> None:
    ts = datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc)
    quotes = [
        CoarseQuote(
            ts=ts,
            canonical_id="ethereum",
            symbol="ETH",
            venue_type="CEX",
            venue_name="binance",
            venue_key="binance",
            pool_or_pair="ETH/USDT",
            price_usd=3200.0,
            volume_24h_usd=500_000_000.0,
        ),
        CoarseQuote(
            ts=ts,
            canonical_id="wrapped-solana",
            symbol="WSOL",
            venue_type="DEX",
            venue_name="raydium",
            venue_key="raydium:solana:mainnet",
            chain_id="solana:mainnet",
            pool_or_pair="WSOL/USDC",
            price_usd=185.0,
            volume_24h_usd=10_000_000.0,
        ),
    ]
    prices = extract_native_prices_from_quotes(quotes, CHAIN_REGISTRY)
    assert prices["ETH"] == pytest.approx(3200.0)
    assert prices["SOL"] == pytest.approx(185.0)


@pytest.mark.asyncio
async def test_gas_oracle_computes_solana_priority_fee_and_respects_disabled_live_rpc() -> None:
    def sol_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "result": [
                    {"slot": 1, "prioritizationFee": 50_000},
                    {"slot": 2, "prioritizationFee": 100_000},
                    {"slot": 3, "prioritizationFee": 150_000},
                ],
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(sol_handler))
    oracle = GasOracle(
        CHAIN_REGISTRY,
        ttl_s=60.0,
        client=client,
        owns_client=True,
        enable_live_rpc=True,
    )
    try:
        # median = 100_000 micro-lamports/CU; swap = 5000 + 200_000*100_000/1e6 = 25_000 lamports
        # At SOL=$200 => 25_000/1e9 * 200 = $0.005
        est = await oracle.refresh(["solana:mainnet"], {"SOL": 200.0})
        assert est["solana:mainnet"].is_fallback is False
        assert oracle.get_swap_gas_usd("solana:mainnet") == pytest.approx(0.005, rel=1e-4)
        # transfer = 5000 + 50_000*100_000/1e6 = 10_000 lamports => $0.002
        assert oracle.get_transfer_gas_usd("solana:mainnet") == pytest.approx(0.002, rel=1e-4)
    finally:
        await oracle.close()

    offline_oracle = GasOracle(CHAIN_REGISTRY, enable_live_rpc=False)
    est_off = await offline_oracle.refresh(["eip155:1"], {"ETH": 3000.0})
    assert est_off["eip155:1"].is_fallback is True
    assert offline_oracle.get_swap_gas_usd("eip155:1") == pytest.approx(4.50)
