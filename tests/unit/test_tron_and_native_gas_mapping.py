from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from arb_monitor.collectors.bridge_lifi import LifiBridgeCollector
from arb_monitor.collectors.security_goplus import GoPlusSecurityCollector
from arb_monitor.mapping.builder import AssetMappingBuilder
from arb_monitor.mapping.chain_normalizer import (
    ChainRegistry,
    normalize_contract_address,
    tron_base58_to_evm_hex,
    tron_hex41_to_base58,
)
from arb_monitor.mapping.sources import RawCEXCurrencyNetwork


def test_tron_registry_base58_hex41_roundtrip_and_invalid_checksum() -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    assert reg.normalize_chain("TRC20") == "tron:mainnet"
    assert reg.normalize_chain("TRX") == "tron:mainnet"
    tron = reg.get_chain("tron:mainnet")
    assert tron is not None
    assert tron.lifi_chain_id == 728126428
    assert tron.native_gas_symbol == "TRX"

    usdt_b58 = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
    usdt_hex20 = "a614f803b6fd780986a42c78ec9c7f77e6ded13c"
    assert tron_base58_to_evm_hex(usdt_b58) == usdt_hex20
    assert tron_base58_to_evm_hex("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6X") is None
    assert tron_hex41_to_base58(f"41{usdt_hex20}") == usdt_b58
    assert normalize_contract_address("tron:mainnet", f"0x41{usdt_hex20.upper()}") == usdt_b58
    assert normalize_contract_address("tron:mainnet", f" {usdt_b58} ") == usdt_b58


def test_native_gas_symbol_resolves_to_wrapped_hub_while_contractless_erc20_rejects() -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    builder = AssetMappingBuilder(
        reg,
        enabled_chains=["tron:mainnet", "eip155:1", "solana:mainnet"],
    )
    mappings = builder.build_mappings(
        cex_networks=[
            RawCEXCurrencyNetwork(
                venue_name="binance",
                currency_code="TRX",
                raw_network="TRC20",
                chain_id="tron:mainnet",
                contract_address=None,
                withdraw_fee=1.0,
                min_withdraw=15.0,
            ),
            RawCEXCurrencyNetwork(
                venue_name="binance",
                currency_code="ETH",
                raw_network="ERC20",
                chain_id="eip155:1",
                contract_address="0x0000000000000000000000000000000000000000",
                withdraw_fee=0.001,
                min_withdraw=0.01,
            ),
            RawCEXCurrencyNetwork(
                venue_name="backpack",
                currency_code="SOL",
                raw_network="SOL",
                chain_id="solana:mainnet",
                contract_address="So1",
                withdraw_fee=0.005,
                min_withdraw=0.05,
            ),
            RawCEXCurrencyNetwork(
                venue_name="binance",
                currency_code="PEPE",
                raw_network="TRC20",
                chain_id="tron:mainnet",
                contract_address=None,
            ),
        ],
        cg_coins=[],
        lifi_tokens=[],
    )
    cex_rows = {
        (m.venue_name, m.venue_symbol, m.chain_id): m
        for m in mappings
        if m.venue_type == "CEX"
    }
    assert cex_rows[("binance", "TRX", "tron:mainnet")].contract_address == "TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR"
    assert cex_rows[("binance", "TRX", "tron:mainnet")].decimals == 6
    assert cex_rows[("binance", "ETH", "eip155:1")].contract_address == "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
    assert cex_rows[("backpack", "SOL", "solana:mainnet")].contract_address == "So11111111111111111111111111111111111111112"
    assert ("binance", "PEPE", "tron:mainnet") not in cex_rows


@pytest.mark.asyncio
async def test_goplus_and_lifi_bridge_preserve_tron_base58_addresses() -> None:
    usdt_b58 = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
    goplus_requests: list[tuple[str, str]] = []

    def _goplus_handler(request: httpx.Request) -> httpx.Response:
        addr = request.url.params.get("contract_addresses", "")
        goplus_requests.append((request.url.path, addr))
        return httpx.Response(
            200,
            json={
                "result": {
                    addr: {
                        "buy_tax": "0",
                        "sell_tax": "0",
                        "is_honeypot": "0",
                    }
                }
            },
        )

    goplus = GoPlusSecurityCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_goplus_handler)),
        owns_client=True,
        max_retries=0,
    )
    try:
        report = await goplus.fetch_security_report("tron:mainnet", "tron", usdt_b58)
    finally:
        await goplus.close()

    assert report is not None
    assert goplus_requests == [("/api/v1/token_security/tron", usdt_b58)]

    lifi_requests: list[dict[str, str]] = []

    def _lifi_handler(request: httpx.Request) -> httpx.Response:
        params = dict(request.url.params)
        lifi_requests.append(params)
        return httpx.Response(
            200,
            json={
                "estimate": {
                    "toAmount": "99900000",
                    "executionDuration": 60,
                    "feeCosts": [{"amountUSD": "0.1"}],
                    "gasCosts": [{"amountUSD": "0.2"}],
                }
            },
        )

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    tron_info = reg.get_chain("tron:mainnet")
    arb_info = reg.get_chain("eip155:42161")
    assert tron_info is not None and arb_info is not None

    bridge = LifiBridgeCollector(
        client=httpx.AsyncClient(transport=httpx.MockTransport(_lifi_handler)),
        owns_client=True,
        max_retries=0,
    )
    try:
        ladder = await bridge.fetch_bridge_ladder(
            tron_info,
            arb_info,
            usdt_b58,
            arb_info.quote_token.address,
            6,
            6,
            [100.0],
        )
    finally:
        await bridge.close()

    assert ladder is not None
    assert len(lifi_requests) == 1
    assert lifi_requests[0]["fromChain"] == "728126428"
    assert lifi_requests[0]["fromAddress"] == "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
    assert lifi_requests[0]["toAddress"] == "0x1111111111111111111111111111111111111111"
