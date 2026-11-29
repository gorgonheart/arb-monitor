from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from arb_monitor.config import AppSettings
from arb_monitor.mapping.builder import AssetMappingBuilder
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.sources import (
    RawCEXCurrencyNetwork,
    RawCoinGeckoCoin,
    RawLifiToken,
    parse_ccxt_currencies,
)


def test_settings_example_loads_cex_and_hybrid_dex_venues() -> None:
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    traditional_cex = [c for c in settings.cexs if c.enabled and c.venue_class == "CEX"]
    hybrid_dex = [c for c in settings.cexs if c.enabled and c.venue_class == "HYBRID_DEX"]

    assert [c.id for c in traditional_cex] == ["binance"]
    disabled_cex = [c.id for c in settings.cexs if not c.enabled and c.venue_class == "CEX"]
    assert disabled_cex == ["okx", "gate", "mexc"]
    assert settings.enabled_chains == [
        "eip155:1",
        "solana:mainnet",
        "eip155:56",
        "tron:mainnet",
        "eip155:42161",
        "eip155:8453",
        "eip155:999",
    ]
    assert [c.id for c in hybrid_dex] == ["hyperliquid", "aster", "backpack"]

    for venue in hybrid_dex:
        assert venue.enabled is True
        assert venue.requires_auth is False
        assert venue.coingecko_exchange_id is None

    by_id = {c.id: c for c in hybrid_dex}
    assert by_id["hyperliquid"].default_deposit_s == 60
    assert by_id["hyperliquid"].default_withdraw_s == 90
    assert by_id["aster"].default_deposit_s == 60
    assert by_id["aster"].default_withdraw_s == 120
    assert by_id["aster"].hourly_withdraw_cap_usd == pytest.approx(100000.0)
    assert by_id["backpack"].default_deposit_s == 45
    assert by_id["backpack"].default_withdraw_s == 60


def test_hydrate_cex_credentials_skips_keyless_hybrid_dex(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ARB_MONITOR_CEX_ASTER_API_KEY", "leaked-key")
    monkeypatch.setenv("ARB_MONITOR_CEX_ASTER_API_SECRET", "leaked-secret")
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "ro-bin-key")

    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    by_id = {c.id: c for c in settings.cexs}

    assert by_id["binance"].api_key == "ro-bin-key"
    assert by_id["aster"].api_key is None
    assert by_id["aster"].api_secret is None


def test_chain_registry_registers_hyperevm() -> None:
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))

    assert reg.normalize_chain("HyperEVM") == "eip155:999"
    assert reg.normalize_chain("HYPERLIQUID") == "eip155:999"
    assert reg.normalize_chain("HYPERLIQUID-EVM") == "eip155:999"
    assert reg.normalize_chain("eip155:999") == "eip155:999"

    hyperevm = reg.get_chain("eip155:999")
    assert hyperevm is not None
    assert hyperevm.lifi_chain_id == 999
    assert hyperevm.dexscreener_id == "hyperevm"
    assert hyperevm.geckoterminal_id == "hyperevm"
    assert hyperevm.goplus_chain_id == "999"
    assert hyperevm.estimated_withdraw_s == 5
    assert hyperevm.estimated_deposit_s == 5
    assert hyperevm.estimated_swap_s == 3
    assert hyperevm.quote_token.symbol == "USDC"
    assert "USDC" in hyperevm.hub_tokens
    assert "HYPE" in hyperevm.hub_tokens
    assert "WHYPE" in hyperevm.hub_tokens


def test_hyperliquid_spot_meta_enrichment_hyperevm_usdc_and_unit_tokens() -> None:
    from arb_monitor.mapping.hybrid_dex_networks import enrich_hybrid_dex_networks

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    currencies_payload = {
        "HYPE": {
            "id": "HYPE",
            "code": "HYPE",
            "networks": None,
            "info": {
                "name": "HYPE",
                "weiDecimals": 8,
                "evmContract": {
                    "address": "0x5555555555555555555555555555555555555555",
                    "evm_extra_wei_decimals": 10,
                },
            },
        },
        "USDC": {
            "id": "USDC",
            "code": "USDC",
            "networks": None,
            "info": {"name": "USDC", "weiDecimals": 8},
        },
        "USOL": {
            "id": "USOL",
            "code": "USOL",
            "networks": None,
            "info": {"name": "USOL", "fullName": "Unit Solana", "weiDecimals": 9},
        },
        "UUNKNOWN": {
            "id": "UUNKNOWN",
            "code": "UUNKNOWN",
            "networks": None,
            "info": {"name": "UUNKNOWN", "fullName": "Unit Unknown", "weiDecimals": 8},
        },
    }
    markets_payload = {
        "HYPE/USDC": {"symbol": "HYPE/USDC", "base": "HYPE", "quote": "USDC", "baseName": "HYPE", "spot": True},
        "SOL/USDC": {"symbol": "SOL/USDC", "base": "SOL", "quote": "USDC", "baseName": "USOL", "spot": True},
        "UUNKNOWN/USDC": {
            "symbol": "UUNKNOWN/USDC",
            "base": "UUNKNOWN",
            "quote": "USDC",
            "baseName": "UUNKNOWN",
            "spot": True,
        },
    }

    nets = enrich_hybrid_dex_networks(
        "hyperliquid",
        "hyperliquid",
        currencies_payload,
        markets_payload,
        reg,
    )

    hype_nets = [n for n in nets if n.currency_code == "HYPE" and n.chain_id == "eip155:999"]
    assert len(hype_nets) == 1
    assert hype_nets[0].decimals == 18
    assert hype_nets[0].withdraw_fee == pytest.approx(0.0)
    assert hype_nets[0].wallet_status_verified is True
    assert hype_nets[0].contract_address == "0x5555555555555555555555555555555555555555"

    usdc_arb = [n for n in nets if n.currency_code == "USDC" and n.chain_id == "eip155:42161"]
    assert len(usdc_arb) == 1
    assert usdc_arb[0].withdraw_fee == pytest.approx(1.0)
    assert usdc_arb[0].min_withdraw == pytest.approx(5.0)
    assert usdc_arb[0].wallet_status_verified is True

    sol_nets = [n for n in nets if n.currency_code == "SOL" and n.chain_id == "solana:mainnet"]
    assert len(sol_nets) == 1
    assert sol_nets[0].contract_address == "So11111111111111111111111111111111111111112"
    assert sol_nets[0].wallet_status_verified is True

    assert [n for n in nets if n.currency_code == "UUNKNOWN"] == []


def test_aster_spot_v3_enrichment_and_conservative_verification() -> None:
    from arb_monitor.mapping.hybrid_dex_networks import (
        ASTER_SUPPORTED_CHAINS,
        enrich_hybrid_dex_networks,
    )

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    cake_addr = "0x0e09fabb73bd3ade0a17ecc321fd13a19e81ce82"
    lifi_tokens = [
        RawLifiToken(
            chain_id="eip155:56",
            address=cake_addr,
            symbol="CAKE",
            decimals=18,
            name="PancakeSwap",
        )
    ]
    markets_payload = {
        "CAKE/USDT": {
            "symbol": "CAKE/USDT",
            "base": "CAKE",
            "quote": "USDT",
            "spot": True,
            "info": {"baseAssetAddress": cake_addr},
        },
        "SCAM/USDT": {
            "symbol": "SCAM/USDT",
            "base": "SCAM",
            "quote": "USDT",
            "spot": True,
            "info": {"baseAssetAddress": ""},
        },
        "SOL/USDC": {"symbol": "SOL/USDC", "base": "SOL", "quote": "USDC", "spot": True, "info": {}},
        "BNB/USDT": {"symbol": "BNB/USDT", "base": "BNB", "quote": "USDT", "spot": True, "info": {}},
        "ETH/USDT": {"symbol": "ETH/USDT", "base": "ETH", "quote": "USDT", "spot": True, "info": {}},
    }

    nets = enrich_hybrid_dex_networks(
        "aster",
        "aster",
        None,
        markets_payload,
        reg,
        lifi_tokens=lifi_tokens,
    )

    cake_nets = [n for n in nets if n.currency_code == "CAKE"]
    assert len(cake_nets) == 1
    assert cake_nets[0].venue_name == "aster"
    assert cake_nets[0].chain_id == "eip155:56"
    assert cake_nets[0].contract_address == cake_addr
    assert cake_nets[0].wallet_status_verified is False

    assert [n for n in nets if n.currency_code == "SCAM"] == []

    for hub in ("SOL", "BNB", "ETH", "USDT", "USDC"):
        hub_nets = [n for n in nets if n.currency_code == hub]
        assert len(hub_nets) >= 1
        for hn in hub_nets:
            assert hn.chain_id in ASTER_SUPPORTED_CHAINS
            assert hn.wallet_status_verified is False
            assert hn.contract_address


def test_backpack_native_ccxt_currencies_and_builder_verified_propagation() -> None:
    from arb_monitor.mapping.hybrid_dex_networks import enrich_hybrid_dex_networks

    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    backpack_payload = {
        "SOL": {
            "code": "SOL",
            "networks": {
                "Solana": {
                    "network": "Solana",
                    "deposit": True,
                    "withdraw": True,
                    "fee": 0.001,
                    "limits": {"withdraw": {"min": 0.01}},
                    "info": {
                        "contractAddress": "So11111111111111111111111111111111111111112",
                        "decimals": 9,
                    },
                },
                "Arbitrum": {
                    "network": "Arbitrum",
                    "deposit": True,
                    "withdraw": True,
                    "fee": 0.002,
                    "limits": {"withdraw": {"min": 0.01}},
                    "info": {
                        "contractAddress": "0x1111111111111111111111111111111111111111",
                        "decimals": 9,
                    },
                },
            },
        }
    }

    assert enrich_hybrid_dex_networks("backpack", "backpack", backpack_payload, {}, reg) == []

    parsed = parse_ccxt_currencies("backpack", backpack_payload, reg)
    assert len(parsed) == 2
    assert all(n.wallet_status_verified is True for n in parsed)
    assert {n.chain_id for n in parsed} == {"solana:mainnet", "eip155:42161"}

    aster_net_unverified = RawCEXCurrencyNetwork(
        venue_name="aster",
        currency_code="SOL",
        raw_network="solana:mainnet",
        chain_id="solana:mainnet",
        contract_address="So11111111111111111111111111111111111111112",
        decimals=9,
        wallet_status_verified=False,
    )
    hl_net_verified = RawCEXCurrencyNetwork(
        venue_name="hyperliquid",
        currency_code="SOL",
        raw_network="solana:mainnet",
        chain_id="solana:mainnet",
        contract_address="So11111111111111111111111111111111111111112",
        decimals=9,
        wallet_status_verified=True,
    )
    cg_coins = [
        RawCoinGeckoCoin(
            id="solana",
            symbol="sol",
            name="Solana",
            platforms={"solana": "So11111111111111111111111111111111111111112"},
        )
    ]

    builder = AssetMappingBuilder(reg, enabled_chains=["solana:mainnet", "eip155:42161", "eip155:56"])
    mappings = builder.build_mappings(
        cex_networks=[aster_net_unverified, hl_net_verified],
        cg_coins=cg_coins,
        lifi_tokens=[],
    )
    by_venue = {m.venue_name: m for m in mappings if m.venue_type == "CEX"}
    assert by_venue["aster"].wallet_status_verified is False
    assert by_venue["hyperliquid"].wallet_status_verified is True
