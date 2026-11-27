from __future__ import annotations

from pathlib import Path

import pytest

from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry


def test_settings_example_loads_cex_and_hybrid_dex_venues() -> None:
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    traditional_cex = [c for c in settings.cexs if c.enabled and c.venue_class == "CEX"]
    hybrid_dex = [c for c in settings.cexs if c.enabled and c.venue_class == "HYBRID_DEX"]

    assert [c.id for c in traditional_cex] == ["binance", "okx", "gate", "mexc"]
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
