from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from arb_monitor.collectors.cex_ccxt import CEXCollector
from arb_monitor.config import AppSettings, CEXVenueConfig
from arb_monitor.mapping.builder import AssetMappingBuilder
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.sources import (
    RawCoinGeckoCoin,
    RawCoinGeckoExchangeTicker,
    parse_ccxt_currencies,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAIN_REGISTRY = ChainRegistry.from_yaml(REPO_ROOT / "config" / "chain_registry.yaml")
APE_ETH = "0x4d224452801aced8b2f0aebe155379bb5d594381"


def test_okx_coin_prefixed_network_names_normalize_to_caip2() -> None:
    """OKX fetch_currencies emits <COIN>-<CHAIN> strings like APE-ERC20, USDT-TRC20, USDC-Solana."""
    assert CHAIN_REGISTRY.normalize_chain("APE-ERC20") == "eip155:1"
    assert CHAIN_REGISTRY.normalize_chain("USDT-TRC20") == "tron:mainnet"
    assert CHAIN_REGISTRY.normalize_chain("USDC-Solana") == "solana:mainnet"
    assert CHAIN_REGISTRY.normalize_chain("UNI-Arbitrum One") == "eip155:42161"
    assert CHAIN_REGISTRY.normalize_chain("DEGEN-Base") == "eip155:8453"
    assert CHAIN_REGISTRY.normalize_chain("CAKE-BSC") == "eip155:56"


def test_okx_truncated_ctaddr_and_minfee_merge_cleanly_onto_coingecko_contract() -> None:
    """OKX 6-char ctAddr suffix must not poison contract_address; minFee must be extracted."""
    okx_currencies = {
        "APE": {
            "code": "APE",
            "deposit": True,
            "withdraw": True,
            "networks": {
                "APE-ERC20": {
                    "id": "APE-ERC20",
                    "network": "APE-ERC20",
                    "deposit": True,
                    "withdraw": True,
                    "fee": None,
                    "limits": {"withdraw": {"min": 2.0}},
                    "info": {
                        "ctAddr": "594381",  # OKX 6-char suffix
                        "minFee": "1.5",
                        "minWd": "2",
                    },
                }
            },
        }
    }
    nets = parse_ccxt_currencies("okx", okx_currencies, CHAIN_REGISTRY)
    assert len(nets) == 1
    assert nets[0].chain_id == "eip155:1"
    assert nets[0].contract_address is None  # truncated suffix rejected
    assert nets[0].withdraw_fee == pytest.approx(1.5)
    assert nets[0].min_withdraw == pytest.approx(2.0)

    builder = AssetMappingBuilder(CHAIN_REGISTRY, enabled_chains=["eip155:1"])
    mappings = builder.build_mappings(
        nets,
        [
            RawCoinGeckoCoin(
                id="apecoin",
                symbol="ape",
                name="ApeCoin",
                platforms={"ethereum": APE_ETH},
            )
        ],
        [],
        [
            RawCoinGeckoExchangeTicker(
                venue_name="okx", base="APE", target="USDT", coin_id="apecoin"
            )
        ],
    )
    okx_ape = next(
        m for m in mappings if m.venue_name == "okx" and m.canonical_id == "apecoin"
    )
    assert okx_ape.contract_address == APE_ETH
    assert okx_ape.wallet_status_verified is True
    assert okx_ape.withdraw_fee_tokens == pytest.approx(1.5)


@pytest.mark.asyncio
async def test_cex_collector_parses_okx_minfee_and_coin_prefixed_network() -> None:
    fake_exchange = AsyncMock()
    fake_exchange.fetch_currencies = AsyncMock(
        return_value={
            "APE": {
                "code": "APE",
                "deposit": True,
                "withdraw": True,
                "networks": {
                    "APE-ERC20": {
                        "network": "APE-ERC20",
                        "deposit": True,
                        "withdraw": False,
                        "fee": None,
                        "info": {"minFee": "1.8", "minWd": "3"},
                    }
                },
            }
        }
    )
    col = CEXCollector(
        CEXVenueConfig(id="okx", ccxt_id="okx", enabled=True),
        exchange_client=fake_exchange,
        chain_registry=CHAIN_REGISTRY,
    )
    await col._maybe_refresh_wallet_status()
    states = col.get_wallet_network_states()
    assert ("APE", "eip155:1") in states
    st = states[("APE", "eip155:1")]
    assert st.deposit_enabled is True
    assert st.withdraw_enabled is False
    assert st.withdraw_fee_tokens == pytest.approx(1.8)
    assert st.min_withdraw_tokens == pytest.approx(3.0)


def test_validation_profile_enables_okx_while_production_keeps_okx_disabled() -> None:
    val = AppSettings.from_yaml(REPO_ROOT / "config" / "profiles" / "validation.example.yaml")
    prod = AppSettings.from_yaml(REPO_ROOT / "config" / "profiles" / "production.example.yaml")
    val_okx = next(c for c in val.cexs if c.id == "okx")
    prod_okx = next(c for c in prod.cexs if c.id == "okx")
    assert val_okx.enabled is True
    assert prod_okx.enabled is False


def test_black_swan_signoff_cli_runs_s1_through_s9_and_passes(tmp_path: Path, capsys) -> None:
    from arb_monitor.diagnostics.black_swan import main as black_swan_main

    out_md = tmp_path / "m3b_signoff.md"
    rc = black_swan_main(["--json", "--output", str(out_md)])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["passed"] is True
    assert payload["total_scenarios"] == 13
    assert payload["passed_scenarios"] == 13
    ids = [s["scenario_id"] for s in payload["scenarios"]]
    assert ids == [f"S{i}" for i in range(1, 14)]
    md_text = out_md.read_text(encoding="utf-8")
    assert "M3-B Black-Swan Replay Signoff Report" in md_text
    assert "S6" in md_text and "S9" in md_text and "S10" in md_text and "S13" in md_text
