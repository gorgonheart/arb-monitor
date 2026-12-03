from decimal import Decimal
from pathlib import Path

import httpx
import polars as pl
import pytest
import respx

from arb_monitor.mapping.builder import (
    AssetMappingBuilder,
    load_mapping_parquet,
    save_mapping_parquet,
)
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.sources import (
    RawCEXCurrencyNetwork,
    RawCoinGeckoCoin,
    RawCoinGeckoExchangeTicker,
    RawLifiToken,
    fetch_coingecko_coins_list,
    fetch_coingecko_exchange_tickers,
    fetch_lifi_tokens,
    parse_ccxt_currencies,
)
from arb_monitor.models.asset import VenueAssetMapping


@pytest.fixture
def chain_registry() -> ChainRegistry:
    return ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))


def test_fake_bsc_pepe_never_joins_real_eth_pepe(chain_registry: ChainRegistry):
    builder = AssetMappingBuilder(
        chain_registry=chain_registry,
        enabled_chains=["eip155:1", "eip155:56"],
    )

    cg_coins = [
        RawCoinGeckoCoin(
            id="pepe",
            symbol="pepe",
            name="Pepe",
            platforms={"ethereum": "0x6982508145454Ce325dDbE47a25d4ec3d2311933"},
        )
    ]
    cex_networks = [
        RawCEXCurrencyNetwork(
            venue_name="binance",
            currency_code="PEPE",
            raw_network="ERC20",
            chain_id="eip155:1",
            contract_address="0x6982508145454Ce325dDbE47a25d4ec3d2311933",
            decimals=18,
            withdraw_fee=100000.0,
            min_withdraw=200000.0,
        ),
        RawCEXCurrencyNetwork(
            venue_name="mexc",
            currency_code="PEPE",
            raw_network="BEP20",
            chain_id="eip155:56",
            contract_address="0xDeAdBeEf00000000000000000000000000009999",
            decimals=18,
        ),
        # Unverified CEX currency with no contract address must NOT join by symbol
        RawCEXCurrencyNetwork(
            venue_name="gate",
            currency_code="PEPE",
            raw_network="ERC20",
            chain_id="eip155:1",
            contract_address=None,
        ),
    ]
    lifi_tokens = [
        RawLifiToken(
            chain_id="eip155:1",
            address="0x6982508145454ce325ddbe47a25d4ec3d2311933",
            symbol="PEPE",
            decimals=18,
            name="Pepe",
        ),
        RawLifiToken(
            chain_id="eip155:56",
            address="0xdeadbeef00000000000000000000000000009999",
            symbol="PEPE",
            decimals=18,
            name="Fake PEPE",
        ),
    ]

    mappings = builder.build_mappings(
        cex_networks=cex_networks,
        cg_coins=cg_coins,
        lifi_tokens=lifi_tokens,
    )

    gate_rows = [m for m in mappings if m.venue_name == "gate"]
    assert gate_rows == []

    eth_cex = [m for m in mappings if m.venue_type == "CEX" and m.venue_name == "binance"]
    bsc_cex = [m for m in mappings if m.venue_type == "CEX" and m.venue_name == "mexc"]
    assert len(eth_cex) == 1
    assert len(bsc_cex) == 1

    assert eth_cex[0].canonical_id == "pepe"
    assert eth_cex[0].coingecko_id == "pepe"
    assert eth_cex[0].contract_address == "0x6982508145454ce325ddbe47a25d4ec3d2311933"

    assert bsc_cex[0].canonical_id == "caip19:eip155:56/0xdeadbeef00000000000000000000000000009999"
    assert bsc_cex[0].coingecko_id is None
    assert bsc_cex[0].canonical_id != eth_cex[0].canonical_id

    # DEX universe entries preserve distinct canonical_ids
    dex_by_chain = {(m.chain_id, m.contract_address): m for m in mappings if m.venue_type == "DEX"}
    assert dex_by_chain[("eip155:1", "0x6982508145454ce325ddbe47a25d4ec3d2311933")].canonical_id == "pepe"
    assert (
        dex_by_chain[("eip155:56", "0xdeadbeef00000000000000000000000000009999")].canonical_id
        == "caip19:eip155:56/0xdeadbeef00000000000000000000000000009999"
    )


def test_arbitrum_native_usdc_vs_bridged_usdce_distinct_canonical_ids(chain_registry: ChainRegistry):
    builder = AssetMappingBuilder(
        chain_registry=chain_registry,
        enabled_chains=["eip155:42161"],
    )

    native_addr = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
    bridged_addr = "0xff970a61a04b1ca14834a43f5de4533ebddb5cc8"

    cg_coins = [
        RawCoinGeckoCoin(
            id="usd-coin",
            symbol="usdc",
            name="USDC",
            platforms={"arbitrum-one": native_addr},
        ),
        RawCoinGeckoCoin(
            id="usd-coin-ethereum-bridged",
            symbol="usdc.e",
            name="USD Coin (Arb1)",
            platforms={"arbitrum-one": bridged_addr},
        ),
    ]
    cex_networks = [
        RawCEXCurrencyNetwork(
            venue_name="binance",
            currency_code="USDC",
            raw_network="ARBITRUM",
            chain_id="eip155:42161",
            contract_address=native_addr,
            decimals=6,
        ),
        RawCEXCurrencyNetwork(
            venue_name="gate",
            currency_code="USDC",
            raw_network="ARB",
            chain_id="eip155:42161",
            contract_address=bridged_addr,
            decimals=6,
        ),
    ]

    mappings = builder.build_mappings(
        cex_networks=cex_networks,
        cg_coins=cg_coins,
        lifi_tokens=[],
    )

    binance_usdc = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "binance")
    gate_usdce = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "gate")

    assert binance_usdc.canonical_id == "usd-coin"
    assert gate_usdce.canonical_id == "usd-coin-ethereum-bridged"
    assert binance_usdc.canonical_id != gate_usdce.canonical_id


def test_multiplier_symbol_scaling_and_literal_prefix_guard(chain_registry: ChainRegistry):
    builder = AssetMappingBuilder(
        chain_registry=chain_registry,
        enabled_chains=["eip155:1", "solana:mainnet"],
    )

    cg_coins = [
        RawCoinGeckoCoin(
            id="pepe",
            symbol="pepe",
            name="Pepe",
            platforms={"ethereum": "0x6982508145454ce325ddbe47a25d4ec3d2311933"},
        ),
        RawCoinGeckoCoin(
            id="1000sats-ordinals",
            symbol="1000sats",
            name="1000SATS",
            platforms={"solana": "1000SatsMintAddressCaseSensitive111111111111"},
        ),
    ]
    cex_networks = [
        RawCEXCurrencyNetwork(
            venue_name="binance",
            currency_code="1000PEPE",
            raw_network="ERC20",
            chain_id="eip155:1",
            contract_address="0x6982508145454ce325ddbe47a25d4ec3d2311933",
            decimals=18,
            withdraw_fee=250.0,
            min_withdraw=500.0,
        ),
        RawCEXCurrencyNetwork(
            venue_name="okx",
            currency_code="1000SATS",
            raw_network="SOL",
            chain_id="solana:mainnet",
            contract_address="1000SatsMintAddressCaseSensitive111111111111",
            decimals=9,
            withdraw_fee=12.0,
            min_withdraw=30.0,
        ),
    ]

    mappings = builder.build_mappings(
        cex_networks=cex_networks,
        cg_coins=cg_coins,
        lifi_tokens=[],
    )

    pepe_row = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "binance")
    assert pepe_row.canonical_id == "pepe"
    assert pepe_row.venue_symbol == "1000PEPE"
    assert pepe_row.base_symbol == "PEPE"
    assert pepe_row.unit_multiplier == Decimal("1000")
    assert pepe_row.withdraw_fee_tokens == pytest.approx(250_000.0)
    assert pepe_row.min_withdraw_tokens == pytest.approx(500_000.0)

    sats_row = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx")
    assert sats_row.canonical_id == "1000sats-ordinals"
    assert sats_row.unit_multiplier == Decimal("1")
    assert sats_row.withdraw_fee_tokens == pytest.approx(12.0)
    assert sats_row.min_withdraw_tokens == pytest.approx(30.0)


def test_unauthenticated_cex_fallback_via_coingecko_exchange_tickers(chain_registry: ChainRegistry):
    builder = AssetMappingBuilder(
        chain_registry=chain_registry,
        enabled_chains=["solana:mainnet", "eip155:1"],
    )

    jup_mint = "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN"
    pepe_addr = "0x6982508145454ce325ddbe47a25d4ec3d2311933"

    cg_coins = [
        RawCoinGeckoCoin(
            id="jupiter-exchange-solana",
            symbol="jup",
            name="Jupiter",
            platforms={"solana": jup_mint},
        ),
        RawCoinGeckoCoin(
            id="pepe",
            symbol="pepe",
            name="Pepe",
            platforms={"ethereum": pepe_addr},
        ),
    ]
    cex_networks = [
        # Already verified on okx via explicit contract; ticker fallback must NOT duplicate it
        RawCEXCurrencyNetwork(
            venue_name="okx",
            currency_code="PEPE",
            raw_network="ERC20",
            chain_id="eip155:1",
            contract_address=pepe_addr,
            withdraw_fee=100000.0,
            min_withdraw=200000.0,
        ),
    ]
    lifi_tokens = [
        RawLifiToken(
            chain_id="solana:mainnet",
            address=jup_mint,
            symbol="JUP",
            decimals=6,
            name="Jupiter",
        )
    ]
    cg_exchange_tickers = [
        RawCoinGeckoExchangeTicker(
            venue_name="okx",
            base="JUP",
            target="USDT",
            coin_id="jupiter-exchange-solana",
        ),
        RawCoinGeckoExchangeTicker(
            venue_name="okx",
            base="JUP",
            target="USDC",
            coin_id="jupiter-exchange-solana",
        ),
        RawCoinGeckoExchangeTicker(
            venue_name="okx",
            base="PEPE",
            target="USDT",
            coin_id="pepe",
        ),
    ]

    mappings = builder.build_mappings(
        cex_networks=cex_networks,
        cg_coins=cg_coins,
        lifi_tokens=lifi_tokens,
        cg_exchange_tickers=cg_exchange_tickers,
    )

    okx_jup = [m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx" and m.canonical_id == "jupiter-exchange-solana"]
    assert len(okx_jup) == 1
    assert okx_jup[0].chain_id == "solana:mainnet"
    assert okx_jup[0].contract_address == jup_mint  # Exact Base58 case preserved
    assert okx_jup[0].decimals == 6
    assert okx_jup[0].wallet_status_verified is False
    assert okx_jup[0].deposit_enabled is True
    assert okx_jup[0].withdraw_enabled is True
    assert okx_jup[0].withdraw_fee_tokens == 0.0
    assert okx_jup[0].min_withdraw_tokens == 0.0

    okx_pepe = [m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx" and m.canonical_id == "pepe"]
    assert len(okx_pepe) == 1
    assert okx_pepe[0].wallet_status_verified is True
    assert okx_pepe[0].withdraw_fee_tokens == pytest.approx(100000.0)


@pytest.mark.asyncio
async def test_ccxt_parser_http_fetchers_and_parquet_roundtrip(
    chain_registry: ChainRegistry,
    tmp_path: Path,
):
    ccxt_payload = {
        "PEPE": {
            "code": "PEPE",
            "networks": {
                "ETH": {
                    "id": "ETH",
                    "network": "ERC20",
                    "deposit": True,
                    "withdraw": True,
                    "fee": 120000.0,
                    "limits": {"withdraw": {"min": 250000.0}},
                    "info": {
                        "contractAddress": "0x6982508145454Ce325dDbE47a25d4ec3d2311933",
                        "decimals": 18,
                    },
                },
                "UNKNOWN_NET": {
                    "id": "UNKNOWN_NET",
                    "network": "UNKNOWN_NET",
                    "deposit": True,
                    "withdraw": False,
                },
            },
        },
        "JUP": {
            "code": "JUP",
            "networks": {
                "SOL": {
                    "id": "SOL",
                    "network": "SOL",
                    "deposit": True,
                    "withdraw": False,
                    "fee": 0.5,
                    "limits": {"withdraw": {"min": 1.0}},
                    "precision": 6,
                    "contract": "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
                }
            },
        },
    }
    parsed_cex = parse_ccxt_currencies("binance", ccxt_payload, chain_registry)
    assert len(parsed_cex) == 2
    by_code = {r.currency_code: r for r in parsed_cex}
    assert by_code["PEPE"].chain_id == "eip155:1"
    assert by_code["PEPE"].contract_address == "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    assert by_code["PEPE"].withdraw_fee == pytest.approx(120000.0)
    assert by_code["PEPE"].min_withdraw == pytest.approx(250000.0)
    assert by_code["JUP"].chain_id == "solana:mainnet"
    assert by_code["JUP"].contract_address == "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN"
    assert by_code["JUP"].decimals == 6
    assert by_code["JUP"].withdraw_enabled is False

    with respx.mock(assert_all_called=True) as mock_http:
        mock_http.get(
            "https://api.coingecko.com/api/v3/coins/list",
            params={"include_platform": "true"},
        ).mock(
            return_value=httpx.Response(
                200,
                json=[
                    {
                        "id": "pepe",
                        "symbol": "pepe",
                        "name": "Pepe",
                        "platforms": {
                            "ethereum": "0x6982508145454ce325ddbe47a25d4ec3d2311933",
                            "empty": "",
                            "null_plat": None,
                        },
                    },
                    {
                        "id": "jupiter-exchange-solana",
                        "symbol": "jup",
                        "name": "Jupiter",
                        "platforms": {
                            "solana": "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
                        },
                    },
                ],
            )
        )
        mock_http.get(
            "https://api.coingecko.com/api/v3/exchanges/okx/tickers",
            params={"page": 1},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "name": "OKX",
                    "tickers": [
                        {
                            "base": "JUP",
                            "target": "USDT",
                            "coin_id": "jupiter-exchange-solana",
                        }
                    ],
                },
            )
        )
        mock_http.get(
            "https://api.coingecko.com/api/v3/exchanges/okx/tickers",
            params={"page": 2},
        ).mock(return_value=httpx.Response(200, json={"name": "OKX", "tickers": []}))
        mock_http.get(
            "https://li.quest/v1/tokens",
            params={"chains": "1,1151111081099710"},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "tokens": {
                        "1": [
                            {
                                "address": "0x6982508145454Ce325dDbE47a25d4ec3d2311933",
                                "symbol": "PEPE",
                                "decimals": 18,
                                "name": "Pepe",
                                "coinKey": "PEPE",
                            }
                        ],
                        "1151111081099710": [
                            {
                                "address": "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
                                "symbol": "JUP",
                                "decimals": 6,
                                "name": "Jupiter",
                                "coinKey": "JUP",
                            }
                        ],
                    }
                },
            )
        )

        async with httpx.AsyncClient() as client:
            cg_coins = await fetch_coingecko_coins_list(client)
            okx_tickers = await fetch_coingecko_exchange_tickers(
                client, venue_name="okx", cg_exchange_id="okx", max_pages=3
            )
            lifi_tokens = await fetch_lifi_tokens(
                client,
                chain_registry=chain_registry,
                enabled_chains=["eip155:1", "solana:mainnet"],
            )

    assert len(cg_coins) == 2
    assert cg_coins[0].platforms == {"ethereum": "0x6982508145454ce325ddbe47a25d4ec3d2311933"}
    assert len(okx_tickers) == 1
    assert okx_tickers[0].coin_id == "jupiter-exchange-solana"
    assert len(lifi_tokens) == 2

    builder = AssetMappingBuilder(
        chain_registry=chain_registry,
        enabled_chains=["eip155:1", "solana:mainnet"],
    )
    mappings = builder.build_mappings(
        cex_networks=parsed_cex,
        cg_coins=cg_coins,
        lifi_tokens=lifi_tokens,
        cg_exchange_tickers=okx_tickers,
    )
    # Add a 1000x entry explicitly to verify Decimal preservation across Parquet
    mappings_with_mult = list(mappings) + [
        VenueAssetMapping(
            canonical_id="pepe",
            venue_type="CEX",
            venue_name="gate",
            venue_symbol="1000PEPE",
            base_symbol="PEPE",
            unit_multiplier=Decimal("1000"),
            chain_id="eip155:1",
            contract_address="0x6982508145454ce325ddbe47a25d4ec3d2311933",
            decimals=18,
            withdraw_fee_tokens=100000.0,
            min_withdraw_tokens=200000.0,
            wallet_status_verified=True,
            coingecko_id="pepe",
        )
    ]

    parquet_path = tmp_path / "mappings.parquet"
    df = save_mapping_parquet(mappings_with_mult, parquet_path)
    assert isinstance(df, pl.DataFrame)
    assert parquet_path.exists()
    assert not parquet_path.with_name(f"{parquet_path.name}.tmp").exists()

    restored = load_mapping_parquet(parquet_path)
    assert restored == mappings_with_mult
    assert restored[-1].unit_multiplier == Decimal("1000")
    assert isinstance(restored[-1].unit_multiplier, Decimal)

    # Empty list round-trip
    empty_path = tmp_path / "empty.parquet"
    empty_df = save_mapping_parquet([], empty_path)
    assert empty_df.height == 0
    assert load_mapping_parquet(empty_path) == []


@pytest.mark.asyncio
async def test_fetch_lifi_tokens_per_chain_parallel_isolates_failing_chain(
    chain_registry: ChainRegistry,
) -> None:
    with respx.mock(assert_all_called=True) as mock_http:
        mock_http.get(
            "https://li.quest/v1/tokens",
            params={"chains": "1"},
        ).mock(
            return_value=httpx.Response(
                200,
                json={
                    "tokens": {
                        "1": [
                            {
                                "address": "0x6982508145454Ce325dDbE47a25d4ec3d2311933",
                                "symbol": "PEPE",
                                "decimals": 18,
                                "name": "Pepe",
                                "coinKey": "PEPE",
                            }
                        ]
                    }
                },
            )
        )
        mock_http.get(
            "https://li.quest/v1/tokens",
            params={"chains": "728126428"},
        ).mock(return_value=httpx.Response(503, json={"error": "tron upstream unavailable"}))

        async with httpx.AsyncClient() as client:
            lifi_tokens = await fetch_lifi_tokens(
                client,
                chain_registry=chain_registry,
                enabled_chains=["eip155:1", "tron:mainnet"],
                per_chain=True,
            )

    assert len(lifi_tokens) == 1
    assert lifi_tokens[0].chain_id == "eip155:1"
    assert lifi_tokens[0].symbol == "PEPE"


def test_solana_mapping_fallback_defaults_to_9_decimals_not_18(
    chain_registry: ChainRegistry,
) -> None:
    builder = AssetMappingBuilder(chain_registry, enabled_chains=["solana:mainnet"])
    sol_mint = "So11111111111111111111111111111111111111112"
    custom_mint = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"

    parsed = parse_ccxt_currencies(
        "okx",
        {
            "GRAM": {
                "code": "GRAM",
                "networks": {
                    "SOL": {
                        "network": "SOL",
                        "deposit": True,
                        "withdraw": True,
                        "info": {"ctAddr": custom_mint[-6:]},
                    }
                },
            }
        },
        chain_registry,
    )
    assert len(parsed) == 1
    assert parsed[0].decimals == 9

    cg_coins = [
        RawCoinGeckoCoin(
            id="gram-sol",
            symbol="gram",
            name="Gram",
            platforms={"solana": custom_mint},
        )
    ]
    cg_tickers = [
        RawCoinGeckoExchangeTicker(
            venue_name="okx", base="GRAM", target="USDT", coin_id="gram-sol"
        )
    ]
    mappings = builder.build_mappings(parsed, cg_coins, [], cg_tickers)
    okx_gram = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx")
    assert okx_gram.decimals == 9


def test_cex_row_prefers_lifi_decimals_over_chain_default_for_shared_contract(
    chain_registry: ChainRegistry,
) -> None:
    """An explicit CEX contract must inherit LI.FI's chain-read decimals, not the chain default.

    okx lists XSTRC on Solana with a full mint but no decimals field, so the Solana default (9)
    used to win even though the mint really has 8 decimals. That 10x gap is what produced the
    10x phantom PnL on STRCX/XSTRC paper fills.
    """
    builder = AssetMappingBuilder(chain_registry, enabled_chains=["solana:mainnet"])
    mint = "Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH"

    parsed = parse_ccxt_currencies(
        "okx",
        {
            "XSTRC": {
                "code": "XSTRC",
                "networks": {
                    "SOL": {
                        "network": "SOL",
                        "deposit": True,
                        "withdraw": True,
                        "info": {"ctAddr": mint},
                    }
                },
            }
        },
        chain_registry,
    )
    assert len(parsed) == 1
    assert parsed[0].contract_address == mint
    assert parsed[0].decimals == 9  # chain default, listing carries no decimals field

    lifi_tokens = [
        RawLifiToken(
            chain_id="solana",
            address=mint,
            symbol="STRCX",
            name="Strategy xStock",
            decimals=8,
        )
    ]

    mappings = builder.build_mappings(parsed, [], lifi_tokens)
    cex_row = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx")
    onchain_row = next(m for m in mappings if m.venue_type == "DEX")
    assert cex_row.decimals == 8
    assert onchain_row.decimals == 8
    assert cex_row.decimals == onchain_row.decimals


def test_cex_row_keeps_own_decimals_when_lifi_has_no_match(
    chain_registry: ChainRegistry,
) -> None:
    """No LI.FI token for the contract -> the CEX-reported value must survive untouched."""
    builder = AssetMappingBuilder(chain_registry, enabled_chains=["solana:mainnet"])
    mint = "Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH"
    other_mint = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"

    parsed = parse_ccxt_currencies(
        "okx",
        {
            "XSTRC": {
                "code": "XSTRC",
                "networks": {
                    "SOL": {
                        "network": "SOL",
                        "deposit": True,
                        "withdraw": True,
                        "info": {"ctAddr": mint},
                    }
                },
            }
        },
        chain_registry,
    )
    lifi_tokens = [
        RawLifiToken(
            chain_id="solana",
            address=other_mint,
            symbol="OTHER",
            name="Other",
            decimals=6,
        )
    ]

    mappings = builder.build_mappings(parsed, [], lifi_tokens)
    cex_row = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx")
    assert cex_row.decimals == 9


def test_okx_contract_suffix_rejects_mismatched_coingecko_fallback_and_accepts_match(
    chain_registry: ChainRegistry,
) -> None:
    builder = AssetMappingBuilder(chain_registry, enabled_chains=["eip155:1"])
    real_addr = "0x744d70fdbe2ba4cf95131626614a1768ac805aaa"
    wrong_addr = "0x111111111111111111111111111111111111bbbb"

    parsed = parse_ccxt_currencies(
        "okx",
        {
            "SNT": {
                "code": "SNT",
                "networks": {
                    "ERC20": {
                        "network": "ERC20",
                        "deposit": True,
                        "withdraw": True,
                        "info": {"ctAddr": "805aaa"},
                    }
                },
            }
        },
        chain_registry,
    )
    assert len(parsed) == 1
    assert parsed[0].contract_address is None
    assert parsed[0].contract_suffix == "805aaa"

    cg_coins = [
        RawCoinGeckoCoin(
            id="status-fake",
            symbol="snt",
            name="Fake Status",
            platforms={"ethereum": wrong_addr},
        ),
        RawCoinGeckoCoin(
            id="status",
            symbol="snt",
            name="Status",
            platforms={"ethereum": real_addr},
        ),
    ]
    cg_tickers = [
        RawCoinGeckoExchangeTicker(venue_name="okx", base="SNT", target="USDT", coin_id="status-fake"),
        RawCoinGeckoExchangeTicker(venue_name="okx", base="SNT", target="USDT", coin_id="status"),
    ]
    mappings = builder.build_mappings(parsed, cg_coins, [], cg_tickers)
    okx_rows = [m for m in mappings if m.venue_type == "CEX" and m.venue_name == "okx"]
    assert len(okx_rows) == 1
    assert okx_rows[0].canonical_id == "status"
    assert okx_rows[0].contract_address == real_addr
