"""Contract-verified multi-chain network enrichment for Hybrid Orderbook DEX venues."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from arb_monitor.mapping.chain_normalizer import ChainRegistry, normalize_contract_address
from arb_monitor.mapping.sources import (
    RawCEXCurrencyNetwork,
    RawCoinGeckoCoin,
    RawLifiToken,
)

ASTER_SUPPORTED_CHAINS: tuple[str, ...] = (
    "eip155:56",
    "eip155:42161",
    "eip155:1",
    "solana:mainnet",
)

_ASTER_HUB_SYMBOLS: tuple[str, ...] = ("USDT", "USDC", "BNB", "ETH", "SOL")

HYPERLIQUID_UNIT_BRIDGE_ASSETS: dict[str, dict[str, Any]] = {
    "USOL": {
        "chain_id": "solana:mainnet",
        "contract_address": "So11111111111111111111111111111111111111112",
        "decimals": 9,
        "withdraw_fee": 0.0,
        "min_withdraw": 0.05,
    },
    "UETH": {
        "chain_id": "eip155:1",
        "contract_address": "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",
        "decimals": 18,
        "withdraw_fee": 0.0,
        "min_withdraw": 0.005,
    },
    "UFART": {
        "chain_id": "solana:mainnet",
        "contract_address": "9BB6NFEcjBCtnNLFko2FqVQBq8HHM13kCyYcdQbgpump",
        "decimals": 6,
        "withdraw_fee": 0.0,
        "min_withdraw": 1.0,
    },
    "UPUMP": {
        "chain_id": "solana:mainnet",
        "contract_address": "pumpCmXqMfrsAkQ5r49WcJnRayYRqmXz6ae8H7H9Dfn",
        "decimals": 6,
        "withdraw_fee": 0.0,
        "min_withdraw": 100.0,
    },
}


def _safe_int(value: Any, default: int) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return default


def _append_unique(
    results: list[RawCEXCurrencyNetwork],
    seen: set[tuple[str, str, str, str]],
    record: RawCEXCurrencyNetwork,
) -> None:
    key = (
        record.venue_name,
        record.currency_code,
        record.chain_id,
        record.contract_address or "",
    )
    if key not in seen:
        seen.add(key)
        results.append(record)


def _enrich_hyperliquid_networks(
    venue_id: str,
    currencies_payload: dict[str, Any] | None,
    markets_payload: dict[str, Any] | None,
    chain_registry: ChainRegistry,
) -> list[RawCEXCurrencyNetwork]:
    raw_to_base: dict[str, str] = {}
    if isinstance(markets_payload, dict):
        for sym, market in markets_payload.items():
            if not isinstance(market, dict):
                continue
            is_spot = market.get("spot")
            if is_spot is False or (is_spot is None and ":" in str(market.get("symbol") or sym)):
                continue
            info = market.get("info") if isinstance(market.get("info"), dict) else {}
            base_name = market.get("baseName") or info.get("baseName")
            base = market.get("base")
            if isinstance(base_name, str) and base_name.strip() and isinstance(base, str) and base.strip():
                raw_to_base[base_name.strip().upper()] = base.strip().upper()

    results: list[RawCEXCurrencyNetwork] = []
    seen: set[tuple[str, str, str, str]] = set()
    if not isinstance(currencies_payload, dict):
        return results

    for currency_key, entry in currencies_payload.items():
        if not isinstance(entry, dict):
            continue
        info = entry.get("info") if isinstance(entry.get("info"), dict) else {}
        raw_name = str(info.get("name") or entry.get("id") or currency_key).strip().upper()
        ccxt_code = str(entry.get("code") or currency_key).strip().upper()
        resolved_code = raw_to_base.get(raw_name) or raw_to_base.get(ccxt_code) or ccxt_code

        evm_contract = info.get("evmContract") if "evmContract" in info else entry.get("evmContract")
        evm_addr: str | None = None
        extra_wei_decimals = 0
        if isinstance(evm_contract, str) and evm_contract.strip():
            evm_addr = evm_contract.strip()
        elif isinstance(evm_contract, dict):
            raw_addr = evm_contract.get("address")
            if isinstance(raw_addr, str) and raw_addr.strip():
                evm_addr = raw_addr.strip()
            extra_wei_decimals = _safe_int(evm_contract.get("evm_extra_wei_decimals"), 0)

        if evm_addr is not None:
            base_wei_decimals = _safe_int(
                info.get("weiDecimals") if info.get("weiDecimals") is not None else entry.get("precision"),
                18,
            )
            _append_unique(
                results,
                seen,
                RawCEXCurrencyNetwork(
                    venue_name=venue_id,
                    currency_code=resolved_code,
                    raw_network="HYPEREVM",
                    chain_id="eip155:999",
                    contract_address=normalize_contract_address("eip155:999", evm_addr),
                    decimals=max(0, base_wei_decimals + extra_wei_decimals),
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=0.0,
                    min_withdraw=0.0,
                    wallet_status_verified=True,
                ),
            )

        if resolved_code == "USDC" or raw_name == "USDC":
            arb_chain = chain_registry.get_chain("eip155:42161")
            usdc_tok = (
                arb_chain.hub_tokens.get("USDC") or arb_chain.quote_token
                if arb_chain is not None
                else None
            )
            usdc_addr = (
                usdc_tok.address
                if usdc_tok is not None
                else "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
            )
            usdc_decimals = usdc_tok.decimals if usdc_tok is not None else 6
            _append_unique(
                results,
                seen,
                RawCEXCurrencyNetwork(
                    venue_name=venue_id,
                    currency_code="USDC",
                    raw_network="ARBITRUM",
                    chain_id="eip155:42161",
                    contract_address=normalize_contract_address("eip155:42161", usdc_addr),
                    decimals=usdc_decimals,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=1.0,
                    min_withdraw=5.0,
                    wallet_status_verified=True,
                ),
            )

        full_name = str(info.get("fullName") or entry.get("name") or "").strip()
        if (
            full_name.startswith("Unit ")
            or raw_name in HYPERLIQUID_UNIT_BRIDGE_ASSETS
            or ccxt_code in HYPERLIQUID_UNIT_BRIDGE_ASSETS
        ):
            unit_spec = HYPERLIQUID_UNIT_BRIDGE_ASSETS.get(
                raw_name
            ) or HYPERLIQUID_UNIT_BRIDGE_ASSETS.get(ccxt_code)
            if unit_spec is not None:
                unit_chain = str(unit_spec["chain_id"])
                _append_unique(
                    results,
                    seen,
                    RawCEXCurrencyNetwork(
                        venue_name=venue_id,
                        currency_code=resolved_code,
                        raw_network=unit_chain,
                        chain_id=unit_chain,
                        contract_address=normalize_contract_address(
                            unit_chain, str(unit_spec["contract_address"])
                        ),
                        decimals=int(unit_spec["decimals"]),
                        deposit_enabled=True,
                        withdraw_enabled=True,
                        withdraw_fee=float(unit_spec["withdraw_fee"]),
                        min_withdraw=float(unit_spec["min_withdraw"]),
                        wallet_status_verified=True,
                    ),
                )

    return results


def _enrich_aster_networks(
    venue_id: str,
    currencies_payload: dict[str, Any] | None,
    markets_payload: dict[str, Any] | None,
    chain_registry: ChainRegistry,
    *,
    cg_coins: Sequence[RawCoinGeckoCoin],
    lifi_tokens: Sequence[RawLifiToken],
) -> list[RawCEXCurrencyNetwork]:
    supported_set = set(ASTER_SUPPORTED_CHAINS)
    lifi_by_contract: dict[tuple[str, str], RawLifiToken] = {}
    for tok in lifi_tokens:
        chain_id = chain_registry.normalize_chain(tok.chain_id) or tok.chain_id
        if chain_id not in supported_set:
            continue
        norm_addr = normalize_contract_address(chain_id, tok.address)
        lifi_by_contract[(chain_id, norm_addr)] = tok

    cg_by_contract: dict[tuple[str, str], RawCoinGeckoCoin] = {}
    for coin in cg_coins:
        for platform_key, raw_addr in coin.platforms.items():
            if not raw_addr or not raw_addr.strip():
                continue
            chain_id = chain_registry.normalize_chain(platform_key)
            if chain_id is None or chain_id not in supported_set:
                continue
            norm_addr = normalize_contract_address(chain_id, raw_addr)
            cg_by_contract.setdefault((chain_id, norm_addr), coin)

    results: list[RawCEXCurrencyNetwork] = []
    seen: set[tuple[str, str, str, str]] = set()
    active_symbols: set[str] = set()

    if isinstance(markets_payload, dict):
        for sym, market in markets_payload.items():
            if not isinstance(market, dict):
                continue
            symbol_str = str(market.get("symbol") or sym)
            if market.get("spot") is not True or ":" in symbol_str:
                continue
            if market.get("active") is False:
                continue
            base = str(market.get("base") or "").strip().upper()
            quote = str(market.get("quote") or "").strip().upper()
            if base:
                active_symbols.add(base)
            if quote:
                active_symbols.add(quote)

            info = market.get("info") if isinstance(market.get("info"), dict) else {}
            raw_addr = info.get("baseAssetAddress")
            if not isinstance(raw_addr, str) or not raw_addr.strip() or not base:
                continue

            for chain_id in ASTER_SUPPORTED_CHAINS:
                norm_addr = normalize_contract_address(chain_id, raw_addr)
                lifi_tok = lifi_by_contract.get((chain_id, norm_addr))
                cg_coin = cg_by_contract.get((chain_id, norm_addr))
                if lifi_tok is None and cg_coin is None:
                    continue
                decimals = lifi_tok.decimals if lifi_tok is not None else 18
                _append_unique(
                    results,
                    seen,
                    RawCEXCurrencyNetwork(
                        venue_name=venue_id,
                        currency_code=base,
                        raw_network=chain_id,
                        chain_id=chain_id,
                        contract_address=norm_addr,
                        decimals=decimals,
                        deposit_enabled=True,
                        withdraw_enabled=True,
                        withdraw_fee=0.0,
                        min_withdraw=0.0,
                        wallet_status_verified=False,
                    ),
                )

    if not active_symbols and isinstance(currencies_payload, dict):
        for code_key, entry in currencies_payload.items():
            if isinstance(entry, dict) and entry.get("active") is False:
                continue
            code = str((entry or {}).get("code") if isinstance(entry, dict) else code_key).strip().upper()
            if code:
                active_symbols.add(code)

    for hub_symbol in _ASTER_HUB_SYMBOLS:
        if hub_symbol not in active_symbols:
            continue
        for chain_id in ASTER_SUPPORTED_CHAINS:
            chain_info = chain_registry.get_chain(chain_id)
            if chain_info is None:
                continue
            hub_tok = chain_info.hub_tokens.get(hub_symbol)
            if hub_tok is None:
                continue
            norm_addr = normalize_contract_address(chain_id, hub_tok.address)
            _append_unique(
                results,
                seen,
                RawCEXCurrencyNetwork(
                    venue_name=venue_id,
                    currency_code=hub_symbol,
                    raw_network=chain_id,
                    chain_id=chain_id,
                    contract_address=norm_addr,
                    decimals=hub_tok.decimals,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee=0.0,
                    min_withdraw=0.0,
                    wallet_status_verified=False,
                ),
            )

    return results


def enrich_hybrid_dex_networks(
    venue_id: str,
    ccxt_id: str,
    currencies_payload: dict[str, Any] | None,
    markets_payload: dict[str, Any] | None,
    chain_registry: ChainRegistry,
    *,
    cg_coins: Sequence[RawCoinGeckoCoin] = (),
    lifi_tokens: Sequence[RawLifiToken] = (),
) -> list[RawCEXCurrencyNetwork]:
    """Synthesize contract-verified multi-chain network records for Hybrid DEX venues."""
    normalized_ccxt_id = ccxt_id.strip().lower()
    if normalized_ccxt_id == "backpack":
        return []
    if normalized_ccxt_id == "hyperliquid":
        return _enrich_hyperliquid_networks(
            venue_id, currencies_payload, markets_payload, chain_registry
        )
    if normalized_ccxt_id == "aster":
        return _enrich_aster_networks(
            venue_id,
            currencies_payload,
            markets_payload,
            chain_registry,
            cg_coins=cg_coins,
            lifi_tokens=lifi_tokens,
        )
    return []
