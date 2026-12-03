"""Stage 0 anti-scam cross-venue & cross-chain asset mapping builder and Parquet I/O."""

import os
from collections import defaultdict
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path

import polars as pl

from arb_monitor.mapping.chain_normalizer import (
    ChainRegistry,
    normalize_contract_address,
    parse_multiplier_symbol,
)
from arb_monitor.mapping.sources import (
    RawCEXCurrencyNetwork,
    RawCoinGeckoCoin,
    RawCoinGeckoExchangeTicker,
    RawLifiToken,
)
from arb_monitor.models.asset import VenueAssetMapping

_MAPPING_PARQUET_SCHEMA: dict[str, pl.DataType] = {
    "canonical_id": pl.Utf8,
    "venue_type": pl.Utf8,
    "venue_name": pl.Utf8,
    "venue_symbol": pl.Utf8,
    "base_symbol": pl.Utf8,
    "unit_multiplier": pl.Utf8,
    "chain_id": pl.Utf8,
    "contract_address": pl.Utf8,
    "decimals": pl.Int64,
    "deposit_enabled": pl.Boolean,
    "withdraw_enabled": pl.Boolean,
    "withdraw_fee_tokens": pl.Float64,
    "min_withdraw_tokens": pl.Float64,
    "wallet_status_verified": pl.Boolean,
    "coingecko_id": pl.Utf8,
}

_NATIVE_ADDRESS_SENTINELS = frozenset(
    {
        "",
        "0x0",
        "0x0000000000000000000000000000000000000000",
        "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
        "so1",
        "bnb",
        "trx",
    }
)


class AssetMappingBuilder:
    """Builds contract-verified VenueAssetMapping records without ticker-only joins."""

    def __init__(
        self,
        chain_registry: ChainRegistry,
        enabled_chains: Sequence[str] | None = None,
    ) -> None:
        self.chain_registry = chain_registry
        if enabled_chains is None:
            self.enabled_chains: set[str] | None = None
        else:
            self.enabled_chains = {
                chain_registry.normalize_chain(c) or c for c in enabled_chains
            }

    def _is_chain_enabled(self, chain_id: str | None) -> bool:
        if chain_id is None:
            return False
        if self.enabled_chains is None:
            return True
        return chain_id in self.enabled_chains

    @staticmethod
    def _resolve_symbol_and_multiplier(
        venue_symbol: str,
        underlying_symbol: str | None,
    ) -> tuple[str, Decimal]:
        """Apply lot multiplier only when underlying token symbol lacks that numeric prefix."""
        parsed_mult, parsed_base = parse_multiplier_symbol(venue_symbol)
        if parsed_mult > Decimal("1") and underlying_symbol:
            prefix = str(parsed_mult)
            if not underlying_symbol.upper().startswith(prefix):
                return parsed_base, parsed_mult
        return venue_symbol, Decimal("1")

    @staticmethod
    def _resolve_canonical_identity(
        chain_id: str,
        contract_address: str,
        contract_to_cg: dict[tuple[str, str], RawCoinGeckoCoin],
        lifi_by_contract: dict[tuple[str, str], RawLifiToken],
    ) -> tuple[str, str | None, str | None]:
        key = (chain_id, contract_address)
        cg_coin = contract_to_cg.get(key)
        if cg_coin is not None:
            return cg_coin.id, cg_coin.id, cg_coin.symbol.strip().upper() or None

        lifi_tok = lifi_by_contract.get(key)
        lifi_symbol = lifi_tok.symbol.strip().upper() if lifi_tok and lifi_tok.symbol else None
        return f"caip19:{chain_id}/{contract_address}", None, lifi_symbol

    def _resolve_cex_contract_and_decimals(
        self,
        net: RawCEXCurrencyNetwork,
        chain_id: str,
    ) -> tuple[str | None, int]:
        """Resolve explicit contract or strictly map chain native_gas_symbol to wrapped hub."""
        raw_addr = (net.contract_address or "").strip()
        if raw_addr.lower() not in _NATIVE_ADDRESS_SENTINELS:
            return raw_addr, net.decimals
        chain_info = self.chain_registry.get_chain(chain_id)
        if chain_info is not None and chain_info.native_gas_symbol:
            native_sym = chain_info.native_gas_symbol.strip().upper()
            if net.currency_code.strip().upper() == native_sym:
                hub_tok = chain_info.hub_tokens.get(native_sym)
                if hub_tok is None:
                    for k, v in chain_info.hub_tokens.items():
                        if k.strip().upper() == native_sym:
                            hub_tok = v
                            break
                if hub_tok is not None:
                    return hub_tok.address, hub_tok.decimals
        return None, net.decimals

    def build_mappings(
        self,
        cex_networks: Sequence[RawCEXCurrencyNetwork],
        cg_coins: Sequence[RawCoinGeckoCoin],
        lifi_tokens: Sequence[RawLifiToken],
        cg_exchange_tickers: Sequence[RawCoinGeckoExchangeTicker] = (),
    ) -> list[VenueAssetMapping]:
        """Join CEX wallet networks, CoinGecko platforms/tickers, and LI.FI tokens by contract."""
        contract_to_cg: dict[tuple[str, str], RawCoinGeckoCoin] = {}
        cg_coin_by_id: dict[str, RawCoinGeckoCoin] = {}
        cg_contracts_by_id: dict[str, list[tuple[str, str]]] = defaultdict(list)

        for coin in cg_coins:
            cg_coin_by_id[coin.id] = coin
            for platform_key, raw_addr in coin.platforms.items():
                if not raw_addr or not raw_addr.strip():
                    continue
                chain_id = self.chain_registry.normalize_chain(platform_key)
                if chain_id is None:
                    continue
                norm_addr = normalize_contract_address(chain_id, raw_addr)
                contract_to_cg.setdefault((chain_id, norm_addr), coin)
                if (chain_id, norm_addr) not in cg_contracts_by_id[coin.id]:
                    cg_contracts_by_id[coin.id].append((chain_id, norm_addr))

        lifi_by_contract: dict[tuple[str, str], RawLifiToken] = {}
        for tok in lifi_tokens:
            chain_id = self.chain_registry.normalize_chain(tok.chain_id) or tok.chain_id
            if not self._is_chain_enabled(chain_id):
                continue
            norm_addr = normalize_contract_address(chain_id, tok.address)
            lifi_by_contract[(chain_id, norm_addr)] = tok

        mappings: list[VenueAssetMapping] = []
        verified_cex_coins: set[tuple[str, str]] = set()
        cex_seen: set[tuple[str, str, str, str]] = set()
        cex_contract_records: list[VenueAssetMapping] = []
        wallet_backfill_by_key: dict[tuple[str, str, str], RawCEXCurrencyNetwork] = {}

        for net in cex_networks:
            norm_chain = self.chain_registry.normalize_chain(
                net.chain_id
            ) or self.chain_registry.normalize_chain(net.raw_network)
            if not self._is_chain_enabled(norm_chain):
                continue
            assert norm_chain is not None
            key = (net.venue_name, net.currency_code.strip().upper(), norm_chain)
            resolved_addr, _ = self._resolve_cex_contract_and_decimals(net, norm_chain)
            if resolved_addr is None:
                wallet_backfill_by_key.setdefault(key, net)
            else:
                wallet_backfill_by_key[key] = net

        # 1. Verified CEX network entries with explicit contract addresses (or native gas hub)
        for net in cex_networks:
            chain_id = self.chain_registry.normalize_chain(
                net.chain_id
            ) or self.chain_registry.normalize_chain(net.raw_network)
            if not self._is_chain_enabled(chain_id):
                continue
            assert chain_id is not None

            resolved_addr, resolved_decimals = self._resolve_cex_contract_and_decimals(
                net, chain_id
            )
            if resolved_addr is None:
                continue

            norm_addr = normalize_contract_address(chain_id, resolved_addr)

            # LI.FI publishes decimals read from the chain itself. A CEX wallet listing that
            # carries an explicit contract but no decimals field falls back to a chain default
            # (Solana 9, Tron 6), which is wrong for e.g. tokenized equities whose SPL mint has
            # 8 decimals. Prefer the chain-read value whenever the contract matches.
            lifi_tok = lifi_by_contract.get((chain_id, norm_addr))
            if lifi_tok is not None:
                resolved_decimals = lifi_tok.decimals

            canonical_id, coingecko_id, underlying_symbol = self._resolve_canonical_identity(
                chain_id, norm_addr, contract_to_cg, lifi_by_contract
            )
            venue_symbol = net.currency_code.strip().upper()
            base_symbol, unit_multiplier = self._resolve_symbol_and_multiplier(
                venue_symbol, underlying_symbol
            )
            mult_float = float(unit_multiplier)

            dedup_key = (net.venue_name, venue_symbol, chain_id, norm_addr)
            if dedup_key in cex_seen:
                continue
            cex_seen.add(dedup_key)

            mapping = VenueAssetMapping(
                canonical_id=canonical_id,
                venue_type="CEX",
                venue_name=net.venue_name,
                venue_symbol=venue_symbol,
                base_symbol=base_symbol,
                unit_multiplier=unit_multiplier,
                chain_id=chain_id,
                contract_address=norm_addr,
                decimals=resolved_decimals,
                deposit_enabled=net.deposit_enabled,
                withdraw_enabled=net.withdraw_enabled,
                withdraw_fee_tokens=float(net.withdraw_fee) * mult_float,
                min_withdraw_tokens=float(net.min_withdraw) * mult_float,
                wallet_status_verified=net.wallet_status_verified,
                coingecko_id=coingecko_id,
            )
            mappings.append(mapping)
            cex_contract_records.append(mapping)
            if coingecko_id is not None:
                verified_cex_coins.add((net.venue_name, coingecko_id))

        # 2. Unauthenticated / missing-contract CEX fallback via CoinGecko exchange tickers
        fallback_seen: set[tuple[str, str, str, str]] = set()
        for ticker in cg_exchange_tickers:
            if (ticker.venue_name, ticker.coin_id) in verified_cex_coins:
                continue
            cg_coin = cg_coin_by_id.get(ticker.coin_id)
            if cg_coin is None:
                continue

            venue_symbol = ticker.base.strip().upper()
            underlying_symbol = cg_coin.symbol.strip().upper() or None
            base_symbol, unit_multiplier = self._resolve_symbol_and_multiplier(
                venue_symbol, underlying_symbol
            )

            for chain_id, norm_addr in cg_contracts_by_id.get(ticker.coin_id, ()):
                if not self._is_chain_enabled(chain_id):
                    continue
                fb_key = (ticker.venue_name, ticker.coin_id, chain_id, norm_addr)
                if fb_key in fallback_seen:
                    continue
                if (ticker.venue_name, venue_symbol, chain_id, norm_addr) in cex_seen:
                    continue
                fallback_seen.add(fb_key)

                lifi_tok = lifi_by_contract.get((chain_id, norm_addr))
                backfill = wallet_backfill_by_key.get(
                    (ticker.venue_name, venue_symbol, chain_id)
                ) or wallet_backfill_by_key.get((ticker.venue_name, base_symbol, chain_id))
                if (
                    backfill is not None
                    and backfill.contract_suffix
                    and not norm_addr.lower().endswith(backfill.contract_suffix.lower())
                ):
                    continue
                if lifi_tok is not None:
                    decimals = lifi_tok.decimals
                elif backfill is not None:
                    decimals = backfill.decimals
                elif chain_id.startswith("solana:"):
                    decimals = 9
                elif chain_id.startswith("tron:"):
                    decimals = 6
                else:
                    decimals = 18

                mult_float = float(unit_multiplier)
                mapping = VenueAssetMapping(
                    canonical_id=ticker.coin_id,
                    venue_type="CEX",
                    venue_name=ticker.venue_name,
                    venue_symbol=venue_symbol,
                    base_symbol=base_symbol,
                    unit_multiplier=unit_multiplier,
                    chain_id=chain_id,
                    contract_address=norm_addr,
                    decimals=decimals,
                    deposit_enabled=backfill.deposit_enabled if backfill is not None else True,
                    withdraw_enabled=backfill.withdraw_enabled if backfill is not None else True,
                    withdraw_fee_tokens=(
                        float(backfill.withdraw_fee) * mult_float
                        if backfill is not None
                        else 0.0
                    ),
                    min_withdraw_tokens=(
                        float(backfill.min_withdraw) * mult_float
                        if backfill is not None
                        else 0.0
                    ),
                    wallet_status_verified=backfill is not None,
                    coingecko_id=ticker.coin_id,
                )
                mappings.append(mapping)
                cex_contract_records.append(mapping)

        # 3. Verified DEX / on-chain token universe from LI.FI and CEX-referenced contracts
        dex_seen: set[tuple[str, str]] = set()
        for (chain_id, norm_addr), tok in lifi_by_contract.items():
            if (chain_id, norm_addr) in dex_seen:
                continue
            dex_seen.add((chain_id, norm_addr))
            canonical_id, coingecko_id, underlying_symbol = self._resolve_canonical_identity(
                chain_id, norm_addr, contract_to_cg, lifi_by_contract
            )
            symbol = tok.symbol.strip().upper() or (underlying_symbol or canonical_id)
            mappings.append(
                VenueAssetMapping(
                    canonical_id=canonical_id,
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=symbol,
                    base_symbol=symbol,
                    unit_multiplier=Decimal("1"),
                    chain_id=chain_id,
                    contract_address=norm_addr,
                    decimals=tok.decimals,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee_tokens=0.0,
                    min_withdraw_tokens=0.0,
                    wallet_status_verified=True,
                    coingecko_id=coingecko_id,
                )
            )

        for cex_mapping in cex_contract_records:
            key = (cex_mapping.chain_id, cex_mapping.contract_address)
            if key in dex_seen:
                continue
            dex_seen.add(key)
            mappings.append(
                VenueAssetMapping(
                    canonical_id=cex_mapping.canonical_id,
                    venue_type="DEX",
                    venue_name="onchain",
                    venue_symbol=cex_mapping.base_symbol,
                    base_symbol=cex_mapping.base_symbol,
                    unit_multiplier=Decimal("1"),
                    chain_id=cex_mapping.chain_id,
                    contract_address=cex_mapping.contract_address,
                    decimals=cex_mapping.decimals,
                    deposit_enabled=True,
                    withdraw_enabled=True,
                    withdraw_fee_tokens=0.0,
                    min_withdraw_tokens=0.0,
                    wallet_status_verified=True,
                    coingecko_id=cex_mapping.coingecko_id,
                )
            )

        for chain_info in self.chain_registry.chains.values():
            if not self._is_chain_enabled(chain_info.chain_id):
                continue
            for hub_tok in chain_info.hub_tokens.values():
                norm_addr = normalize_contract_address(chain_info.chain_id, hub_tok.address)
                key = (chain_info.chain_id, norm_addr)
                if key in dex_seen:
                    continue
                dex_seen.add(key)
                canonical_id, coingecko_id, underlying_symbol = self._resolve_canonical_identity(
                    chain_info.chain_id, norm_addr, contract_to_cg, lifi_by_contract
                )
                symbol = hub_tok.symbol.strip().upper() or (underlying_symbol or canonical_id)
                mappings.append(
                    VenueAssetMapping(
                        canonical_id=canonical_id,
                        venue_type="DEX",
                        venue_name="onchain",
                        venue_symbol=symbol,
                        base_symbol=symbol,
                        unit_multiplier=Decimal("1"),
                        chain_id=chain_info.chain_id,
                        contract_address=norm_addr,
                        decimals=hub_tok.decimals,
                        deposit_enabled=True,
                        withdraw_enabled=True,
                        withdraw_fee_tokens=0.0,
                        min_withdraw_tokens=0.0,
                        wallet_status_verified=True,
                        coingecko_id=coingecko_id,
                    )
                )

        return mappings


def save_mapping_parquet(
    mappings: Sequence[VenueAssetMapping],
    path: Path,
) -> pl.DataFrame:
    """Persist VenueAssetMapping records atomically to Parquet with Decimal-safe multiplier."""
    rows = [
        {
            "canonical_id": m.canonical_id,
            "venue_type": m.venue_type,
            "venue_name": m.venue_name,
            "venue_symbol": m.venue_symbol,
            "base_symbol": m.base_symbol,
            "unit_multiplier": str(m.unit_multiplier),
            "chain_id": m.chain_id,
            "contract_address": m.contract_address,
            "decimals": m.decimals,
            "deposit_enabled": m.deposit_enabled,
            "withdraw_enabled": m.withdraw_enabled,
            "withdraw_fee_tokens": m.withdraw_fee_tokens,
            "min_withdraw_tokens": m.min_withdraw_tokens,
            "wallet_status_verified": m.wallet_status_verified,
            "coingecko_id": m.coingecko_id,
        }
        for m in mappings
    ]
    df = pl.DataFrame(rows, schema=_MAPPING_PARQUET_SCHEMA)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp")
    df.write_parquet(tmp_path)
    os.replace(tmp_path, path)
    return df


def load_mapping_parquet(path: Path) -> list[VenueAssetMapping]:
    """Load VenueAssetMapping records from Parquet, restoring Decimal unit_multiplier."""
    df = pl.read_parquet(path)
    results: list[VenueAssetMapping] = []
    for row in df.iter_rows(named=True):
        results.append(
            VenueAssetMapping(
                canonical_id=row["canonical_id"],
                venue_type=row["venue_type"],
                venue_name=row["venue_name"],
                venue_symbol=row["venue_symbol"],
                base_symbol=row["base_symbol"],
                unit_multiplier=Decimal(str(row["unit_multiplier"])),
                chain_id=row["chain_id"],
                contract_address=row["contract_address"],
                decimals=int(row["decimals"]),
                deposit_enabled=bool(row["deposit_enabled"]),
                withdraw_enabled=bool(row["withdraw_enabled"]),
                withdraw_fee_tokens=float(row["withdraw_fee_tokens"]),
                min_withdraw_tokens=float(row["min_withdraw_tokens"]),
                wallet_status_verified=bool(row["wallet_status_verified"]),
                coingecko_id=row["coingecko_id"],
            )
        )
    return results
