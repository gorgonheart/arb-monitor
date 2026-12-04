"""Asset, chain, and cross-venue mapping domain models."""

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field


class QuoteTokenInfo(BaseModel):
    """Canonical USD-pegged quote token for a blockchain."""

    symbol: str
    address: str
    decimals: int


class ChainInfo(BaseModel):
    """Canonical CAIP-2 chain metadata and vendor identifier mappings."""

    chain_id: str
    name: str
    aliases: list[str]
    dexscreener_id: str
    geckoterminal_id: str
    goplus_chain_id: str
    lifi_chain_id: int | str
    quote_token: QuoteTokenInfo
    hub_tokens: dict[str, QuoteTokenInfo] = Field(default_factory=dict)
    estimated_withdraw_s: int = 60
    estimated_deposit_s: int = 90
    estimated_swap_s: int = 10
    mev_public_mempool: bool = False
    native_gas_symbol: str | None = None
    default_swap_gas_usd: float = 0.25
    default_transfer_gas_usd: float = 0.10
    default_withdraw_fee_usd: float = 1.0


class VenueAssetMapping(BaseModel):
    """Verified link between a venue-specific trading asset and a canonical on-chain token."""

    canonical_id: str
    venue_type: Literal["CEX", "DEX"]
    venue_name: str
    venue_symbol: str
    base_symbol: str
    unit_multiplier: Decimal = Decimal("1")
    chain_id: str
    contract_address: str
    decimals: int = 18
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    withdraw_fee_tokens: float = 0.0
    min_withdraw_tokens: float = 0.0
    wallet_status_verified: bool = True
    coingecko_id: str | None = None


class CanonicalAsset(BaseModel):
    """Canonical asset identity keyed across chains by contract addresses."""

    canonical_id: str
    symbol: str
    coingecko_id: str | None = None
    contracts: dict[str, str] = Field(default_factory=dict)
