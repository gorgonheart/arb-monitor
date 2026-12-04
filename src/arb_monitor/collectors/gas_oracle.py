"""TTL-cached per-chain dynamic GasOracle with non-throwing ChainRegistry fallbacks."""

from __future__ import annotations

import asyncio
import statistics
import time
from collections.abc import Callable, Mapping, Sequence

import httpx
import structlog
from pydantic import BaseModel

from arb_monitor.collectors.base import _get_shared_ssl_context
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.market import CoarseQuote

DEFAULT_EVM_SWAP_GAS_UNITS = 180_000
DEFAULT_EVM_TRANSFER_GAS_UNITS = 65_000
DEFAULT_SOLANA_BASE_LAMPORTS = 5_000
DEFAULT_SOLANA_SWAP_COMPUTE_UNITS = 200_000
DEFAULT_SOLANA_TRANSFER_COMPUTE_UNITS = 50_000
DEFAULT_SOLANA_FALLBACK_MICRO_LAMPORTS = 10_000

DEFAULT_PUBLIC_RPC_URLS: dict[str, str] = {
    "eip155:1": "https://ethereum-rpc.publicnode.com",
    "eip155:56": "https://bsc-rpc.publicnode.com",
    "eip155:42161": "https://arbitrum-one-rpc.publicnode.com",
    "eip155:8453": "https://base-rpc.publicnode.com",
    "eip155:999": "https://rpc.hyperliquid.xyz/evm",
    "solana:mainnet": "https://api.mainnet-beta.solana.com",
}

_WRAPPED_TO_NATIVE: dict[str, str] = {
    "WETH": "ETH",
    "WBNB": "BNB",
    "WSOL": "SOL",
    "WTRX": "TRX",
    "WHYPE": "HYPE",
}


class ChainGasEstimate(BaseModel):
    """Per-chain swap/transfer gas and CEX withdraw fallback costs in USD."""

    chain_id: str
    swap_gas_usd: float
    transfer_gas_usd: float
    withdraw_fallback_usd: float
    gas_price_gwei: float | None = None
    is_fallback: bool = True
    fetched_at: float = 0.0


def extract_native_prices_from_quotes(
    quotes: Sequence[CoarseQuote],
    chain_registry: ChainRegistry,
) -> dict[str, float]:
    """Extract live USD prices for native gas symbols (ETH/BNB/SOL/TRX/HYPE) from Stage 1 quotes."""
    needed: set[str] = set()
    for info in chain_registry.chains.values():
        if info.native_gas_symbol:
            needed.add(info.native_gas_symbol.strip().upper())

    best_cex: dict[str, tuple[float, float]] = {}
    best_dex: dict[str, tuple[float, float]] = {}

    for q in quotes:
        if q.price_usd <= 0.0:
            continue
        raw_sym = q.symbol.strip().upper()
        norm_sym = _WRAPPED_TO_NATIVE.get(raw_sym, raw_sym)
        if needed and norm_sym not in needed:
            continue
        vol = max(0.0, float(q.volume_24h_usd))
        bucket = best_cex if q.venue_type == "CEX" else best_dex
        prev = bucket.get(norm_sym)
        if prev is None or vol > prev[0]:
            bucket[norm_sym] = (vol, float(q.price_usd))

    prices: dict[str, float] = {}
    for sym, (_, price) in best_dex.items():
        prices[sym] = price
    for sym, (_, price) in best_cex.items():
        prices[sym] = price
    return prices


class GasOracle:
    """Read-only TTL-cached gas oracle with strict ChainRegistry fallback."""

    def __init__(
        self,
        chain_registry: ChainRegistry,
        *,
        ttl_s: float = 60.0,
        rpc_urls: Mapping[str, str] | None = None,
        timeout_s: float = 4.0,
        proxy: str | None = None,
        client: httpx.AsyncClient | None = None,
        owns_client: bool | None = None,
        clock: Callable[[], float] | None = None,
        enable_live_rpc: bool = True,
        swap_gas_units: int = DEFAULT_EVM_SWAP_GAS_UNITS,
        transfer_gas_units: int = DEFAULT_EVM_TRANSFER_GAS_UNITS,
    ) -> None:
        self.chain_registry = chain_registry
        self.ttl_s = max(0.0, float(ttl_s))
        self.rpc_urls: dict[str, str] = dict(DEFAULT_PUBLIC_RPC_URLS)
        if rpc_urls:
            self.rpc_urls.update(rpc_urls)
        self.timeout_s = max(0.5, float(timeout_s))
        self.proxy = proxy
        self._client = client
        self._owns_client = owns_client if owns_client is not None else (client is None)
        self._clock = clock or time.monotonic
        self.enable_live_rpc = bool(enable_live_rpc)
        self.swap_gas_units = int(swap_gas_units)
        self.transfer_gas_units = int(transfer_gas_units)
        self._cache: dict[str, ChainGasEstimate] = {}
        self._logger = structlog.get_logger().bind(component="gas_oracle")

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self.timeout_s,
                proxy=self.proxy,
                trust_env=False,
                verify=_get_shared_ssl_context(),
            )
            self._owns_client = True
        return self._client

    def _fallback_estimate(self, chain_id: str, now_s: float) -> ChainGasEstimate:
        info = self.chain_registry.get_chain(chain_id)
        if info is None:
            return ChainGasEstimate(
                chain_id=chain_id,
                swap_gas_usd=0.25,
                transfer_gas_usd=0.10,
                withdraw_fallback_usd=1.0,
                is_fallback=True,
                fetched_at=now_s,
            )
        return ChainGasEstimate(
            chain_id=chain_id,
            swap_gas_usd=float(info.default_swap_gas_usd),
            transfer_gas_usd=float(info.default_transfer_gas_usd),
            withdraw_fallback_usd=float(info.default_withdraw_fee_usd),
            is_fallback=True,
            fetched_at=now_s,
        )

    async def _fetch_evm_estimate(
        self,
        chain_id: str,
        rpc_url: str,
        native_price_usd: float,
        withdraw_fallback_usd: float,
        now_s: float,
    ) -> ChainGasEstimate | None:
        client = self._get_client()
        resp = await client.post(
            rpc_url,
            json={"jsonrpc": "2.0", "id": 1, "method": "eth_gasPrice", "params": []},
        )
        resp.raise_for_status()
        payload = resp.json()
        raw_hex = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(raw_hex, str) or not raw_hex.strip():
            return None
        gas_price_wei = int(raw_hex, 16)
        if gas_price_wei <= 0:
            return None
        gas_price_eth = gas_price_wei / 1e18
        swap_usd = round(max(0.001, gas_price_eth * self.swap_gas_units * native_price_usd), 6)
        transfer_usd = round(
            max(0.0005, gas_price_eth * self.transfer_gas_units * native_price_usd), 6
        )
        return ChainGasEstimate(
            chain_id=chain_id,
            swap_gas_usd=swap_usd,
            transfer_gas_usd=transfer_usd,
            withdraw_fallback_usd=withdraw_fallback_usd,
            gas_price_gwei=round(gas_price_wei / 1e9, 6),
            is_fallback=False,
            fetched_at=now_s,
        )

    async def _fetch_solana_estimate(
        self,
        chain_id: str,
        rpc_url: str,
        native_price_usd: float,
        withdraw_fallback_usd: float,
        now_s: float,
    ) -> ChainGasEstimate | None:
        client = self._get_client()
        resp = await client.post(
            rpc_url,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getRecentPrioritizationFees",
                "params": [[]],
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        rows = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            return None
        fees = [
            int(item["prioritizationFee"])
            for item in rows
            if isinstance(item, dict) and int(item.get("prioritizationFee", 0) or 0) > 0
        ]
        micro_lamports = (
            float(statistics.median(fees)) if fees else float(DEFAULT_SOLANA_FALLBACK_MICRO_LAMPORTS)
        )
        swap_lamports = DEFAULT_SOLANA_BASE_LAMPORTS + (
            DEFAULT_SOLANA_SWAP_COMPUTE_UNITS * micro_lamports / 1e6
        )
        transfer_lamports = DEFAULT_SOLANA_BASE_LAMPORTS + (
            DEFAULT_SOLANA_TRANSFER_COMPUTE_UNITS * micro_lamports / 1e6
        )
        swap_usd = round(max(0.001, (swap_lamports / 1e9) * native_price_usd), 6)
        transfer_usd = round(max(0.0005, (transfer_lamports / 1e9) * native_price_usd), 6)
        return ChainGasEstimate(
            chain_id=chain_id,
            swap_gas_usd=swap_usd,
            transfer_gas_usd=transfer_usd,
            withdraw_fallback_usd=withdraw_fallback_usd,
            is_fallback=False,
            fetched_at=now_s,
        )

    async def _refresh_one(
        self,
        chain_id: str,
        native_prices_usd: Mapping[str, float],
        now_s: float,
    ) -> ChainGasEstimate:
        cached = self._cache.get(chain_id)
        if cached is not None and (now_s - cached.fetched_at) < self.ttl_s:
            return cached

        fallback = self._fallback_estimate(chain_id, now_s)
        if not self.enable_live_rpc:
            self._cache[chain_id] = fallback
            return fallback

        info = self.chain_registry.get_chain(chain_id)
        rpc_url = self.rpc_urls.get(chain_id)
        native_sym = (info.native_gas_symbol or "").strip().upper() if info is not None else ""
        native_price = float(native_prices_usd.get(native_sym, 0.0) or 0.0)
        if info is None or not rpc_url or native_price <= 0.0:
            self._cache[chain_id] = fallback
            return fallback

        try:
            live: ChainGasEstimate | None = None
            if chain_id.startswith("eip155:"):
                live = await self._fetch_evm_estimate(
                    chain_id,
                    rpc_url,
                    native_price,
                    fallback.withdraw_fallback_usd,
                    now_s,
                )
            elif chain_id == "solana:mainnet":
                live = await self._fetch_solana_estimate(
                    chain_id,
                    rpc_url,
                    native_price,
                    fallback.withdraw_fallback_usd,
                    now_s,
                )
            estimate = live if live is not None else fallback
        except Exception as exc:
            self._logger.debug("gas_oracle_rpc_fallback", chain_id=chain_id, error=str(exc))
            estimate = fallback

        self._cache[chain_id] = estimate
        return estimate

    async def refresh(
        self,
        chain_ids: Sequence[str],
        native_prices_usd: Mapping[str, float],
    ) -> dict[str, ChainGasEstimate]:
        """Refresh expired per-chain gas estimates concurrently; never raises."""
        now_s = float(self._clock())
        unique_ids = list(dict.fromkeys(cid for cid in chain_ids if cid))
        if not unique_ids:
            return {}
        results = await asyncio.gather(
            *(self._refresh_one(cid, native_prices_usd, now_s) for cid in unique_ids),
            return_exceptions=True,
        )
        out: dict[str, ChainGasEstimate] = {}
        for cid, item in zip(unique_ids, results, strict=False):
            if isinstance(item, ChainGasEstimate):
                out[cid] = item
            else:
                fb = self._fallback_estimate(cid, now_s)
                self._cache[cid] = fb
                out[cid] = fb
        return out

    def get_estimate(self, chain_id: str) -> ChainGasEstimate:
        """Return cached gas estimate or immediate ChainRegistry fallback."""
        cached = self._cache.get(chain_id)
        if cached is not None:
            return cached
        return self._fallback_estimate(chain_id, float(self._clock()))

    def get_swap_gas_usd(self, chain_id: str) -> float:
        """Return current swap gas cost in USD for chain_id."""
        return self.get_estimate(chain_id).swap_gas_usd

    def get_transfer_gas_usd(self, chain_id: str) -> float:
        """Return current transfer/deposit gas cost in USD for chain_id."""
        return self.get_estimate(chain_id).transfer_gas_usd

    def get_withdraw_fallback_usd(self, chain_id: str) -> float:
        """Return fallback CEX withdrawal fee in USD when wallet metadata is unavailable."""
        return self.get_estimate(chain_id).withdraw_fallback_usd

    async def close(self) -> None:
        """Close owned HTTP client if initialized."""
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None
