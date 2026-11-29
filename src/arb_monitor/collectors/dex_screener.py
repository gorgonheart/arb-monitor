"""Stage 1 batch DEX pool quote collector using DexScreener /tokens/v1."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

import httpx

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.mapping.chain_normalizer import normalize_contract_address
from arb_monitor.models.asset import ChainInfo, VenueAssetMapping
from arb_monitor.models.market import CoarseQuote


def _to_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


class DexScreenerCollector(AbstractBaseCollector):
    """Batched Stage 1 DEX pool quote collector querying DexScreener in 30-token chunks."""

    def __init__(
        self,
        base_url: str = "https://api.dexscreener.com",
        *,
        rate_limit_rps: float = 4.0,
        timeout_s: float = 10.0,
        max_retries: int = 2,
        proxy: str | None = None,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        retry_wait_min_s: float = 0.2,
        retry_wait_max_s: float = 1.5,
        client: httpx.AsyncClient | None = None,
        owns_client: bool | None = None,
    ) -> None:
        super().__init__(
            name="dexscreener",
            rate_limit_rps=rate_limit_rps,
            timeout_s=timeout_s,
            max_retries=max_retries,
            proxy=proxy,
            failure_threshold=failure_threshold,
            recovery_timeout_s=recovery_timeout_s,
            retry_wait_min_s=retry_wait_min_s,
            retry_wait_max_s=retry_wait_max_s,
            client=client,
            owns_client=owns_client,
        )
        self.base_url = base_url.rstrip("/")
        self.last_failed_chains: set[str] = set()

    async def fetch_pool_quotes(
        self,
        chain_info: ChainInfo,
        token_mappings: Sequence[VenueAssetMapping],
        now_ts: datetime | None = None,
        chunk_size: int = 30,
        max_concurrent_chunks: int = 8,
    ) -> list[CoarseQuote]:
        """Batch fetch DEX pool snapshots for mapped tokens on a single chain."""
        addr_to_mappings: dict[str, list[VenueAssetMapping]] = {}
        ordered_addrs: list[str] = []

        for mapping in token_mappings:
            if mapping.chain_id != chain_info.chain_id:
                continue
            raw_addr = mapping.contract_address.strip()
            if not raw_addr:
                continue
            norm_addr = normalize_contract_address(chain_info.chain_id, raw_addr)
            if norm_addr not in addr_to_mappings:
                addr_to_mappings[norm_addr] = []
                ordered_addrs.append(norm_addr)
            addr_to_mappings[norm_addr].append(mapping)

        if not ordered_addrs:
            return []

        effective_chunk = max(1, min(30, chunk_size))
        chunks = [
            ordered_addrs[i : i + effective_chunk]
            for i in range(0, len(ordered_addrs), effective_chunk)
        ]

        ts = now_ts or datetime.now(timezone.utc)
        # A discovery pass fans out one request per 30-token chunk (hundreds of chunks). Firing
        # them all at once saturates the httpx connection pool, so one slow proxy window turns
        # into a PoolTimeout storm that trips the breaker and silences DEX data for hours
        # (2026-11-28 02:14-06:01: 228 cycles, 2343 PoolTimeouts, zero DEX quotes). Bounding the
        # fan-out turns a stall into a slower cycle instead of a total outage.
        semaphore = asyncio.Semaphore(max(1, max_concurrent_chunks))

        async def _fetch_chunk(chunk: list[str]) -> Any:
            async with semaphore:
                return await self._get_json(
                    "fetch_pool_quotes",
                    f"{self.base_url}/tokens/v1/{chain_info.dexscreener_id}/{','.join(chunk)}",
                    partition_key=chain_info.chain_id,
                )

        payloads = await asyncio.gather(*[_fetch_chunk(chunk) for chunk in chunks])
        if chunks and all(p is None for p in payloads):
            self.last_failed_chains.add(chain_info.chain_id)
        else:
            self.last_failed_chains.discard(chain_info.chain_id)

        quotes: list[CoarseQuote] = []
        for payload in payloads:
            if payload is None:
                continue
            pairs = payload if isinstance(payload, list) else payload.get("pairs") if isinstance(payload, dict) else None
            if not isinstance(pairs, list):
                continue

            for pair in pairs:
                if not isinstance(pair, dict):
                    continue
                try:
                    raw_chain = pair.get("chainId")
                    if raw_chain and str(raw_chain).strip().lower() != chain_info.dexscreener_id.lower():
                        continue
                    dex_id = str(pair.get("dexId") or "").strip()
                    pair_addr = str(pair.get("pairAddress") or "").strip()
                    base_token = pair.get("baseToken") or {}
                    raw_base_addr = str(base_token.get("address") or "").strip()
                    price_usd = _to_float(pair.get("priceUsd"))
                    if not dex_id or not pair_addr or not raw_base_addr or price_usd is None or price_usd <= 0.0:
                        continue

                    norm_base = normalize_contract_address(chain_info.chain_id, raw_base_addr)
                    matched_mappings = addr_to_mappings.get(norm_base)
                    if not matched_mappings:
                        continue

                    liq = pair.get("liquidity") or {}
                    vol = pair.get("volume") or {}
                    liquidity_usd = _to_float(liq.get("usd")) or 0.0
                    volume_24h_usd = _to_float(vol.get("h24")) or 0.0
                    vol_m5 = _to_float(vol.get("m5"))
                    vol_h1 = _to_float(vol.get("h1"))
                    if vol_m5 is not None:
                        vol_15m_usd = vol_m5 * 3.0
                    elif vol_h1 is not None:
                        vol_15m_usd = vol_h1 / 4.0
                    else:
                        vol_15m_usd = 0.0

                    symbol = str(base_token.get("symbol") or matched_mappings[0].base_symbol).strip()
                    seen_canonical: set[str] = set()
                    for mapping in matched_mappings:
                        if mapping.canonical_id in seen_canonical:
                            continue
                        seen_canonical.add(mapping.canonical_id)
                        quotes.append(
                            CoarseQuote(
                                ts=ts,
                                canonical_id=mapping.canonical_id,
                                symbol=symbol,
                                venue_type="DEX",
                                venue_name=dex_id,
                                venue_key=f"{dex_id}:{chain_info.chain_id}",
                                chain_id=chain_info.chain_id,
                                pool_or_pair=pair_addr,
                                price_usd=price_usd,
                                volume_24h_usd=volume_24h_usd,
                                vol_15m_usd=vol_15m_usd,
                                liquidity_usd=liquidity_usd,
                            )
                        )
                except (TypeError, ValueError, KeyError):
                    continue

        return quotes
