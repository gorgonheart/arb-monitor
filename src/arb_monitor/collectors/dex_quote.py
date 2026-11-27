"""Stage 2 DEX aggregator quote ladder collector (Jupiter v6, 0x v2, 1inch v6, LI.FI fallback)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any, Literal

import httpx

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.models.asset import ChainInfo
from arb_monitor.models.market import DexQuoteLadder, DexQuoteTier


def _parse_int_amount(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        parsed = int(str(val))
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


class DexQuoteCollector(AbstractBaseCollector):
    """Fetches multi-tier DEX buy/sell quotes with keyless EVM fallback via LI.FI same-chain."""

    def __init__(
        self,
        *,
        jupiter_base_url: str = "https://quote-api.jup.ag/v6",
        zerox_base_url: str = "https://api.0x.org",
        oneinch_base_url: str = "https://api.1inch.dev",
        lifi_base_url: str = "https://li.quest/v1",
        zerox_api_key: str | None = None,
        oneinch_api_key: str | None = None,
        lifi_api_key: str | None = None,
        taker_address: str = "0x000000000000000000000000000000000000dEaD",
        rate_limit_rps: float = 5.0,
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
            name="dex_quote",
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
        self.jupiter_base_url = jupiter_base_url.rstrip("/")
        self.zerox_base_url = zerox_base_url.rstrip("/")
        self.oneinch_base_url = oneinch_base_url.rstrip("/")
        self.lifi_base_url = lifi_base_url.rstrip("/")
        self.zerox_api_key = zerox_api_key
        self.oneinch_api_key = oneinch_api_key
        self.lifi_api_key = lifi_api_key
        self.taker_address = taker_address

    async def _fetch_single_quote(
        self,
        chain_info: ChainInfo,
        from_token: str,
        to_token: str,
        from_amount_raw: int,
    ) -> tuple[int, float] | None:
        """Return (out_amount_raw, gas_cost_usd) for a single swap size, or None."""
        if from_amount_raw <= 0:
            return None

        if chain_info.chain_id == "solana:mainnet":
            payload = await self._get_json(
                "jupiter_quote",
                f"{self.jupiter_base_url}/quote",
                params={
                    "inputMint": from_token,
                    "outputMint": to_token,
                    "amount": str(from_amount_raw),
                    "slippageBps": 50,
                },
            )
            if not isinstance(payload, dict):
                return None
            out_raw = _parse_int_amount(payload.get("outAmount"))
            if out_raw is None:
                return None
            gas_usd = float(payload.get("prioritizationFeeUsd") or 0.0)
            return out_raw, gas_usd

        evm_chain_id = (
            chain_info.chain_id.split(":", 1)[1]
            if ":" in chain_info.chain_id
            else str(chain_info.lifi_chain_id)
        )

        if self.zerox_api_key:
            payload = await self._get_json(
                "zerox_quote",
                f"{self.zerox_base_url}/swap/allowance-holder/quote",
                params={
                    "chainId": evm_chain_id,
                    "sellToken": from_token,
                    "buyToken": to_token,
                    "sellAmount": str(from_amount_raw),
                    "taker": self.taker_address,
                },
                headers={"0x-api-key": self.zerox_api_key, "0x-version": "v2"},
            )
            if not isinstance(payload, dict):
                return None
            out_raw = _parse_int_amount(payload.get("buyAmount"))
            if out_raw is None:
                return None
            gas_usd = float(payload.get("gasCostUsd") or 0.0)
            return out_raw, gas_usd

        if self.oneinch_api_key:
            payload = await self._get_json(
                "oneinch_quote",
                f"{self.oneinch_base_url}/swap/v6.0/{evm_chain_id}/quote",
                params={
                    "src": from_token,
                    "dst": to_token,
                    "amount": str(from_amount_raw),
                    "includeGas": "true",
                },
                headers={"Authorization": f"Bearer {self.oneinch_api_key}"},
            )
            if not isinstance(payload, dict):
                return None
            out_raw = _parse_int_amount(payload.get("dstAmount") or payload.get("toAmount"))
            if out_raw is None:
                return None
            gas_usd = float(payload.get("gasCostUsd") or 0.0)
            return out_raw, gas_usd

        # Keyless EVM fallback: LI.FI same-chain quote
        headers = {"x-lifi-api-key": self.lifi_api_key} if self.lifi_api_key else None
        payload = await self._get_json(
            "lifi_samechain_quote",
            f"{self.lifi_base_url}/quote",
            params={
                "fromChain": str(chain_info.lifi_chain_id),
                "toChain": str(chain_info.lifi_chain_id),
                "fromToken": from_token,
                "toToken": to_token,
                "fromAmount": str(from_amount_raw),
                "fromAddress": self.taker_address,
            },
            headers=headers,
        )
        if not isinstance(payload, dict):
            return None
        estimate = payload.get("estimate") or {}
        out_raw = _parse_int_amount(estimate.get("toAmount"))
        if out_raw is None:
            return None
        gas_usd = sum(float(g.get("amountUSD") or 0.0) for g in (estimate.get("gasCosts") or []))
        return out_raw, gas_usd

    async def _fetch_ladder(
        self,
        *,
        chain_info: ChainInfo,
        token_address: str,
        side: Literal["BUY", "SELL"],
        from_token: str,
        to_token: str,
        from_decimals: int,
        to_decimals: int,
        anchor_inputs: Sequence[float],
    ) -> DexQuoteLadder | None:
        valid_inputs = [float(x) for x in anchor_inputs if x > 0.0]
        if not valid_inputs:
            return None

        results = await asyncio.gather(
            *[
                self._fetch_single_quote(
                    chain_info=chain_info,
                    from_token=from_token,
                    to_token=to_token,
                    from_amount_raw=int(round(amt * (10**from_decimals))),
                )
                for amt in valid_inputs
            ]
        )

        tiers: list[DexQuoteTier] = []
        for amt_in, res in zip(valid_inputs, results):
            if res is None:
                continue
            out_raw, gas_usd = res
            tiers.append(
                DexQuoteTier(
                    amount_in=amt_in,
                    amount_out=out_raw / (10**to_decimals),
                    gas_cost_usd=gas_usd,
                )
            )

        if not tiers:
            return None
        tiers.sort(key=lambda tier: tier.amount_in)
        return DexQuoteLadder(
            chain_id=chain_info.chain_id,
            token_address=token_address,
            side=side,
            tiers=tiers,
            quote_includes_dex_fee=True,
        )

    async def fetch_pair_ladder(
        self,
        chain_info: ChainInfo,
        *,
        from_token: str,
        from_decimals: int,
        to_token: str,
        to_decimals: int,
        anchor_inputs: Sequence[float],
        side: Literal["BUY", "SELL"] = "BUY",
    ) -> DexQuoteLadder | None:
        """Fetch DEX aggregator quote ladder for any arbitrary from_token -> to_token pair."""
        token_address = to_token if side == "BUY" else from_token
        return await self._fetch_ladder(
            chain_info=chain_info,
            token_address=token_address,
            side=side,
            from_token=from_token,
            to_token=to_token,
            from_decimals=from_decimals,
            to_decimals=to_decimals,
            anchor_inputs=anchor_inputs,
        )

    async def fetch_buy_ladder(
        self,
        chain_info: ChainInfo,
        token_address: str,
        token_decimals: int,
        anchor_sizes_usd: Sequence[float] = (100.0, 500.0, 5000.0),
    ) -> DexQuoteLadder | None:
        """Fetch DEX aggregator buy ladder (USD quote token -> target token)."""
        return await self.fetch_pair_ladder(
            chain_info,
            from_token=chain_info.quote_token.address,
            from_decimals=chain_info.quote_token.decimals,
            to_token=token_address,
            to_decimals=token_decimals,
            anchor_inputs=anchor_sizes_usd,
            side="BUY",
        )

    async def fetch_sell_ladder(
        self,
        chain_info: ChainInfo,
        token_address: str,
        token_decimals: int,
        anchor_token_amounts: Sequence[float],
    ) -> DexQuoteLadder | None:
        """Fetch DEX aggregator sell ladder (target token -> USD quote token)."""
        return await self.fetch_pair_ladder(
            chain_info,
            from_token=token_address,
            from_decimals=token_decimals,
            to_token=chain_info.quote_token.address,
            to_decimals=chain_info.quote_token.decimals,
            anchor_inputs=anchor_token_amounts,
            side="SELL",
        )
