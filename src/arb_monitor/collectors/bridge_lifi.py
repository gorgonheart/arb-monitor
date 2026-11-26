"""Stage 2 cross-chain bridge quote ladder collector using LI.FI /v1/quote."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

import httpx

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.models.asset import ChainInfo
from arb_monitor.models.market import BridgeQuoteLadder, BridgeQuoteTier


class LifiBridgeCollector(AbstractBaseCollector):
    """Queries LI.FI /v1/quote across anchor token amounts into BridgeQuoteLadder."""

    def __init__(
        self,
        base_url: str = "https://li.quest/v1",
        *,
        api_key: str | None = None,
        from_address: str = "0x000000000000000000000000000000000000dEaD",
        rate_limit_rps: float = 4.0,
        timeout_s: float = 10.0,
        max_retries: int = 2,
        proxy: str | None = None,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        retry_wait_min_s: float = 0.2,
        retry_wait_max_s: float = 1.5,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(
            name="lifi_bridge",
            rate_limit_rps=rate_limit_rps,
            timeout_s=timeout_s,
            max_retries=max_retries,
            proxy=proxy,
            failure_threshold=failure_threshold,
            recovery_timeout_s=recovery_timeout_s,
            retry_wait_min_s=retry_wait_min_s,
            retry_wait_max_s=retry_wait_max_s,
            client=client,
        )
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.from_address = from_address

    async def _fetch_single_tier(
        self,
        *,
        from_chain_lifi_id: int | str,
        to_chain_lifi_id: int | str,
        from_token: str,
        to_token: str,
        from_decimals: int,
        to_decimals: int,
        amount_in_tokens: float,
        from_address: str,
        to_address: str | None,
    ) -> BridgeQuoteTier | None:
        from_amount_raw = int(round(amount_in_tokens * (10**from_decimals)))
        if from_amount_raw <= 0:
            return None

        params: dict[str, str] = {
            "fromChain": str(from_chain_lifi_id),
            "toChain": str(to_chain_lifi_id),
            "fromToken": from_token,
            "toToken": to_token,
            "fromAmount": str(from_amount_raw),
            "fromAddress": from_address,
        }
        if to_address:
            params["toAddress"] = to_address

        headers = {"x-lifi-api-key": self.api_key} if self.api_key else None
        payload = await self._get_json(
            "fetch_bridge_quote",
            f"{self.base_url}/quote",
            params=params,
            headers=headers,
        )
        if not isinstance(payload, dict):
            return None

        estimate = payload.get("estimate")
        if not isinstance(estimate, dict):
            return None

        try:
            to_amount_raw = int(str(estimate["toAmount"]))
        except (KeyError, TypeError, ValueError):
            return None
        if to_amount_raw < 0:
            return None

        bridge_fee_usd = sum(
            float(cost.get("amountUSD") or 0.0) for cost in (estimate.get("feeCosts") or [])
        )
        gas_cost_usd = sum(
            float(cost.get("amountUSD") or 0.0) for cost in (estimate.get("gasCosts") or [])
        )
        estimated_seconds = int(estimate.get("executionDuration") or 120)

        return BridgeQuoteTier(
            amount_in_tokens=amount_in_tokens,
            to_amount_tokens=to_amount_raw / (10**to_decimals),
            bridge_fee_usd=bridge_fee_usd,
            gas_cost_usd=gas_cost_usd,
            estimated_seconds=estimated_seconds,
        )

    async def fetch_bridge_ladder(
        self,
        from_chain: ChainInfo | int | str,
        to_chain: ChainInfo | int | str,
        from_token: str,
        to_token: str,
        from_decimals: int,
        to_decimals: int,
        anchor_token_amounts: Sequence[float],
        *,
        from_chain_id: str | None = None,
        to_chain_id: str | None = None,
        from_address: str | None = None,
        to_address: str | None = None,
    ) -> BridgeQuoteLadder | None:
        """Fetch cross-chain bridge quotes across anchor token sizes into BridgeQuoteLadder."""
        if isinstance(from_chain, ChainInfo):
            caip2_from = from_chain.chain_id
            lifi_from: int | str = from_chain.lifi_chain_id
        else:
            lifi_from = from_chain
            caip2_from = from_chain_id or str(from_chain)

        if isinstance(to_chain, ChainInfo):
            caip2_to = to_chain.chain_id
            lifi_to: int | str = to_chain.lifi_chain_id
        else:
            lifi_to = to_chain
            caip2_to = to_chain_id or str(to_chain)

        valid_amounts = [float(a) for a in anchor_token_amounts if a > 0.0]
        if not valid_amounts:
            return None

        results = await asyncio.gather(
            *[
                self._fetch_single_tier(
                    from_chain_lifi_id=lifi_from,
                    to_chain_lifi_id=lifi_to,
                    from_token=from_token,
                    to_token=to_token,
                    from_decimals=from_decimals,
                    to_decimals=to_decimals,
                    amount_in_tokens=amt,
                    from_address=from_address or self.from_address,
                    to_address=to_address,
                )
                for amt in valid_amounts
            ]
        )

        tiers = [tier for tier in results if tier is not None]
        if not tiers:
            return None

        tiers.sort(key=lambda tier: tier.amount_in_tokens)
        return BridgeQuoteLadder(
            from_chain_id=caip2_from,
            to_chain_id=caip2_to,
            tiers=tiers,
        )
