"""Stage 2 DEX aggregator quote ladder collector (Jupiter, KyberSwap, SunSwap V2, 0x, 1inch, LI.FI)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from typing import Any, Literal

import httpx

from arb_monitor.collectors.base import (
    AbstractBaseCollector,
    FetchFailureReason,
    merge_failure_reasons,
)
from arb_monitor.mapping.chain_normalizer import (
    normalize_contract_address,
    tron_base58_to_evm_hex,
)
from arb_monitor.models.asset import ChainInfo
from arb_monitor.models.market import DexQuoteLadder, DexQuoteTier

KYBERSWAP_SLUGS: dict[str, str] = {
    "eip155:1": "ethereum",
    "eip155:56": "bsc",
    "eip155:42161": "arbitrum",
    "eip155:8453": "base",
}
SUNSWAP_V2_ROUTER = "TKzxdSv2FZKQrEqkKVgp5DcwEXBEKMg2Ax"
TRON_WTRX = "TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR"
DEFAULT_JUPITER_BASE_URL = "https://lite-api.jup.ag/swap/v1"
DEFAULT_JUPITER_TOKENS_BASE = "https://lite-api.jup.ag/tokens/v2"
# KyberSwap applies a stricter anonymous rate-limit bucket when no client id is sent.
KYBERSWAP_CLIENT_ID = "arb-monitor"


def _jupiter_tokens_base(swap_base_url: str) -> str:
    """Derive Jupiter's token-metadata base from the configured swap base."""
    base = (swap_base_url or "").rstrip("/")
    if base.endswith("/swap/v1"):
        return base[: -len("/swap/v1")] + "/tokens/v2"
    return DEFAULT_JUPITER_TOKENS_BASE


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
        jupiter_base_url: str = DEFAULT_JUPITER_BASE_URL,
        kyberswap_base_url: str = "https://aggregator-api.kyberswap.com",
        trongrid_base_url: str = "https://api.trongrid.io",
        zerox_base_url: str = "https://api.0x.org",
        oneinch_base_url: str = "https://api.1inch.dev",
        lifi_base_url: str = "https://li.quest/v1",
        zerox_api_key: str | None = None,
        zerox_taker_address: str | None = None,
        enable_zerox: bool = False,
        oneinch_api_key: str | None = None,
        lifi_api_key: str | None = None,
        trongrid_api_key: str | None = None,
        enable_kyberswap: bool = False,
        kyberswap_disabled_chains: Sequence[str] = (),
        taker_address: str = "0x000000000000000000000000000000000000dEaD",
        rate_limit_rps: float = 5.0,
        timeout_s: float = 10.0,
        max_retries: int = 2,
        proxy: str | None = None,
        provider_proxies: dict[str, str | None] | None = None,
        provider_rate_limits: dict[str, float] | None = None,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        retry_wait_min_s: float = 0.2,
        retry_wait_max_s: float = 1.5,
        client: httpx.AsyncClient | None = None,
        owns_client: bool | None = None,
        max_connections: int = 200,
        max_keepalive_connections: int = 40,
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
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            provider_rate_limits=provider_rate_limits,
        )
        self.jupiter_base_url = jupiter_base_url.rstrip("/")
        self.jupiter_tokens_base = _jupiter_tokens_base(self.jupiter_base_url)
        self.kyberswap_base_url = kyberswap_base_url.rstrip("/")
        self.trongrid_base_url = trongrid_base_url.rstrip("/")
        self.zerox_base_url = zerox_base_url.rstrip("/")
        self.oneinch_base_url = oneinch_base_url.rstrip("/")
        self.lifi_base_url = lifi_base_url.rstrip("/")
        self.zerox_api_key = zerox_api_key
        self.enable_zerox = enable_zerox
        self.oneinch_api_key = oneinch_api_key
        self.lifi_api_key = lifi_api_key
        self.trongrid_api_key = trongrid_api_key
        self.enable_kyberswap = enable_kyberswap
        self.kyberswap_disabled_chains: frozenset[str] = frozenset(
            c.strip() for c in kyberswap_disabled_chains if c and c.strip()
        )
        self.zerox_taker_address: str | None = (
            zerox_taker_address.strip()
            if (zerox_taker_address and zerox_taker_address.strip())
            else None
        )
        self.taker_address = (self.zerox_taker_address or taker_address).strip()
        self.provider_proxies: dict[str, str | None] = {
            k.strip().lower(): (v.strip() if isinstance(v, str) and v.strip() else None)
            for k, v in (provider_proxies or {}).items()
            if k and k.strip()
        }
        self._clients_by_proxy: dict[str | None, httpx.AsyncClient] = {}
        self._verified_decimals: dict[tuple[str, str], int] = {}
        # Mints already probed for authoritative decimals (successful or not), so a 404/outage
        # costs one request per mint per process instead of one per cycle.
        self._decimals_probed: set[tuple[str, str]] = set()
        self._decimals_inflight: dict[tuple[str, str], asyncio.Task[int | None]] = {}

    def get_verified_decimals(self, chain_id: str, contract: str) -> int | None:
        """Return authoritative token decimals cached from aggregator quote responses."""
        if not chain_id or not contract:
            return None
        norm = normalize_contract_address(chain_id, contract)
        return self._verified_decimals.get((chain_id, norm))

    def _record_verified_decimals(self, chain_id: str, contract: str, decimals: Any) -> None:
        if not chain_id or not contract:
            return
        if isinstance(decimals, int) and not isinstance(decimals, bool) and 0 <= decimals <= 36:
            norm = normalize_contract_address(chain_id, contract)
            self._verified_decimals[(chain_id, norm)] = decimals

    async def _fetch_solana_mint_decimals(self, mint: str) -> int | None:
        """Read authoritative SPL decimals from Jupiter's token search (best effort).

        /tokens/v2/search is the live metadata surface; /tokens/v1/token/{mint} answers 404 for
        every mint, so it cannot be used.
        """
        try:
            payload, reason = await self._get_json_with_reason(
                "jupiter_token_metadata",
                f"{self.jupiter_tokens_base}/search",
                params={"query": mint},
                partition_key="jupiter:tokens:solana:mainnet",
                client_factory=lambda: self._ensure_client_for_provider("jupiter"),
                has_proxy=bool(self.proxy_for_provider("jupiter")),
            )
        except Exception:  # metadata must never break quoting
            return None
        if reason is not None or not isinstance(payload, list):
            return None
        for item in payload:
            if not isinstance(item, dict) or str(item.get("id") or "") != mint:
                continue
            decimals = item.get("decimals")
            if isinstance(decimals, int) and not isinstance(decimals, bool) and 0 <= decimals <= 36:
                return decimals
        return None

    async def _prefetch_verified_decimals(self, chain_id: str, *mints: str) -> None:
        """Populate authoritative decimals for chains whose quote response omits them.

        Jupiter's /quote returns only outAmount, so Solana ladders previously fell back to the
        asset-mapping decimals. A mapping that disagrees with the SPL mint (e.g. 9 vs 8) skews
        amount_out by 10**delta, which is how 10x phantom paper PnL happens.
        """
        if not str(chain_id).startswith("solana:"):
            return
        pending: list[tuple[tuple[str, str], asyncio.Task[int | None]]] = []
        for mint in mints:
            if not mint:
                continue
            key = (chain_id, normalize_contract_address(chain_id, mint))
            if key in self._verified_decimals or key in self._decimals_probed:
                continue
            task = self._decimals_inflight.get(key)
            if task is None:
                task = asyncio.create_task(self._fetch_solana_mint_decimals(mint))
                self._decimals_inflight[key] = task
            pending.append((key, task))
        for key, task in pending:
            decimals = await task
            if self._decimals_inflight.get(key) is task:
                self._decimals_inflight.pop(key, None)
                self._decimals_probed.add(key)
            if decimals is not None:
                self._verified_decimals[key] = decimals

    def proxy_for_provider(self, provider: str) -> str | None:
        """Return effective proxy URL (or None for direct) assigned to a quote provider."""
        key = provider.strip().lower()
        if key in self.provider_proxies:
            return self.provider_proxies[key]
        return self.proxy

    async def _ensure_client_for_provider(self, provider: str) -> httpx.AsyncClient:
        """Return an AsyncClient pooled by the provider's assigned egress URL."""
        if self._client is not None:
            return self._client
        proxy_url = self.proxy_for_provider(provider)
        client = self._clients_by_proxy.get(proxy_url)
        if client is None:
            client = self.create_httpx_client(proxy_override=proxy_url)
            self._clients_by_proxy[proxy_url] = client
        return client

    async def close(self) -> None:
        """Close all pooled egress AsyncClients and any fallback owned client."""
        clients = list(self._clients_by_proxy.values())
        self._clients_by_proxy.clear()
        for client in clients:
            await client.aclose()
        await super().close()

    async def _query_sunswap_v2_path_with_reason(
        self,
        path: Sequence[str],
        from_amount_raw: int,
    ) -> tuple[int | None, FetchFailureReason | None]:
        """Query TronGrid triggerconstantcontract for SunSwap V2 Router getAmountsOut."""
        path_hex: list[str] = []
        for addr in path:
            evm_hex = tron_base58_to_evm_hex(addr)
            if evm_hex is None:
                return None, "no_route"
            path_hex.append(evm_hex)

        parameter = (
            f"{from_amount_raw:064x}{64:064x}{len(path_hex):064x}"
            + "".join(h.rjust(64, "0") for h in path_hex)
        )
        headers = (
            {"TRON-PRO-API-KEY": self.trongrid_api_key.strip()}
            if (self.trongrid_api_key and self.trongrid_api_key.strip())
            else None
        )
        payload, reason = await self._post_json_with_reason(
            "sunswap_v2_quote",
            f"{self.trongrid_base_url}/wallet/triggerconstantcontract",
            json_body={
                "owner_address": TRON_WTRX,
                "contract_address": SUNSWAP_V2_ROUTER,
                "function_selector": "getAmountsOut(uint256,address[])",
                "parameter": parameter,
                "visible": True,
            },
            headers=headers,
            partition_key="trongrid:tron:mainnet",
            client_factory=lambda: self._ensure_client_for_provider("trongrid"),
            has_proxy=bool(self.proxy_for_provider("trongrid")),
        )
        if reason is not None:
            return None, reason
        if not isinstance(payload, dict):
            return None, "no_route"
        result_meta = payload.get("result")
        if not isinstance(result_meta, dict) or result_meta.get("result") is not True:
            return None, "no_route"
        const_res = payload.get("constant_result")
        if not isinstance(const_res, list) or not const_res:
            return None, "no_route"
        hex_res = str(const_res[0]).strip()
        if hex_res.lower().startswith("0x"):
            hex_res = hex_res[2:]
        if len(hex_res) < 128:
            return None, "parse"
        try:
            arr_len = int(hex_res[64:128], 16)
            if arr_len < 2 or len(hex_res) < (2 + arr_len) * 64:
                return None, "parse"
            out_raw = int(hex_res[(1 + arr_len) * 64 : (2 + arr_len) * 64], 16)
        except ValueError:
            return None, "parse"
        return (out_raw, None) if out_raw > 0 else (None, "no_route")

    async def _query_sunswap_v2_path(
        self,
        path: Sequence[str],
        from_amount_raw: int,
    ) -> int | None:
        out_raw, _ = await self._query_sunswap_v2_path_with_reason(path, from_amount_raw)
        return out_raw

    async def _fetch_single_quote_with_reason(
        self,
        chain_info: ChainInfo,
        from_token: str,
        to_token: str,
        from_amount_raw: int,
    ) -> tuple[tuple[int, float] | None, FetchFailureReason | None]:
        """Return ((out_amount_raw, gas_cost_usd), None) or (None, FetchFailureReason)."""
        if from_amount_raw <= 0:
            return None, "no_route"

        if chain_info.chain_id == "solana:mainnet":
            payload, reason = await self._get_json_with_reason(
                "jupiter_quote",
                f"{self.jupiter_base_url}/quote",
                params={
                    "inputMint": from_token,
                    "outputMint": to_token,
                    "amount": str(from_amount_raw),
                    "slippageBps": 50,
                },
                partition_key="jupiter:solana:mainnet",
                client_factory=lambda: self._ensure_client_for_provider("jupiter"),
                has_proxy=bool(self.proxy_for_provider("jupiter")),
            )
            if reason is not None:
                return None, reason
            if not isinstance(payload, dict):
                return None, "no_route"
            out_raw = _parse_int_amount(payload.get("outAmount"))
            if out_raw is None:
                return None, "no_route"
            gas_usd = float(payload.get("prioritizationFeeUsd") or 0.0)
            return (out_raw, gas_usd), None

        if chain_info.chain_id == "tron:mainnet":
            candidate_paths: list[list[str]] = [[from_token, to_token]]
            if from_token != TRON_WTRX and to_token != TRON_WTRX:
                candidate_paths.append([from_token, TRON_WTRX, to_token])
            path_results = await asyncio.gather(
                *(self._query_sunswap_v2_path_with_reason(p, from_amount_raw) for p in candidate_paths)
            )
            valid_outs = [o for o, _ in path_results if o is not None and o > 0]
            if valid_outs:
                return (max(valid_outs), 0.50), None
            return None, merge_failure_reasons([r for _, r in path_results]) or "no_route"

        evm_chain_id = (
            chain_info.chain_id.split(":", 1)[1]
            if ":" in chain_info.chain_id
            else str(chain_info.lifi_chain_id)
        )
        reasons: list[FetchFailureReason | None] = []

        if self.enable_zerox and self.zerox_api_key:
            zx_params: dict[str, str] = {
                "chainId": evm_chain_id,
                "sellToken": from_token,
                "buyToken": to_token,
                "sellAmount": str(from_amount_raw),
            }
            if self.zerox_taker_address:
                zx_params["taker"] = self.zerox_taker_address
            payload, reason = await self._get_json_with_reason(
                "zerox_quote",
                f"{self.zerox_base_url}/swap/allowance-holder/price",
                params=zx_params,
                headers={"0x-api-key": self.zerox_api_key, "0x-version": "v2"},
                partition_key=f"zerox:{chain_info.chain_id}",
                client_factory=lambda: self._ensure_client_for_provider("zerox"),
                has_proxy=bool(self.proxy_for_provider("zerox")),
            )
            if reason is not None:
                reasons.append(reason)
            elif isinstance(payload, dict) and payload.get("liquidityAvailable") is not False:
                out_raw = _parse_int_amount(payload.get("buyAmount"))
                if out_raw is not None:
                    gas_usd = float(payload.get("gasCostUsd") or 0.0)
                    return (out_raw, gas_usd), None
                reasons.append("no_route")
            else:
                reasons.append("no_route")

        if self.oneinch_api_key:
            payload, reason = await self._get_json_with_reason(
                "oneinch_quote",
                f"{self.oneinch_base_url}/swap/v6.0/{evm_chain_id}/quote",
                params={
                    "src": from_token,
                    "dst": to_token,
                    "amount": str(from_amount_raw),
                    "includeGas": "true",
                },
                headers={"Authorization": f"Bearer {self.oneinch_api_key}"},
                partition_key=f"oneinch:{chain_info.chain_id}",
                client_factory=lambda: self._ensure_client_for_provider("oneinch"),
                has_proxy=bool(self.proxy_for_provider("oneinch")),
            )
            if reason is not None:
                reasons.append(reason)
            elif isinstance(payload, dict):
                out_raw = _parse_int_amount(payload.get("dstAmount") or payload.get("toAmount"))
                if out_raw is not None:
                    gas_usd = float(payload.get("gasCostUsd") or 0.0)
                    return (out_raw, gas_usd), None
                reasons.append("no_route")
            else:
                reasons.append("no_route")

        if (
            self.enable_kyberswap
            and chain_info.chain_id in KYBERSWAP_SLUGS
            and chain_info.chain_id not in self.kyberswap_disabled_chains
        ):
            slug = KYBERSWAP_SLUGS[chain_info.chain_id]
            payload, reason = await self._get_json_with_reason(
                "kyberswap_quote",
                f"{self.kyberswap_base_url}/{slug}/api/v1/routes",
                params={
                    "tokenIn": from_token,
                    "tokenOut": to_token,
                    "amountIn": str(from_amount_raw),
                },
                headers={"x-client-id": KYBERSWAP_CLIENT_ID},
                partition_key=f"kyberswap:{chain_info.chain_id}",
                client_factory=lambda: self._ensure_client_for_provider("kyberswap"),
                has_proxy=bool(self.proxy_for_provider("kyberswap")),
            )
            if reason is not None:
                reasons.append(reason)
            elif isinstance(payload, dict):
                data = payload.get("data") or {}
                summary = data.get("routeSummary") if isinstance(data, dict) else None
                if isinstance(summary, dict):
                    out_raw = _parse_int_amount(summary.get("amountOut"))
                    if out_raw is not None:
                        gas_usd = float(summary.get("gasUsd") or 0.25)
                        return (out_raw, gas_usd), None
                reasons.append("no_route")
            else:
                reasons.append("no_route")

        # Keyless EVM fallback: LI.FI same-chain quote
        headers = {"x-lifi-api-key": self.lifi_api_key} if self.lifi_api_key else None
        payload, reason = await self._get_json_with_reason(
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
            partition_key=f"lifi:{chain_info.chain_id}",
            client_factory=lambda: self._ensure_client_for_provider("lifi"),
            has_proxy=bool(self.proxy_for_provider("lifi")),
        )
        if reason is not None:
            reasons.append(reason)
            return None, merge_failure_reasons(reasons) or "no_route"
        if not isinstance(payload, dict):
            reasons.append("no_route")
            return None, merge_failure_reasons(reasons) or "no_route"
        action = payload.get("action")
        if isinstance(action, dict):
            from_tok_meta = action.get("fromToken")
            if isinstance(from_tok_meta, dict):
                self._record_verified_decimals(
                    chain_info.chain_id,
                    str(from_tok_meta.get("address") or from_token),
                    from_tok_meta.get("decimals"),
                )
            to_tok_meta = action.get("toToken")
            if isinstance(to_tok_meta, dict):
                self._record_verified_decimals(
                    chain_info.chain_id,
                    str(to_tok_meta.get("address") or to_token),
                    to_tok_meta.get("decimals"),
                )
        estimate = payload.get("estimate") or {}
        out_raw = _parse_int_amount(estimate.get("toAmount"))
        if out_raw is None:
            reasons.append("no_route")
            return None, merge_failure_reasons(reasons) or "no_route"
        gas_usd = sum(float(g.get("amountUSD") or 0.0) for g in (estimate.get("gasCosts") or []))
        return (out_raw, gas_usd), None

    async def _fetch_single_quote(
        self,
        chain_info: ChainInfo,
        from_token: str,
        to_token: str,
        from_amount_raw: int,
    ) -> tuple[int, float] | None:
        """Return (out_amount_raw, gas_cost_usd) for a single swap size, or None."""
        res, _ = await self._fetch_single_quote_with_reason(
            chain_info, from_token, to_token, from_amount_raw
        )
        return res

    async def _fetch_ladder_with_reason(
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
    ) -> tuple[DexQuoteLadder | None, FetchFailureReason | None]:
        valid_inputs = [float(x) for x in anchor_inputs if x > 0.0]
        if not valid_inputs:
            return None, "no_route"

        # Resolve authoritative decimals before scaling inputs, otherwise Solana quotes get
        # divided by the (possibly wrong) asset-mapping value.
        await self._prefetch_verified_decimals(chain_info.chain_id, from_token, to_token)

        eff_from_decimals = self.get_verified_decimals(chain_info.chain_id, from_token)
        if eff_from_decimals is None:
            eff_from_decimals = from_decimals

        results = await asyncio.gather(
            *[
                self._fetch_single_quote_with_reason(
                    chain_info=chain_info,
                    from_token=from_token,
                    to_token=to_token,
                    from_amount_raw=int(round(amt * (10**eff_from_decimals))),
                )
                for amt in valid_inputs
            ]
        )

        # Single bounded re-quote if aggregator returned authoritative fromToken.decimals differing from caller.
        discovered_from_decimals = self.get_verified_decimals(chain_info.chain_id, from_token)
        if discovered_from_decimals is not None and discovered_from_decimals != eff_from_decimals:
            eff_from_decimals = discovered_from_decimals
            results = await asyncio.gather(
                *[
                    self._fetch_single_quote_with_reason(
                        chain_info=chain_info,
                        from_token=from_token,
                        to_token=to_token,
                        from_amount_raw=int(round(amt * (10**eff_from_decimals))),
                    )
                    for amt in valid_inputs
                ]
            )

        eff_to_decimals = self.get_verified_decimals(chain_info.chain_id, to_token)
        if eff_to_decimals is None:
            eff_to_decimals = to_decimals

        tiers: list[DexQuoteTier] = []
        reasons: list[FetchFailureReason | None] = []
        for amt_in, (res, reason) in zip(valid_inputs, results):
            if res is None:
                reasons.append(reason)
                continue
            out_raw, gas_usd = res
            tiers.append(
                DexQuoteTier(
                    amount_in=amt_in,
                    amount_out=out_raw / (10**eff_to_decimals),
                    gas_cost_usd=gas_usd,
                )
            )

        if not tiers:
            return None, merge_failure_reasons(reasons) or "no_route"
        tiers.sort(key=lambda tier: tier.amount_in)
        return (
            DexQuoteLadder(
                chain_id=chain_info.chain_id,
                token_address=token_address,
                side=side,
                tiers=tiers,
                quote_includes_dex_fee=True,
                resolved_from_decimals=eff_from_decimals,
                resolved_to_decimals=eff_to_decimals,
            ),
            None,
        )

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
        ladder, _ = await self._fetch_ladder_with_reason(
            chain_info=chain_info,
            token_address=token_address,
            side=side,
            from_token=from_token,
            to_token=to_token,
            from_decimals=from_decimals,
            to_decimals=to_decimals,
            anchor_inputs=anchor_inputs,
        )
        return ladder

    async def fetch_pair_ladder_with_reason(
        self,
        chain_info: ChainInfo,
        *,
        from_token: str,
        from_decimals: int,
        to_token: str,
        to_decimals: int,
        anchor_inputs: Sequence[float],
        side: Literal["BUY", "SELL"] = "BUY",
    ) -> tuple[DexQuoteLadder | None, FetchFailureReason | None]:
        """Fetch DEX aggregator quote ladder and return (ladder, failure_reason)."""
        token_address = to_token if side == "BUY" else from_token
        return await self._fetch_ladder_with_reason(
            chain_info=chain_info,
            token_address=token_address,
            side=side,
            from_token=from_token,
            to_token=to_token,
            from_decimals=from_decimals,
            to_decimals=to_decimals,
            anchor_inputs=anchor_inputs,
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
        ladder, _ = await self.fetch_pair_ladder_with_reason(
            chain_info,
            from_token=from_token,
            from_decimals=from_decimals,
            to_token=to_token,
            to_decimals=to_decimals,
            anchor_inputs=anchor_inputs,
            side=side,
        )
        return ladder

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
