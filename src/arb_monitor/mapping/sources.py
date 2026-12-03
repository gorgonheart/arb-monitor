"""Stage 0 raw data source models, CCXT currency parser, and async HTTP fetchers."""

from collections.abc import Sequence
import asyncio
from typing import Any

import httpx
import structlog
from pydantic import BaseModel, Field, field_validator

from arb_monitor.mapping.chain_normalizer import ChainRegistry, normalize_contract_address

_CONTRACT_KEYS = (
    "contractAddress",
    "contractAddr",
    "ctAddr",
    "contract",
    "address",
    "tokenAddress",
    "token_address",
)


class RawCEXCurrencyNetwork(BaseModel):
    """Normalized per-network currency metadata extracted from CCXT fetch_currencies."""

    venue_name: str
    currency_code: str
    raw_network: str
    chain_id: str
    contract_address: str | None = None
    contract_suffix: str | None = None
    decimals: int = 18
    deposit_enabled: bool = True
    withdraw_enabled: bool = True
    withdraw_fee: float = 0.0
    min_withdraw: float = 0.0
    wallet_status_verified: bool = True


class RawCoinGeckoCoin(BaseModel):
    """Raw CoinGecko /coins/list?include_platform=true record."""

    id: str
    symbol: str
    name: str
    platforms: dict[str, str] = Field(default_factory=dict)

    @field_validator("platforms", mode="before")
    @classmethod
    def _clean_platforms(cls, value: Any) -> dict[str, str]:
        if not isinstance(value, dict):
            return {}
        return {
            str(k).strip(): str(v).strip()
            for k, v in value.items()
            if k and str(k).strip() and isinstance(v, str) and v.strip()
        }


class RawCoinGeckoExchangeTicker(BaseModel):
    """Raw CoinGecko /exchanges/{id}/tickers mapping from venue ticker to coin_id."""

    venue_name: str
    base: str
    target: str
    coin_id: str


class RawLifiToken(BaseModel):
    """Verified on-chain token metadata returned by LI.FI /v1/tokens."""

    chain_id: str
    address: str
    symbol: str
    decimals: int = 18
    name: str = ""
    coin_key: str | None = None


def _is_full_contract_address(chain_id: str, address: str) -> bool:
    """Reject truncated suffixes such as OKX 6-char ctAddr so CoinGecko/LI.FI backfill stays intact."""
    cleaned = address.strip()
    if chain_id.startswith("eip155:"):
        if len(cleaned) != 42 or not cleaned.lower().startswith("0x"):
            return False
        try:
            int(cleaned[2:], 16)
            return True
        except ValueError:
            return False
    if chain_id.startswith("tron:"):
        return cleaned.startswith("T") and len(cleaned) == 34
    if chain_id.startswith("solana:"):
        return 32 <= len(cleaned) <= 44
    return len(cleaned) >= 20


def _extract_contract_address(
    chain_id: str, net_info: dict[str, Any], info: dict[str, Any]
) -> str | None:
    for container in (net_info, info):
        for key in _CONTRACT_KEYS:
            raw = container.get(key)
            if isinstance(raw, str) and raw.strip():
                normalized = normalize_contract_address(chain_id, raw)
                if _is_full_contract_address(chain_id, normalized):
                    return normalized
    return None


def _extract_contract_suffix(
    chain_id: str, net_info: dict[str, Any], info: dict[str, Any]
) -> str | None:
    """Capture truncated contract suffixes (e.g. OKX 6-char ctAddr) for CoinGecko fallback verification."""
    for container in (net_info, info):
        for key in _CONTRACT_KEYS:
            raw = container.get(key)
            if isinstance(raw, str):
                cleaned = raw.strip()
                if cleaned and not _is_full_contract_address(chain_id, cleaned) and 4 <= len(cleaned) < 20:
                    return cleaned
    return None


def _default_decimals_for_chain(chain_id: str) -> int:
    if chain_id.startswith("solana:"):
        return 9
    if chain_id.startswith("tron:"):
        return 6
    return 18


def _extract_decimals(
    net_info: dict[str, Any], info: dict[str, Any], chain_id: str = ""
) -> int:
    for candidate in (net_info.get("decimals"), info.get("decimals")):
        if isinstance(candidate, int) and not isinstance(candidate, bool) and candidate >= 0:
            return candidate
        if isinstance(candidate, str) and candidate.strip().isdigit():
            return int(candidate.strip())

    precision = net_info.get("precision")
    if isinstance(precision, int) and not isinstance(precision, bool) and 0 <= precision <= 36:
        return precision
    return _default_decimals_for_chain(chain_id)


def _extract_bool_flag(
    net_info: dict[str, Any], entry: dict[str, Any], key: str
) -> bool:
    for candidate in (net_info.get(key), entry.get(key), net_info.get("active")):
        if candidate is not None:
            return bool(candidate)
    return True


def _extract_float(candidates: Sequence[Any], default: float = 0.0) -> float:
    for value in candidates:
        if value is not None and value != "":
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
    return default


def parse_ccxt_currencies(
    venue_name: str,
    currencies_payload: dict[str, Any],
    chain_registry: ChainRegistry,
) -> list[RawCEXCurrencyNetwork]:
    """Parse CCXT fetch_currencies() payload into chain-normalized CEX network records."""
    results: list[RawCEXCurrencyNetwork] = []
    if not isinstance(currencies_payload, dict):
        return results

    for currency_code, entry in currencies_payload.items():
        if not isinstance(entry, dict):
            continue
        networks = entry.get("networks")
        if not isinstance(networks, dict):
            continue

        code = str(entry.get("code") or currency_code).strip().upper()
        entry_withdraw_limits = (entry.get("limits") or {}).get("withdraw") or {}

        for net_key, net_info in networks.items():
            if not isinstance(net_info, dict):
                continue

            raw_network = str(net_info.get("network") or net_info.get("id") or net_key).strip()
            chain_id = chain_registry.normalize_chain(raw_network) or chain_registry.normalize_chain(
                str(net_key)
            )
            if chain_id is None:
                continue

            info = net_info.get("info") if isinstance(net_info.get("info"), dict) else {}
            net_withdraw_limits = (net_info.get("limits") or {}).get("withdraw") or {}

            contract_address = _extract_contract_address(chain_id, net_info, info)
            contract_suffix = (
                None
                if contract_address is not None
                else _extract_contract_suffix(chain_id, net_info, info)
            )
            decimals = _extract_decimals(net_info, info, chain_id)
            deposit_enabled = _extract_bool_flag(net_info, entry, "deposit")
            withdraw_enabled = _extract_bool_flag(net_info, entry, "withdraw")
            withdraw_fee = _extract_float(
                (
                    net_info.get("fee"),
                    entry.get("fee"),
                    info.get("minFee"),
                    info.get("wdFee"),
                    info.get("withdrawFee"),
                )
            )
            min_withdraw = _extract_float(
                (
                    net_withdraw_limits.get("min"),
                    entry_withdraw_limits.get("min"),
                    info.get("minWd"),
                    info.get("withdrawMin"),
                )
            )

            results.append(
                RawCEXCurrencyNetwork(
                    venue_name=venue_name,
                    currency_code=code,
                    raw_network=raw_network,
                    chain_id=chain_id,
                    contract_address=contract_address,
                    contract_suffix=contract_suffix,
                    decimals=decimals,
                    deposit_enabled=deposit_enabled,
                    withdraw_enabled=withdraw_enabled,
                    withdraw_fee=withdraw_fee,
                    min_withdraw=min_withdraw,
                )
            )

    return results


async def _get_with_429_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    max_429_retries: int = 2,
    default_wait_s: float = 1.5,
) -> httpx.Response:
    """Perform a GET request with bounded backoff on HTTP 429 rate-limit responses."""
    for attempt in range(max_429_retries + 1):
        response = await client.get(url, params=params, headers=headers)
        if response.status_code != 429 or attempt >= max_429_retries:
            response.raise_for_status()
            return response
        retry_after_raw = response.headers.get("Retry-After")
        wait_s = default_wait_s * (attempt + 1)
        if retry_after_raw is not None:
            try:
                wait_s = min(5.0, max(0.2, float(retry_after_raw)))
            except ValueError:
                pass
        await asyncio.sleep(wait_s)
    raise RuntimeError("unreachable")


def _coingecko_headers(api_key: str | None) -> dict[str, str] | None:
    if api_key and api_key.strip():
        return {"x-cg-demo-api-key": api_key.strip()}
    return None


async def fetch_coingecko_coins_list(
    client: httpx.AsyncClient,
    base_url: str = "https://api.coingecko.com/api/v3",
    *,
    api_key: str | None = None,
) -> list[RawCoinGeckoCoin]:
    """Fetch CoinGecko's full coin list with per-platform contract addresses."""
    url = f"{base_url.rstrip('/')}/coins/list"
    response = await _get_with_429_retry(
        client,
        url,
        params={"include_platform": "true"},
        headers=_coingecko_headers(api_key),
    )
    payload = response.json()
    if not isinstance(payload, list):
        return []
    return [RawCoinGeckoCoin.model_validate(item) for item in payload]


async def fetch_coingecko_exchange_tickers(
    client: httpx.AsyncClient,
    venue_name: str,
    cg_exchange_id: str,
    base_url: str = "https://api.coingecko.com/api/v3",
    max_pages: int = 10,
    page_delay_s: float = 0.25,
    *,
    api_key: str | None = None,
) -> list[RawCoinGeckoExchangeTicker]:
    """Fetch CoinGecko exchange tickers to resolve unauthenticated CEX coin IDs."""
    url = f"{base_url.rstrip('/')}/exchanges/{cg_exchange_id}/tickers"
    headers = _coingecko_headers(api_key)
    results: list[RawCoinGeckoExchangeTicker] = []
    seen: set[tuple[str, str, str, str]] = set()
    zero_addition_streak = 0

    for page in range(1, max_pages + 1):
        if page > 1 and page_delay_s > 0.0:
            await asyncio.sleep(page_delay_s)
        response = await _get_with_429_retry(
            client, url, params={"page": page}, headers=headers
        )
        payload = response.json()
        tickers = payload.get("tickers") if isinstance(payload, dict) else None
        if not tickers:
            break

        added_on_page = 0
        for ticker in tickers:
            if not isinstance(ticker, dict):
                continue
            base = ticker.get("base")
            target = ticker.get("target")
            coin_id = ticker.get("coin_id")
            if not (base and target and coin_id):
                continue
            key = (venue_name, str(base), str(target), str(coin_id))
            if key in seen:
                continue
            seen.add(key)
            added_on_page += 1
            results.append(
                RawCoinGeckoExchangeTicker(
                    venue_name=venue_name,
                    base=str(base),
                    target=str(target),
                    coin_id=str(coin_id),
                )
            )

        if added_on_page == 0:
            zero_addition_streak += 1
            if zero_addition_streak >= 2:
                break
        else:
            zero_addition_streak = 0

    return results


def _parse_lifi_tokens_payload(
    payload: Any,
    lifi_to_caip2: dict[str, str],
    chain_registry: ChainRegistry,
    enabled_set: set[str],
) -> list[RawLifiToken]:
    """Parse a LI.FI /v1/tokens JSON payload into normalized RawLifiToken rows."""
    tokens_by_chain = payload.get("tokens") if isinstance(payload, dict) else None
    if not isinstance(tokens_by_chain, dict):
        return []

    results: list[RawLifiToken] = []
    for raw_chain_key, token_list in tokens_by_chain.items():
        chain_id = lifi_to_caip2.get(str(raw_chain_key).upper()) or chain_registry.normalize_chain(
            str(raw_chain_key)
        )
        if chain_id is None or (enabled_set and chain_id not in enabled_set):
            continue
        if not isinstance(token_list, list):
            continue

        for tok in token_list:
            if not isinstance(tok, dict):
                continue
            raw_addr = tok.get("address")
            if not isinstance(raw_addr, str) or not raw_addr.strip():
                continue
            norm_addr = normalize_contract_address(chain_id, raw_addr)
            raw_decimals = tok.get("decimals")
            decimals = int(raw_decimals) if raw_decimals is not None else 18
            results.append(
                RawLifiToken(
                    chain_id=chain_id,
                    address=norm_addr,
                    symbol=str(tok.get("symbol") or "").strip(),
                    decimals=decimals,
                    name=str(tok.get("name") or ""),
                    coin_key=tok.get("coinKey"),
                )
            )
    return results


async def fetch_lifi_tokens(
    client: httpx.AsyncClient,
    chain_registry: ChainRegistry,
    enabled_chains: Sequence[str],
    base_url: str = "https://li.quest/v1",
    *,
    per_chain: bool = False,
    per_chain_timeout_s: float | None = None,
) -> list[RawLifiToken]:
    """Fetch verified on-chain tokens from LI.FI /v1/tokens for enabled chains."""
    lifi_to_caip2: dict[str, str] = {}
    chain_params: list[str] = []
    chain_pairs: list[tuple[str, str]] = []
    enabled_set = set(enabled_chains)

    for caip2_id in enabled_chains:
        info = chain_registry.get_chain(caip2_id)
        if info is None:
            continue
        lifi_key = str(info.lifi_chain_id)
        lifi_to_caip2[lifi_key.upper()] = caip2_id
        chain_params.append(lifi_key)
        chain_pairs.append((caip2_id, lifi_key))

    url = f"{base_url.rstrip('/')}/tokens"
    if per_chain and len(chain_pairs) > 1:
        logger = structlog.get_logger().bind(component="mapping_sources")

        async def _fetch_chain(lifi_key: str) -> list[RawLifiToken]:
            coro = client.get(url, params={"chains": lifi_key})
            response = (
                await asyncio.wait_for(coro, timeout=per_chain_timeout_s)
                if per_chain_timeout_s is not None
                else await coro
            )
            response.raise_for_status()
            return _parse_lifi_tokens_payload(
                response.json(),
                lifi_to_caip2,
                chain_registry,
                enabled_set,
            )

        outcomes = await asyncio.gather(
            *(_fetch_chain(lifi_key) for _, lifi_key in chain_pairs),
            return_exceptions=True,
        )
        merged: list[RawLifiToken] = []
        success_count = 0
        first_exc: BaseException | None = None
        for (caip2_id, lifi_key), outcome in zip(chain_pairs, outcomes, strict=True):
            if isinstance(outcome, BaseException):
                if first_exc is None:
                    first_exc = outcome
                logger.warning(
                    "stage0_lifi_chain_failed",
                    chain_id=caip2_id,
                    lifi_chain_id=lifi_key,
                    error=str(outcome),
                )
            else:
                success_count += 1
                merged.extend(outcome)
        if success_count == 0 and first_exc is not None:
            raise first_exc
        return merged

    params = {"chains": ",".join(chain_params)} if chain_params else {}
    coro = client.get(url, params=params)
    response = (
        await asyncio.wait_for(coro, timeout=per_chain_timeout_s)
        if (per_chain and per_chain_timeout_s is not None)
        else await coro
    )
    response.raise_for_status()
    return _parse_lifi_tokens_payload(
        response.json(),
        lifi_to_caip2,
        chain_registry,
        enabled_set,
    )
