"""Stage 2 contract security and tax collector using GoPlus EVM and Solana APIs."""

from __future__ import annotations

from typing import Any

import httpx

from arb_monitor.collectors.base import AbstractBaseCollector
from arb_monitor.models.alert import SecurityReport


def _parse_bool(val: Any) -> bool:
    if isinstance(val, dict):
        val = val.get("status", val.get("value"))
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        return val.strip().lower() in {"1", "true", "yes"}
    return False


def _parse_float(val: Any) -> float:
    if val is None or val == "":
        return 0.0
    try:
        return max(0.0, float(val))
    except (TypeError, ValueError):
        return 0.0


def _parse_solana_transfer_fee(raw: Any) -> float:
    if raw is None or raw == "":
        return 0.0
    if not isinstance(raw, dict):
        return _parse_float(raw)
    for key in (
        "current_fee_rate",
        "transfer_fee_rate",
        "fee_rate",
        "rate",
        "transfer_fee",
        "scheduled_fee_rate",
    ):
        if key in raw and raw[key] not in (None, ""):
            return _parse_float(raw[key])
    for bps_key in ("fee_basis_points", "basis_points", "bps"):
        if bps_key in raw and raw[bps_key] not in (None, ""):
            return _parse_float(raw[bps_key]) / 10_000.0
    return 0.0


class GoPlusSecurityCollector(AbstractBaseCollector):
    """Queries GoPlus EVM and Solana Token Security APIs into SecurityReport."""

    def __init__(
        self,
        base_url: str = "https://api.gopluslabs.io",
        *,
        rate_limit_rps: float = 5.0,
        timeout_s: float = 10.0,
        max_retries: int = 2,
        proxy: str | None = None,
        failure_threshold: int = 3,
        recovery_timeout_s: float = 60.0,
        retry_wait_min_s: float = 0.2,
        retry_wait_max_s: float = 1.5,
        max_combined_tax_threshold: float = 0.15,
        client: httpx.AsyncClient | None = None,
        owns_client: bool | None = None,
    ) -> None:
        super().__init__(
            name="goplus",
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
        self.max_combined_tax_threshold = max_combined_tax_threshold

    async def fetch_security_report(
        self,
        chain_id: str,
        goplus_chain_id: str,
        contract_address: str,
    ) -> SecurityReport | None:
        """Fetch token security report for an EVM or Solana token contract."""
        is_solana = chain_id == "solana:mainnet" or goplus_chain_id.strip().lower() == "solana"
        is_tron = chain_id.startswith("tron:") or goplus_chain_id.strip().lower() == "tron"
        if is_solana:
            url = f"{self.base_url}/api/v1/solana/token_security"
            lookup_addr = contract_address.strip()
        elif is_tron:
            url = f"{self.base_url}/api/v1/token_security/{goplus_chain_id.strip()}"
            lookup_addr = contract_address.strip()
        else:
            url = f"{self.base_url}/api/v1/token_security/{goplus_chain_id.strip()}"
            lookup_addr = contract_address.strip().lower()

        payload = await self._get_json(
            "fetch_security_report",
            url,
            params={"contract_addresses": lookup_addr},
        )
        if not isinstance(payload, dict):
            return None
        result = payload.get("result")
        if not isinstance(result, dict):
            return None

        entry = (
            result.get(lookup_addr)
            or result.get(contract_address.strip())
            or result.get(contract_address.strip().lower())
        )
        if not isinstance(entry, dict):
            return None

        buy_tax = _parse_float(entry.get("buy_tax"))
        sell_tax = _parse_float(entry.get("sell_tax"))
        transfer_tax = _parse_float(entry.get("transfer_tax"))
        transfer_fee = _parse_solana_transfer_fee(entry.get("transfer_fee"))

        is_honeypot = _parse_bool(entry.get("is_honeypot"))
        transfer_pausable = _parse_bool(entry.get("transfer_pausable")) or _parse_bool(
            entry.get("non_transferable")
        )
        is_mintable = _parse_bool(
            entry["is_mintable"] if "is_mintable" in entry else entry.get("mintable")
        )
        can_take_back_ownership = _parse_bool(entry.get("can_take_back_ownership"))
        is_blacklisted = _parse_bool(entry.get("is_blacklisted"))

        return SecurityReport(
            chain_id=chain_id,
            contract_address=contract_address.strip(),
            buy_tax=buy_tax,
            sell_tax=sell_tax,
            transfer_tax=transfer_tax,
            transfer_fee=transfer_fee,
            is_honeypot=is_honeypot,
            transfer_pausable=transfer_pausable,
            is_mintable=is_mintable,
            can_take_back_ownership=can_take_back_ownership,
            is_blacklisted=is_blacklisted,
            max_combined_tax_threshold=self.max_combined_tax_threshold,
        )
