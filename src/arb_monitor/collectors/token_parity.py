"""On-demand on-chain token parity & multiplier collector (Solana Token-2022 + EVM ERC-4626)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any, Literal

import httpx
import structlog
from pydantic import BaseModel, Field

from arb_monitor.collectors.gas_oracle import DEFAULT_PUBLIC_RPC_URLS
from arb_monitor.mapping.chain_normalizer import normalize_contract_address

TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
SPL_TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
# ERC-4626 convertToAssets(uint256) selector + 1e18 (0x0de0b6b3a7640000)
_ERC4626_CONVERT_TO_ASSETS_1E18 = (
    "0x07a2d13a" + f"{10**18:064x}"
)

TokenStandard = Literal["SPL", "SPL-Token-2022", "ERC-20", "ERC-4626", "UNKNOWN"]
VenueUnitBasis = Literal["SHARE_EQUIVALENT", "RAW_TOKEN", "UNKNOWN"]

_SHARE_EQUIVALENT_VENUES = frozenset({"okx", "kraken"})
_TOKENIZED_STOCK_HINTS = ("tokenized-stock", "xstock", "xstocks")


class TokenParitySnapshot(BaseModel):
    """On-chain scaling multiplier and Token-2022 / ERC-4626 parity metadata."""

    chain_id: str
    contract_address: str
    token_standard: TokenStandard = "UNKNOWN"
    effective_multiplier: float = 1.0
    has_scaled_ui_amount: bool = False
    has_interest_bearing: bool = False
    transfer_fee_bps: float = 0.0
    is_pausable: bool = False
    is_paused: bool = False
    has_permanent_delegate: bool = False
    is_non_transferable: bool = False
    has_transfer_hook: bool = False
    probe_succeeded: bool = True
    probe_error: str | None = None
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def has_non_trivial_scaling(self) -> bool:
        """Whether the token uses on-chain scaling or a multiplier deviating from 1.0."""
        return (
            self.has_scaled_ui_amount
            or self.has_interest_bearing
            or abs(self.effective_multiplier - 1.0) > 1e-4
        )


def is_tokenized_stock_asset(canonical_id: str, symbol: str = "") -> bool:
    """Heuristic check for tokenized equity / xStocks assets."""
    cid_low = (canonical_id or "").strip().lower()
    sym_low = (symbol or "").strip().lower()
    if any(hint in cid_low for hint in _TOKENIZED_STOCK_HINTS):
        return True
    if sym_low.endswith("x") and len(sym_low) >= 4 and cid_low.endswith("-xstock"):
        return True
    return False


def resolve_venue_unit_basis(
    venue_name: str,
    canonical_id: str,
    venue_symbol: str,
    parity: TokenParitySnapshot | None = None,
) -> VenueUnitBasis:
    """Determine whether a CEX venue quotes an asset in share-equivalent or raw-token units."""
    is_scaled = bool(parity is not None and parity.has_non_trivial_scaling)
    is_tok_stock = is_tokenized_stock_asset(canonical_id, venue_symbol)
    if not is_scaled and not is_tok_stock:
        return "RAW_TOKEN"

    venue_low = (venue_name or "").strip().lower()
    if venue_low in _SHARE_EQUIVALENT_VENUES and (is_tok_stock or is_scaled):
        return "SHARE_EQUIVALENT"
    if is_scaled or is_tok_stock:
        return "UNKNOWN"
    return "RAW_TOKEN"


def detect_parity_dislocation_flags(
    parity: TokenParitySnapshot | None,
    basis: VenueUnitBasis,
    *,
    is_tokenized_stock: bool = False,
) -> list[str]:
    """Emit fail-closed UNIT_PARITY_UNVERIFIED when scaling/tokenized parity cannot be guaranteed."""
    if parity is None:
        return ["UNIT_PARITY_UNVERIFIED"] if is_tokenized_stock else []
    if not parity.probe_succeeded and (is_tokenized_stock or parity.has_non_trivial_scaling):
        return ["UNIT_PARITY_UNVERIFIED"]
    if parity.has_non_trivial_scaling and basis == "UNKNOWN":
        return ["UNIT_PARITY_UNVERIFIED"]
    if is_tokenized_stock and basis == "UNKNOWN":
        return ["UNIT_PARITY_UNVERIFIED"]
    return []


def _safe_float(value: Any, default: float = 0.0) -> float:
    if value is None or value == "":
        return default
    try:
        parsed = float(value)
        return parsed if parsed == parsed else default
    except (TypeError, ValueError):
        return default


def _parse_solana_account_info(
    chain_id: str,
    contract_address: str,
    result_value: dict[str, Any] | None,
    *,
    now_ts: float,
) -> TokenParitySnapshot:
    fetched_at = datetime.fromtimestamp(now_ts, tz=timezone.utc)
    if not isinstance(result_value, dict):
        return TokenParitySnapshot(
            chain_id=chain_id,
            contract_address=contract_address,
            token_standard="UNKNOWN",
            probe_succeeded=False,
            probe_error="solana_mint_account_not_found",
            fetched_at=fetched_at,
        )

    owner = str(result_value.get("owner") or "")
    data = result_value.get("data")
    parsed_info: dict[str, Any] = {}
    if isinstance(data, dict):
        parsed = data.get("parsed")
        if isinstance(parsed, dict) and isinstance(parsed.get("info"), dict):
            parsed_info = parsed["info"]

    if owner == TOKEN_2022_PROGRAM_ID:
        token_standard: TokenStandard = "SPL-Token-2022"
    elif owner == SPL_TOKEN_PROGRAM_ID:
        token_standard = "SPL"
    else:
        token_standard = "UNKNOWN"

    effective_multiplier = 1.0
    has_scaled_ui_amount = False
    has_interest_bearing = False
    transfer_fee_bps = 0.0
    is_pausable = False
    is_paused = False
    has_permanent_delegate = False
    is_non_transferable = False
    has_transfer_hook = False

    extensions = parsed_info.get("extensions")
    if isinstance(extensions, list):
        for ext in extensions:
            if not isinstance(ext, dict):
                continue
            ext_name = str(ext.get("extension") or "").strip()
            state = ext.get("state") if isinstance(ext.get("state"), dict) else {}

            if ext_name == "scaledUiAmountConfig":
                has_scaled_ui_amount = True
                base_mult = _safe_float(state.get("multiplier"), 1.0)
                new_mult = _safe_float(state.get("newMultiplier"), base_mult)
                eff_ts = _safe_float(state.get("newMultiplierEffectiveTimestamp"), 0.0)
                chosen = new_mult if (eff_ts > 0.0 and now_ts >= eff_ts) else base_mult
                if chosen > 0.0:
                    effective_multiplier = chosen
            elif ext_name == "interestBearingConfig":
                has_interest_bearing = True
            elif ext_name == "transferFeeConfig":
                newer = state.get("newerTransferFee")
                older = state.get("olderTransferFee")
                bps = 0.0
                if isinstance(newer, dict):
                    bps = max(bps, _safe_float(newer.get("transferFeeBasisPoints"), 0.0))
                if isinstance(older, dict):
                    bps = max(bps, _safe_float(older.get("transferFeeBasisPoints"), 0.0))
                transfer_fee_bps = bps
            elif ext_name in ("pausableConfig", "pausable"):
                is_pausable = True
                if bool(state.get("paused")):
                    is_paused = True
            elif ext_name == "permanentDelegate":
                has_permanent_delegate = True
            elif ext_name == "nonTransferable":
                is_non_transferable = True
            elif ext_name == "transferHook":
                if state.get("programId"):
                    has_transfer_hook = True

    return TokenParitySnapshot(
        chain_id=chain_id,
        contract_address=contract_address,
        token_standard=token_standard,
        effective_multiplier=effective_multiplier,
        has_scaled_ui_amount=has_scaled_ui_amount,
        has_interest_bearing=has_interest_bearing,
        transfer_fee_bps=transfer_fee_bps,
        is_pausable=is_pausable,
        is_paused=is_paused,
        has_permanent_delegate=has_permanent_delegate,
        is_non_transferable=is_non_transferable,
        has_transfer_hook=has_transfer_hook,
        probe_succeeded=True,
        fetched_at=fetched_at,
    )


class TokenParityCollector:
    """On-demand TTL-cached on-chain token parity collector (Solana Token-2022 + EVM ERC-4626)."""

    def __init__(
        self,
        rpc_urls: Mapping[str, str] | None = None,
        *,
        ttl_s: float = 300.0,
        timeout_s: float = 5.0,
        max_cache_entries: int = 1024,
        enable_live_rpc: bool = True,
        client: httpx.AsyncClient | None = None,
        proxy: str | None = None,
    ) -> None:
        self.rpc_urls: dict[str, str] = dict(DEFAULT_PUBLIC_RPC_URLS)
        if rpc_urls:
            self.rpc_urls.update(rpc_urls)
        self.ttl_s = max(1.0, float(ttl_s))
        self.timeout_s = max(0.5, float(timeout_s))
        self.max_cache_entries = max(32, int(max_cache_entries))
        self.enable_live_rpc = bool(enable_live_rpc)
        self._client = client
        self._owns_client = client is None
        self._proxy = proxy
        self._cache: dict[tuple[str, str], tuple[float, TokenParitySnapshot]] = {}
        self._inflight: dict[tuple[str, str], asyncio.Task[TokenParitySnapshot]] = {}
        self._logger = structlog.get_logger().bind(component="token_parity")

    def _ensure_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self.timeout_s,
                proxy=self._proxy,
                trust_env=False,
            )
        return self._client

    async def close(self) -> None:
        if self._owns_client and self._client is not None:
            await self._client.aclose()
            self._client = None

    def get_cached(
        self,
        chain_id: str,
        contract_address: str,
        *,
        now_ts: float | None = None,
    ) -> TokenParitySnapshot | None:
        """Return a fresh cached parity snapshot if present and within TTL."""
        now = time.time() if now_ts is None else float(now_ts)
        key = (chain_id, normalize_contract_address(chain_id, contract_address))
        entry = self._cache.get(key)
        if entry is None:
            return None
        stored_at, snap = entry
        if (now - stored_at) > self.ttl_s:
            return None
        return snap

    def _store_cache(
        self,
        key: tuple[str, str],
        now: float,
        snap: TokenParitySnapshot,
    ) -> None:
        if len(self._cache) >= self.max_cache_entries and key not in self._cache:
            oldest_key = min(self._cache.items(), key=lambda kv: kv[1][0])[0]
            self._cache.pop(oldest_key, None)
        self._cache[key] = (now, snap)

    async def _probe_solana(
        self,
        chain_id: str,
        contract_address: str,
        rpc_url: str,
        now: float,
    ) -> TokenParitySnapshot:
        client = self._ensure_client()
        resp = await client.post(
            rpc_url,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getAccountInfo",
                "params": [contract_address, {"encoding": "jsonParsed"}],
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict) or "error" in payload:
            err = payload.get("error") if isinstance(payload, dict) else "invalid_json"
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                probe_succeeded=False,
                probe_error=f"solana_rpc_error:{err}",
                fetched_at=datetime.fromtimestamp(now, tz=timezone.utc),
            )
        result = payload.get("result")
        value = result.get("value") if isinstance(result, dict) else None
        return _parse_solana_account_info(chain_id, contract_address, value, now_ts=now)

    async def _probe_evm_erc4626(
        self,
        chain_id: str,
        contract_address: str,
        rpc_url: str,
        now: float,
    ) -> TokenParitySnapshot:
        client = self._ensure_client()
        resp = await client.post(
            rpc_url,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_call",
                "params": [
                    {"to": contract_address, "data": _ERC4626_CONVERT_TO_ASSETS_1E18},
                    "latest",
                ],
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        fetched_at = datetime.fromtimestamp(now, tz=timezone.utc)
        if not isinstance(payload, dict) or "error" in payload:
            # Standard non-ERC-4626 ERC-20 reverts on convertToAssets -> treat as normal ERC-20
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                token_standard="ERC-20",
                effective_multiplier=1.0,
                probe_succeeded=True,
                fetched_at=fetched_at,
            )
        raw_hex = str(payload.get("result") or "")
        if not raw_hex.startswith("0x") or len(raw_hex) <= 2:
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                token_standard="ERC-20",
                effective_multiplier=1.0,
                probe_succeeded=True,
                fetched_at=fetched_at,
            )
        assets_raw = int(raw_hex, 16)
        mult = assets_raw / 1e18
        if 0.01 <= mult <= 1000.0:
            is_scaled = abs(mult - 1.0) > 1e-4
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                token_standard="ERC-4626",
                effective_multiplier=mult,
                has_scaled_ui_amount=is_scaled,
                probe_succeeded=True,
                fetched_at=fetched_at,
            )
        return TokenParitySnapshot(
            chain_id=chain_id,
            contract_address=contract_address,
            token_standard="ERC-20",
            effective_multiplier=1.0,
            probe_succeeded=True,
            fetched_at=fetched_at,
        )

    async def _probe_once(
        self,
        chain_id: str,
        contract_address: str,
        now: float,
    ) -> TokenParitySnapshot:
        fetched_at = datetime.fromtimestamp(now, tz=timezone.utc)
        if not self.enable_live_rpc:
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                probe_succeeded=False,
                probe_error="live_rpc_disabled",
                fetched_at=fetched_at,
            )
        rpc_url = self.rpc_urls.get(chain_id)
        if not rpc_url:
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                probe_succeeded=False,
                probe_error=f"no_rpc_for_chain:{chain_id}",
                fetched_at=fetched_at,
            )
        try:
            if chain_id.startswith("solana:"):
                return await self._probe_solana(chain_id, contract_address, rpc_url, now)
            if chain_id.startswith("eip155:"):
                return await self._probe_evm_erc4626(chain_id, contract_address, rpc_url, now)
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                probe_succeeded=True,
                fetched_at=fetched_at,
            )
        except Exception as exc:
            self._logger.debug(
                "token_parity_probe_failed",
                chain_id=chain_id,
                contract=contract_address,
                error=str(exc),
            )
            return TokenParitySnapshot(
                chain_id=chain_id,
                contract_address=contract_address,
                probe_succeeded=False,
                probe_error=f"{type(exc).__name__}:{exc}",
                fetched_at=fetched_at,
            )

    async def get_parity(
        self,
        chain_id: str,
        contract_address: str,
        *,
        now_ts: float | None = None,
    ) -> TokenParitySnapshot:
        """Fetch or return cached on-chain token parity snapshot (non-throwing)."""
        now = time.time() if now_ts is None else float(now_ts)
        norm_addr = normalize_contract_address(chain_id, contract_address)
        key = (chain_id, norm_addr)
        cached = self.get_cached(chain_id, contract_address, now_ts=now)
        if cached is not None:
            return cached

        task = self._inflight.get(key)
        if task is None:
            task = asyncio.create_task(self._probe_once(chain_id, contract_address.strip(), now))
            self._inflight[key] = task

        try:
            snap = await task
        finally:
            if self._inflight.get(key) is task:
                self._inflight.pop(key, None)

        if snap.probe_succeeded:
            self._store_cache(key, now, snap)
        return snap
