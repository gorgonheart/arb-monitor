"""Unit tests for on-demand TokenParityCollector and VenueUnitBasisRegistry."""

from __future__ import annotations

import json
import pytest
import httpx

from arb_monitor.collectors.token_parity import (
    TokenParityCollector,
    TokenParitySnapshot,
    resolve_venue_unit_basis,
)

TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"
STRCX_MINT = "Xs78JED6PFZxWc2wCEPspZW9kL3Se5J7L5TChKgsidH"


@pytest.mark.asyncio
async def test_solana_scaled_ui_amount_active_and_future_timestamp() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode())
        assert body["method"] == "getAccountInfo"
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "value": {
                        "owner": TOKEN_2022_PROGRAM,
                        "data": {
                            "program": "spl-token-2022",
                            "parsed": {
                                "type": "mint",
                                "info": {
                                    "decimals": 8,
                                    "extensions": [
                                        {
                                            "extension": "scaledUiAmountConfig",
                                            "state": {
                                                "multiplier": "1.10882",
                                                "newMultiplier": "1.12500",
                                                "newMultiplierEffectiveTimestamp": 2_000_000_000,
                                            },
                                        }
                                    ],
                                },
                            },
                        },
                    }
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        collector_before = TokenParityCollector(client=client, ttl_s=300.0)
        snap_before = await collector_before.get_parity(
            "solana:mainnet", STRCX_MINT, now_ts=1_800_000_000.0
        )
        assert snap_before.probe_succeeded is True
        assert snap_before.token_standard == "SPL-Token-2022"
        assert snap_before.has_scaled_ui_amount is True
        assert snap_before.effective_multiplier == pytest.approx(1.10882)

        # Cached hit does not re-query before TTL
        cached = collector_before.get_cached(
            "solana:mainnet", STRCX_MINT, now_ts=1_800_000_100.0
        )
        assert cached is not None
        assert cached.effective_multiplier == pytest.approx(1.10882)

        collector_after = TokenParityCollector(client=client, ttl_s=300.0)
        snap_after = await collector_after.get_parity(
            "solana:mainnet", STRCX_MINT, now_ts=2_000_000_001.0
        )
        assert snap_after.effective_multiplier == pytest.approx(1.125)


@pytest.mark.asyncio
async def test_solana_token2022_transfer_fee_and_pausable_extensions() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "result": {
                    "value": {
                        "owner": TOKEN_2022_PROGRAM,
                        "data": {
                            "program": "spl-token-2022",
                            "parsed": {
                                "type": "mint",
                                "info": {
                                    "decimals": 8,
                                    "extensions": [
                                        {
                                            "extension": "transferFeeConfig",
                                            "state": {
                                                "newerTransferFee": {
                                                    "epoch": 0,
                                                    "transferFeeBasisPoints": 50,
                                                    "maximumFee": 1000000,
                                                },
                                                "olderTransferFee": {
                                                    "epoch": 0,
                                                    "transferFeeBasisPoints": 25,
                                                    "maximumFee": 1000000,
                                                },
                                            },
                                        },
                                        {
                                            "extension": "pausableConfig",
                                            "state": {"paused": True},
                                        },
                                        {
                                            "extension": "permanentDelegate",
                                            "state": {"delegate": "11111111111111111111111111111111"},
                                        },
                                        {
                                            "extension": "transferHook",
                                            "state": {"programId": "Hook11111111111111111111111111111"},
                                        },
                                    ],
                                },
                            },
                        },
                    }
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        collector = TokenParityCollector(client=client)
        snap = await collector.get_parity("solana:mainnet", STRCX_MINT)
        assert snap.probe_succeeded is True
        assert snap.transfer_fee_bps == pytest.approx(50.0)
        assert snap.is_pausable is True
        assert snap.is_paused is True
        assert snap.has_permanent_delegate is True
        assert snap.has_transfer_hook is True


@pytest.mark.asyncio
async def test_evm_erc4626_convert_to_assets_multiplier() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode())
        assert body["method"] == "eth_call"
        raw_val = int(1.15 * 10**18)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": hex(raw_val)})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        collector = TokenParityCollector(client=client)
        snap = await collector.get_parity(
            "eip155:1", "0x1111111111111111111111111111111111111111"
        )
        assert snap.probe_succeeded is True
        assert snap.token_standard == "ERC-4626"
        assert snap.has_scaled_ui_amount is True
        assert snap.effective_multiplier == pytest.approx(1.15, rel=1e-6)


@pytest.mark.asyncio
async def test_rpc_error_returns_fail_closed_snapshot() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="upstream overloaded")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        collector = TokenParityCollector(client=client)
        snap = await collector.get_parity("solana:mainnet", STRCX_MINT)
        assert snap.probe_succeeded is False
        assert snap.probe_error is not None
        assert snap.effective_multiplier == 1.0


def test_resolve_venue_unit_basis_okx_kraken_and_unknown() -> None:
    scaled = TokenParitySnapshot(
        chain_id="solana:mainnet",
        contract_address=STRCX_MINT,
        has_scaled_ui_amount=True,
        effective_multiplier=1.10882,
    )
    assert resolve_venue_unit_basis("okx", "strcx-tokenized-stock", "XSTRC", scaled) == "SHARE_EQUIVALENT"
    assert resolve_venue_unit_basis("kraken", "strcx-tokenized-stock", "STRCx", scaled) == "SHARE_EQUIVALENT"
    assert resolve_venue_unit_basis("bybit", "strcx-tokenized-stock", "STRCX", scaled) == "UNKNOWN"
    assert resolve_venue_unit_basis("okx", "solana", "SOL", None) == "RAW_TOKEN"
