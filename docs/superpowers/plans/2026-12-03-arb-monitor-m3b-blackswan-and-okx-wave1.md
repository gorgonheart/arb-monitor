# M3-B Black-Swan Replay Suite & OKX Wave 1 Expansion Implementation Plan

> **Date**: `2026-12-03`
> **Spec**: [docs/superpowers/specs/2026-12-03-arb-monitor-m3b-blackswan-and-okx-wave1-design.md](../specs/2026-12-03-arb-monitor-m3b-blackswan-and-okx-wave1-design.md)

## Tasks (TDD)
1. **Task 1 — OKX Network, Contract & Fee Adapters** (`mapping/chain_normalizer.py`, `mapping/sources.py`, `collectors/cex_ccxt.py`, `config/profiles/validation.example.yaml`):
   - Support `<COIN>-<CHAIN>` suffix normalization in `ChainRegistry.normalize_chain`.
   - Reject truncated OKX `ctAddr` suffixes in `_extract_contract_address` so CoinGecko/LI.FI full-contract backfill preserves `(chain_id, contract_address)` integrity.
   - Add `info.minFee` fallback in `mapping/sources.py` and `collectors/cex_ccxt.py`.
   - Enable `okx` in `config/profiles/validation.example.yaml` (keep `production.example.yaml` disabled pending 24h gate).
2. **Task 2 — M3-B Black-Swan Signoff Runner & CLI (S1–S9)** (`diagnostics/black_swan.py`):
   - Implement deterministic offline evaluation of S1–S9 under `config/profiles/production.example.yaml`.
   - Support `--json` and `--output <path>` Markdown signoff report generation.
3. **Task 3 — Verification**:
   - Run `pytest tests/unit/test_m3b_okx_wave1_and_blackswan_cli.py tests/integration/test_black_swan_replay.py -v`.
   - Run `python -m arb_monitor.diagnostics.black_swan` and full regression suite `pytest -q`.
