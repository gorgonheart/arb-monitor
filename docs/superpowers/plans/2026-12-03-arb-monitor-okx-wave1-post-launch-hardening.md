# OKX Wave 1 Post-Launch Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate paper DEX exit unit-mismatch PnL corruption (`STRCX` 10x / `GRAM` 1e-9), make Stage 0 mapping cache TTL & enabled-venue invalidation deterministic across incremental refreshes, and include WeCom in `diagnostics.preflight` `webhook_ready`.

**Architecture:** Three isolated, read-only fixes: (1) propagate Stage 2 leg decimals through `SimulatedLegResult` -> `ExecutionLegSpec` into `PaperDriftSimulator._requote_exit_leg()` and enforce a configurable `0.5x–1.5x` `EXIT_UNIT_MISMATCH` ratio guard; (2) track full-rebuild timestamp via `mapping_freshness.json` and check enabled CEX venue presence in `refresh_mappings_if_due()` instead of trusting parquet `st_mtime`; (3) add `wecom_webhook_url` to `preflight.py` `webhook_ready`.

**Tech Stack:** Python 3.11 (`alpha311`), Pydantic v2, asyncio, pytest.

**Spec:** `reports/deploy_okx_wave1_prep_2026-12-03.md` (Sections 6, 8, 9.3, 9.6) & `docs/ROADMAP.md`.

## Global Constraints

- Strict read-only boundary: zero private keys, zero order/withdrawal/transfer calls.
- Backward-compatible model fields (`in_decimals: int | None = None`, `out_decimals: int | None = None` on `SimulatedLegResult` and `ExecutionLegSpec`) so existing persisted JSON/Parquet packets deserialize cleanly.
- All new behavior verified via RED -> GREEN TDD and full `pytest` + `arb_monitor.diagnostics.black_swan --json` (9/9 PASS).

## Review Focus

- Multi-hop exit where step 3 has minor slippage before step 4: `EXIT_UNIT_MISMATCH` must scale `expected_out_amount` proportionally by `current_amount / leg.in_amount` when `leg.in_amount > 0`.
- Legacy packets with `in_decimals=None` / `out_decimals=None`: `_requote_exit_leg` must fall back cleanly to `_resolve_token_decimals()`.
- Missing or corrupt `mapping_freshness.json` when `asset_mapping.parquet` exists: must fall back to parquet `st_mtime` without crashing, while still invalidating if any enabled CEX venue is missing from the loaded mappings.
- Newly enabled `HYBRID_DEX` vs `CEX` venues: enabled `CEX` missing from cached parquet must trigger full rebuild.
- `preflight` with only `wecom_webhook_url` (no Telegram/Feishu): `webhook_ready=True` and no webhook warning.

---

### Task 1: Paper Exit Decimals Propagation & `EXIT_UNIT_MISMATCH` Hard Guard

**Files:**
- Modify: `src/arb_monitor/models/path.py` (`SimulatedLegResult`)
- Modify: `src/arb_monitor/models/handoff.py` (`ExecutionLegSpec`)
- Modify: `src/arb_monitor/engine/multihop_sim.py` (populate `in_decimals`/`out_decimals`)
- Modify: `src/arb_monitor/engine/scoring.py` (propagate `in_decimals`/`out_decimals` in `_to_execution_legs`)
- Modify: `src/arb_monitor/paper/simulator.py` (`PaperDriftSimulator.__init__`, `_requote_exit_leg`)
- Test: `tests/unit/test_paper_drift_simulator.py`

**Interfaces:**
- Produces: `ExecutionLegSpec.in_decimals: int | None = None`, `ExecutionLegSpec.out_decimals: int | None = None`, `PaperDriftSimulator(..., exit_unit_mismatch_min_ratio: float = 0.5, exit_unit_mismatch_max_ratio: float = 1.5)` returning fail reason `"EXIT_UNIT_MISMATCH"` on out-of-bounds exit requotes.

- [ ] **Step 1: Write failing tests in `tests/unit/test_paper_drift_simulator.py`**
  - `test_paper_exit_requote_prefers_leg_decimals_over_stale_mapping`
  - `test_paper_exit_unit_mismatch_blocks_10x_and_1e9_explosions_flat_accounting`
  - `test_paper_exit_allows_normal_transit_drift_within_unit_mismatch_bounds`
- [ ] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_paper_drift_simulator.py -k "leg_decimals or unit_mismatch or normal_transit_drift" -v -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
  - Expected: FAIL
- [ ] **Step 3: Implement minimal changes in `path.py`, `handoff.py`, `multihop_sim.py`, `scoring.py`, `simulator.py`**
- [ ] **Step 4: Run `tests/unit/test_paper_drift_simulator.py` and confirm GREEN**
- [ ] **Step 5: Commit Task 1**

---

### Task 2: Stage 0 Full-Rebuild Timestamp & Enabled-Venue Cache Invalidation

**Files:**
- Modify: `src/arb_monitor/pipeline.py` (`read_mapping_freshness`, `refresh_mappings_if_due`)
- Test: `tests/unit/test_stage0_venue_merge_resilience.py`

**Interfaces:**
- Produces: `read_mapping_freshness(path: Path) -> tuple[list[str], datetime | None]` and cache invalidation in `refresh_mappings_if_due()` when freshness `ts` exceeds TTL (even if parquet `st_mtime` was bumped by incremental refresh) or when any enabled `CEX` venue is absent from cached mappings.

- [ ] **Step 1: Write failing tests in `tests/unit/test_stage0_venue_merge_resilience.py`**
  - `test_refresh_mappings_uses_freshness_ts_not_incremental_parquet_mtime`
  - `test_refresh_mappings_forces_rebuild_when_newly_enabled_cex_missing_from_cache`
- [ ] **Step 2: Run targeted tests and confirm RED**
- [ ] **Step 3: Implement `read_mapping_freshness` and update `refresh_mappings_if_due` in `src/arb_monitor/pipeline.py`**
- [ ] **Step 4: Run `tests/unit/test_stage0_venue_merge_resilience.py` and confirm GREEN**
- [ ] **Step 5: Commit Task 2**

---

### Task 3: Include `wecom_webhook_url` in `diagnostics.preflight`

**Files:**
- Modify: `src/arb_monitor/diagnostics/preflight.py` (`run_preflight` `webhook_ready` check & warning text)
- Test: `tests/unit/test_m1_diagnostics_cli.py`

**Interfaces:**
- Produces: `PreflightReport.webhook_ready == True` when `settings.webhook.wecom_webhook_url` is non-empty.

- [ ] **Step 1: Write failing test in `tests/unit/test_m1_diagnostics_cli.py`**
  - `test_preflight_marks_webhook_ready_when_wecom_configured`
- [ ] **Step 2: Run targeted test and confirm RED**
- [ ] **Step 3: Update `webhook_ready` and warning message in `src/arb_monitor/diagnostics/preflight.py`**
- [ ] **Step 4: Run `tests/unit/test_m1_diagnostics_cli.py` and confirm GREEN**
- [ ] **Step 5: Commit Task 3**

---

### Task 4: Full Verification

- [ ] Run full pytest suite: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
- [ ] Run Black-Swan CLI: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m arb_monitor.diagnostics.black_swan --json` (9/9 PASS)
- [ ] Verify clean `git status` and commit summary.
