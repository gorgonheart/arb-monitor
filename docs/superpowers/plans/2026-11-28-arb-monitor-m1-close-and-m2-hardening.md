# Phase 3 M1 Exit-Gate Closure & M2 Core Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes Tasks 1–7 via strict TDD in `conda alpha311`; a fresh acceptance conversation performs independent code review and final verification.

**Goal:** Deliver the 7 targeted engineering tasks required to close the Phase 3 **M1 Exit Gate** (updated per user rulings to `regular_cycle_p95_s < 45.0s` and Binance-first CEX wallet verification) and establish **M2 7×24 operational resilience** (Stage 0 stale-venue preservation, DuckDB Hive partition pruning + daily Parquet compaction, cross-cycle GoPlus TTL cache + stage latency profiling, liquidity-aware Stage 1 anti-starvation + granular Stage 2 reject attribution, and circuit-breaker / outage webhook health alerting).

**Architecture:** Extends HEAD `109c6ec` incrementally without modifying existing Hive Parquet table schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`) or breaking the Observation-Only boundary. Extracts `engine/edge_cache.py`, `storage/compaction.py`, and `ops/health.py` as clean, pure/isolated modules while re-exporting `Stage2EdgeCache` from `pipeline.py` for 100% backward compatibility.

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `pydantic 2.11`, `pydantic-settings`, `polars 1.36`, `pyarrow 17.0`, `duckdb 2.0`, `ccxt 4.5.53`, `httpx 0.27`, `fastapi`, `rich`, `structlog`, `pytest`, `pytest-asyncio`, `respx` (all pre-installed in `alpha311` — zero `pip install`).

**Design Spec:** [docs/superpowers/specs/2026-11-28-arb-monitor-m1-close-and-m2-hardening-design.md](../specs/2026-11-28-arb-monitor-m1-close-and-m2-hardening-design.md)

---

## Global Constraints

- **Observation-Only Invariant**: Zero private keys, zero order placement, zero withdrawal write calls.
- **Zero Secret Leakage**: `coingecko_api_key`, CEX keys/secrets/passwords, LLM keys, and webhook tokens MUST NEVER appear in logs, CLI output, health alerts, JSON snapshots, Parquet files, or `/api/v1/*` responses.
- **Repository & Environment Isolation**:
  - Working repository root: `E:/arbitrage` (NEVER modify files or run `git` outside `E:/arbitrage`).
  - Python interpreter: `C:/Users/Administrator/miniconda3/envs/alpha311/python.exe` (NEVER run `pip install`).
  - Standard pytest command from `E:/arbitrage`:
    ```powershell
    $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
    ```
- **Locked Rulings & Canonical Constants**:
  - **Ruling #1**: `MAX_REGULAR_CYCLE_P95_S = 45.0` (pragmatic regular-cycle p95 gate; still optimize latency aggressively).
  - **Ruling #2**: `DEFAULT_REQUIRED_CEX_VENUES = ("binance",)`, `MIN_CEX_VERIFIED_RATIO = 0.0` (Binance-first M1 gate requiring `binance` as `venue_class == "CEX"` with `> 0` verified quoted assets; `HYBRID_DEX` MUST NEVER satisfy the CEX gate).
  - **Ruling #3**: Gradual modular extraction only (`engine/edge_cache.py`, `storage/compaction.py`, `ops/health.py`); zero breaking renames.
  - **Ruling #4 (Error Budget)**: `MAX_ERROR_CYCLE_RATIO = 0.02`. `zero_fatal_errors_ok` becomes `total_cycles > 0 and error_cycle_ratio <= max_error_cycle_ratio`, where `error_cycles` counts telemetry rows with `collector_error_count > 0`. The field name is retained for backward compatibility; `total_cycles == 0` is still an unconditional fail.
  - **Ruling #5 (No Stale Grading)**: The pipeline writes `data/mapping/mapping_freshness.json` (`{"stale_venues": [...], "ts": "..."}`) after every Stage 0 rebuild; `generate_shadow_run_report` MUST fail any required venue listed there and surface it in `stale_required_venues`. **Never** add a column to `asset_mapping.parquet` for this.
  - `ThresholdsConfig.max_cycle_gap_s = 300.0`, `SchedulerConfig.goplus_cache_ttl_s = 3600.0`.
  - `OpsHealthConfig`: `enabled = True`, `alert_cooldown_minutes = 15.0`, `dex_outage_cycle_threshold = 3`, `required_cex_venues = ["binance"]`.

## Review Focus

1. **Binance-First Gate Non-Inflation & 45s SLO** — With 3 `HYBRID_DEX` venues at 100% verified and `binance` at 0 verified, `generate_shadow_run_report` MUST return `wallet_coverage_ok == False` and `exit_gate.passed == False`; with `binance` verified (`> 0`) and `p95 = 38.0s < 45.0s` over `>= 24h`, `exit_gate.passed` MUST be `True` (pinned in Task 1).
2. **Stage 0 Partial-Failure Preservation vs. Cold-Start Error Visibility** — When `binance` succeeds and `gate` fails on rebuild with existing `gate` rows in `previous`, `gate` rows MUST be preserved (stale-while-revalidate) and a 15m retry scheduled; when `previous` has no `gate` rows (cold-start drop), `_current_cycle_error_count` MUST still increment (pinned in Task 2).
3. **DuckDB Partition Pruning Across UTC Midnight & Active-Day Compaction Guard** — Querying 60m stability at `2026-11-28T00:15:00Z` MUST read `dt=2026-11-27` and `dt=2026-11-28` while skipping `dt=2026-11-20`; `compact_completed_partitions(..., today_utc=date(2026, 11, 28))` MUST compact `dt=2026-11-27` atomically with exact row preservation and NEVER touch `dt=2026-11-28` (pinned in Task 3).
4. **Cross-Cycle GoPlus TTL Cache & Non-Caching of Transient `None`** — Valid `SecurityReport` hits cache across cycles within TTL without a second HTTP call, re-fetches after TTL expiry, and transient `None` responses are NEVER cached (pinned in Task 4).
5. **Stage 1 Anti-Starvation & Granular Stage 2 Reject Attribution** — 30 paths for one 300% thin pool MUST NOT crowd out a verified 25% `$200k`-liquidity token under `max_paths=5`, and a Stage 2 failure with `no_bridge_route` MUST surface `"no_bridge_route"` (not generic `"insufficient_liquidity"`) in `hard_reject_reasons` and `ShadowRunReport.top_hard_reject_reasons` (pinned in Task 5).
6. **Health Alert Silence-Breaking, Cooldown & Recovery** — 3 consecutive zero-DEX-quote cycles emit `DEX_COVERAGE_OUTAGE` once, suppress within cooldown, and emit `DEX_COVERAGE_RECOVERED` upon recovery; open breakers and missing `binance` emit scoped severity alerts without leaking webhook secrets (pinned in Task 6).
7. **Error Budget Instead of Zero-Tolerance** — 100 telemetry cycles with **2** error cycles passes (`0.02 <= 0.02`), with **3** error cycles fails (`0.03 > 0.02`); one error cycle among 400 passes (`0.0025`); `total_cycles == 0` fails unconditionally; and `--max-error-cycle-ratio 0.001` makes the 2/100 case fail (pinned in Task 1).
8. **Stale Mapping Cannot Fake-Verify** — With `mapping_freshness.json` listing `okx` and `required_cex_venues=("binance", "okx")`, `wallet_coverage_ok is False` and `stale_required_venues == ["okx"]` even though `okx` has `ratio = 1.0` in `asset_mapping.parquet`; a healthy rebuild writing an empty list MUST clear the marker (pinned in Tasks 1 & 2).

---

## File Structure

- **Modify**: `src/arb_monitor/diagnostics/report.py`, `src/arb_monitor/diagnostics/preflight.py`
- **Modify**: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- **Modify**: `src/arb_monitor/mapping/sources.py`
- **Modify**: `src/arb_monitor/storage/repository.py`, `src/arb_monitor/storage/__init__.py`
- **Create**: `src/arb_monitor/storage/compaction.py`
- **Create**: `src/arb_monitor/engine/edge_cache.py`
- **Modify**: `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/engine/scoring.py`
- **Modify**: `src/arb_monitor/models/handoff.py`, `src/arb_monitor/pipeline.py`, `src/arb_monitor/ui/server.py`
- **Create**: `src/arb_monitor/ops/__init__.py`, `src/arb_monitor/ops/health.py`
- **Modify**: `src/arb_monitor/notifier/webhook.py`
- **Modify**: `README.md`, `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`
- **Modify Existing Tests**:
  - `tests/unit/test_m1_diagnostics_cli.py`
  - `tests/unit/test_hybrid_dex_diagnostics.py`
- **Create New Tests**:
  - `tests/unit/test_stage0_venue_merge_resilience.py`
  - `tests/unit/test_duckdb_partition_pruning_and_compaction.py`
  - `tests/unit/test_edge_cache_ttl_and_timings.py`
  - `tests/unit/test_stage1_quota_and_reject_attribution.py`
  - `tests/unit/test_ops_health_alerts.py`

---

### Task 1: M1 Exit Gate & Preflight Realignment (Rulings #1 & #2 — `45s` p95 + Binance-First)

**Files:**
- Modify: `src/arb_monitor/diagnostics/report.py`
- Modify: `src/arb_monitor/diagnostics/preflight.py`
- Modify Tests: `tests/unit/test_m1_diagnostics_cli.py`, `tests/unit/test_hybrid_dex_diagnostics.py`

**Interfaces:**
- Produces in `diagnostics/report.py`:
  - `MAX_REGULAR_CYCLE_P95_S = 45.0`
  - `DEFAULT_REQUIRED_CEX_VENUES: tuple[str, ...] = ("binance",)`
  - `MIN_CEX_VERIFIED_RATIO = 0.0`
  - `MAX_ERROR_CYCLE_RATIO = 0.02`
  - `ShadowRunReport.required_cex_venues: list[str]`, `ShadowRunReport.min_cex_verified_ratio: float`
  - `ShadowRunReport.max_error_cycle_ratio: float`, `ShadowRunReport.error_cycle_ratio: float`, `ShadowRunReport.error_cycles: int`
  - `ShadowRunReport.stale_required_venues: list[str]`
  - `generate_shadow_run_report(data_dir: Path, *, hours: float = 72.0, max_regular_p95_s: float = MAX_REGULAR_CYCLE_P95_S, required_cex_venues: Sequence[str] = DEFAULT_REQUIRED_CEX_VENUES, min_cex_verified_ratio: float = MIN_CEX_VERIFIED_RATIO, max_error_cycle_ratio: float = MAX_ERROR_CYCLE_RATIO) -> ShadowRunReport`
  - CLI flags `--required-cex-venues` (default `"binance"`), `--min-cex-verified-ratio` (default `0.0`), and `--max-error-cycle-ratio` (default `0.02`).
  - `_load_stale_venues(base_dir: Path) -> set[str]` reading `mapping/mapping_freshness.json`, returning `set()` when absent/malformed (never raises).
- Produces in `diagnostics/preflight.py`:
  - CLI flag `--required-venues` (default `None`, comma-separated).
  - `_strict_passed(report: PreflightReport, *, offline: bool, required_venues: Sequence[str] | None = None) -> bool`.

- [ ] **Step 1: Update and add failing tests in `tests/unit/test_m1_diagnostics_cli.py` and `tests/unit/test_hybrid_dex_diagnostics.py`**
  1. In `tests/unit/test_m1_diagnostics_cli.py`:
     - Update `assert report.regular_p95_limit_s == pytest.approx(45.0)`.
     - Add `test_binance_first_m1_gate_passes_at_38s_p95_without_3_cexs_or_80pct`: seed 26h telemetry with `regular_cycle_p95_s = 38.0s` (`< 45.0s`), `collector_error_count = 0`, and ONLY `binance` verified (`verified=5, total=20, ratio=0.25`, no `okx`/`gate`/`mexc`) -> `exit_gate.passed is True`, `wallet_coverage_ok is True`, `regular_cycle_p95_ok is True`.
     - Verify explicit strict override: calling `generate_shadow_run_report(..., required_cex_venues=("binance", "okx", "gate"), min_cex_verified_ratio=0.80)` on the same dataset returns `wallet_coverage_ok is False`.
     - Verify `preflight._strict_passed(report, offline=True, required_venues=("binance",))` returns `True` when only `binance` has read-only keys set and `okx`/`gate`/`mexc` do not.
     - Add `test_error_budget_tolerates_a_few_degraded_cycles` (Ruling #4): 26h of telemetry, `binance` verified, `p95 = 38.0s`, 100 cycles of which **2** carry `collector_error_count = 1` -> `exit_gate.zero_fatal_errors_ok is True`, `error_cycles == 2`, `error_cycle_ratio == pytest.approx(0.02)`, `exit_gate.passed is True`.
     - Add `test_error_budget_rejects_a_sustained_outage`: same fixture but **3** error cycles -> `zero_fatal_errors_ok is False`, `exit_gate.passed is False`, and `any("budget" in r for r in exit_gate.reasons)`.
     - Add `test_error_budget_zero_cycles_always_fails`: empty telemetry -> `total_cycles == 0`, `zero_fatal_errors_ok is False`, `error_cycle_ratio == 0.0`.
     - Add `test_error_budget_cli_override_tightens_the_gate`: `generate_shadow_run_report(..., max_error_cycle_ratio=0.001)` on the 2/100 fixture -> `zero_fatal_errors_ok is False`.
     - Add `test_stale_required_venue_rejects_even_with_full_ratio` (Ruling #5): write `data/mapping/mapping_freshness.json` containing `{"stale_venues": ["okx"], "ts": "2026-11-28T00:00:00Z"}` where `okx` has `ratio = 1.0` in `asset_mapping.parquet`, call with `required_cex_venues=("binance", "okx")` -> `wallet_coverage_ok is False`, `stale_required_venues == ["okx"]`.
     - Add `test_malformed_freshness_sidecar_is_ignored`: write `mapping_freshness.json` containing `not json` -> no exception, `stale_required_venues == []`, gate verdict driven by coverage alone.
  2. In `tests/unit/test_hybrid_dex_diagnostics.py`:
     - Update `test_m1_exit_gate_rejects_when_only_hybrid_dex_venues_verified` so `binance` has `verified=0, total=20, ratio=0.0` (while `hyperliquid`, `aster`, `backpack` are 100% verified) and assert `exit_gate.wallet_coverage_ok is False` and `exit_gate.passed is False`.

- [ ] **Step 2: Run pytest to verify RED failure**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_diagnostics_cli.py tests/unit/test_hybrid_dex_diagnostics.py tests/unit/test_cli_runtime_windows.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: FAIL (`TypeError` for new keyword args, `45.0 != 15.0`, and the new error-budget / stale-sidecar assertions failing against the zero-tolerance boolean).

- [ ] **Step 3: Implement Ruling #1, #2, #4 & #5 changes in `src/arb_monitor/diagnostics/report.py` and `src/arb_monitor/diagnostics/preflight.py`**
  - Recompute `zero_fatal_errors_ok` from the per-cycle telemetry rows **before** they are discarded; keep the `total_collector_errors` figure in the summary table but do not gate on it.
  - Read `mapping/mapping_freshness.json` through `_load_stale_venues` and exclude any stale required venue from passing, appending a readable reason.
  - Keep `MIN_VERIFIED_CEXS` exported but stop using it for the gate (only the required-venue loop decides `wallet_coverage_ok`); do not leave two parallel definitions of coverage.

- [ ] **Step 4: Run pytest to verify GREEN**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_diagnostics_cli.py tests/unit/test_hybrid_dex_diagnostics.py tests/unit/test_cli_runtime_windows.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```bash
  git add src/arb_monitor/diagnostics/report.py src/arb_monitor/diagnostics/preflight.py tests/unit/test_m1_diagnostics_cli.py tests/unit/test_hybrid_dex_diagnostics.py
  git commit -m "feat(m1): align exit gate to 45s regular p95, Binance-first coverage, 2% error budget and stale-mapping rejection"
  ```

---

### Task 2: Stage 0 Per-Venue Stale-While-Revalidate Merge & Optional CoinGecko API Key

**Files:**
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/mapping/sources.py`
- Modify: `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_stage0_venue_merge_resilience.py`

**Interfaces:**
- Produces in `config.py`:
  - `AggregatorsConfig.coingecko_api_key: str | None = None`
- Produces in `mapping/sources.py`:
  - `fetch_coingecko_coins_list(client, base_url=..., *, api_key: str | None = None)`
  - `fetch_coingecko_exchange_tickers(client, venue_name, cg_exchange_id, base_url=..., max_pages=..., page_delay_s=..., *, api_key: str | None = None)`
- Produces in `pipeline.py`:
  - `merge_mappings_preserving_missing_venues(fresh: Sequence[VenueAssetMapping], previous: Sequence[VenueAssetMapping], enabled_cex_ids: set[str]) -> tuple[list[VenueAssetMapping], list[str]]`
  - `write_mapping_freshness(path: Path, stale_venues: Sequence[str], ts: datetime) -> None` — atomic `.tmp` + `os.replace` JSON write of `{"stale_venues": [...], "ts": "<iso8601>"}` targeting `data/mapping/mapping_freshness.json` (Ruling #5). The file lives under the git-ignored `data/` tree; never commit it.

- [ ] **Step 1: Write failing tests in `tests/unit/test_stage0_venue_merge_resilience.py`**
  Pin 6 behaviors:
  1. `merge_mappings_preserving_missing_venues`: given `fresh=[binance_new]` and `previous=[binance_old, gate_old, gate_dex_old]`, returns `binance_new` + `gate_old` + `gate_dex_old`, with `preserved_stale == ["gate"]`.
  2. `MonitorPipeline.refresh_mappings_if_due`: Cycle 1 builds `[binance, gate]`; Cycle 2 (after 24h TTL) returns `[binance]` only -> `self.mappings` and `asset_mapping.parquet` STILL contain `gate`, `_mapping_retry_after` is set to `ts + 15m`, and because `gate` is preserved (and not a required CEX), `_current_cycle_error_count == 0`.
  3. Cold-start loss (`previous == []`) where `gate` is missing from build 1 STILL increments `_current_cycle_error_count == 1` and schedules 15m retry (preserves `test_missing_cex_venue_forces_a_bounded_mapping_retry`).
  4. `fetch_coingecko_coins_list` & `fetch_coingecko_exchange_tickers` attach `x-cg-demo-api-key` header when `api_key="cg-demo-secret"` is provided.
  5. **Freshness sidecar written** (Ruling #5): after the Cycle 2 partial rebuild above, `mapping/mapping_freshness.json` exists with `stale_venues == ["gate"]` and an ISO `ts`; the write is atomic (no leftover `.tmp` file in `data/mapping/`).
  6. **Sidecar cleared on a healthy rebuild**: a following Cycle 3 that returns `[binance, gate]` rewrites the sidecar with `stale_venues == []` (assert the marker is replaced, not merely appended to).

- [ ] **Step 2: Run pytest to verify RED failure**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_stage0_venue_merge_resilience.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: FAIL (`ImportError: cannot import name 'merge_mappings_preserving_missing_venues'`).

- [ ] **Step 3: Implement `AggregatorsConfig.coingecko_api_key`, CoinGecko header forwarding in `mapping/sources.py`, stale-while-revalidate merge + audit wiring in `pipeline.py`, and the `write_mapping_freshness` sidecar call on every successful rebuild (success-with-preserved-stale writes the venue list; a fully successful rebuild writes `[]`)**

- [ ] **Step 4: Run pytest to verify GREEN**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_stage0_venue_merge_resilience.py tests/unit/test_whitelist_and_runtime_fixes.py tests/unit/test_mapping_builder.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```bash
  git add src/arb_monitor/config.py config/settings.example.yaml src/arb_monitor/mapping/sources.py src/arb_monitor/pipeline.py tests/unit/test_stage0_venue_merge_resilience.py
  git commit -m "fix(stage0): preserve missing CEX venues via stale-while-revalidate merge, publish freshness sidecar, and support CoinGecko API key"
  ```

---

### Task 3: DuckDB `dt=` Hive Partition Pruning & Atomic Daily Parquet Compaction

**Files:**
- Modify: `src/arb_monitor/storage/repository.py`, `src/arb_monitor/storage/__init__.py`
- Create: `src/arb_monitor/storage/compaction.py`
- Create Test: `tests/unit/test_duckdb_partition_pruning_and_compaction.py`

**Interfaces:**
- Produces in `storage/repository.py`:
  - `_list_pruned_parquet_files(table_dir: Path, *, min_dt: date | None = None, max_dt: date | None = None) -> list[Path]`
  - `_open_table_connection(..., min_dt: date | None = None, max_dt: date | None = None)`
  - Partition-pruned `query_route_stability`, `query_recent_price_trajectory`, `query_cycle_telemetry`, and `query_cex_quoted_assets`.
- Produces in `storage/compaction.py`:
  - `CompactionResult(BaseModel)`: `table_name: str`, `dt: str`, `input_files: int`, `rows_written: int`, `output_path: str`.
  - `compact_completed_partitions(base_dir: Path, *, tables: Sequence[str] = (...), today_utc: date | None = None, min_files_to_compact: int = 2, dry_run: bool = False) -> list[CompactionResult]`
  - CLI: `python -m arb_monitor.storage.compaction --data-dir data [--dry-run] [--json]`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_duckdb_partition_pruning_and_compaction.py`**
  Pin 4 behaviors:
  1. `_list_pruned_parquet_files` with partitions `dt=2026-11-20`, `dt=2026-11-27`, `dt=2026-11-28` and `min_dt=date(2026, 11, 27)` returns ONLY files from `dt=2026-11-27` and `dt=2026-11-28`.
  2. `DuckDBRepository.query_route_stability` at `2026-11-28T00:15:00Z` bridges quotes across UTC midnight (`2026-11-27T23:59` -> `2026-11-28T00:15`) while NOT passing `dt=2026-11-20` files to `_open_table_connection` / `read_parquet`.
  3. `compact_completed_partitions(tmp_path, today_utc=date(2026, 11, 28))` merges 4 part files in `dt=2026-11-27` into 1 `compact-*.parquet` with exact row count & values preserved, removes the 4 old part files, leaves `dt=2026-11-28`'s 3 active files untouched, and supports `dry_run=True` without mutating disk.
  4. Running `python -m arb_monitor.storage.compaction --data-dir <tmp_path> --dry-run --json` exits `0` and emits valid JSON list.

- [ ] **Step 2: Run pytest to verify RED failure**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_duckdb_partition_pruning_and_compaction.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: FAIL (`ModuleNotFoundError: No module named 'arb_monitor.storage.compaction'`).

- [ ] **Step 3: Implement Hive `dt=` pruning in `storage/repository.py` and atomic compaction module + CLI in `storage/compaction.py`, exporting in `storage/__init__.py`**

- [ ] **Step 4: Run pytest to verify GREEN**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_duckdb_partition_pruning_and_compaction.py tests/unit/test_collectors_and_storage.py tests/unit/test_m1_diagnostics_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```bash
  git add src/arb_monitor/storage/ tests/unit/test_duckdb_partition_pruning_and_compaction.py
  git commit -m "perf(storage): add Hive dt= partition pruning in DuckDBRepository and atomic daily Parquet compaction CLI"
  ```

---

### Task 4: Cross-Cycle GoPlus TTL Cache, Per-Stage Latency Profiling & 300s Discovery Gap

**Files:**
- Create: `src/arb_monitor/engine/edge_cache.py`
- Modify: `src/arb_monitor/engine/__init__.py`
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/models/handoff.py`
- Modify: `src/arb_monitor/pipeline.py`, `src/arb_monitor/ui/server.py`
- Create Test: `tests/unit/test_edge_cache_ttl_and_timings.py`

**Interfaces:**
- Produces in `engine/edge_cache.py`:
  - `GoPlusTTLCache(ttl_s: float = 3600.0, max_entries: int = 4096)`
  - `Stage2EdgeCache` (re-exported in `pipeline.py` so `from arb_monitor.pipeline import Stage2EdgeCache` remains unbroken)
- Produces in `config.py`:
  - `ThresholdsConfig.max_cycle_gap_s: float = 300.0`
  - `SchedulerConfig.goplus_cache_ttl_s: float = 3600.0`
- Produces in `models/handoff.py` & `ui/server.py`:
  - `HandoffCycleSnapshot.stage_timings_s: dict[str, float] = Field(default_factory=dict)`
  - `GET /api/v1/status` returns `stage_timings_s`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_edge_cache_ttl_and_timings.py`**
  Pin 4 behaviors:
  1. `GoPlusTTLCache`: stores valid `SecurityReport`, hits within `ttl_s`, misses after `now_mono` advances past `ttl_s`, evicts oldest when `> max_entries`, and ignores `put(key, None)`.
  2. `MonitorPipeline` across 2 consecutive cycles with the same DEX token calls `goplus_collector.fetch_security_report` only ONCE (Cycle 2 hits `_goplus_ttl_cache` and increments `edge_cache.hits`).
  3. `HandoffCycleSnapshot.stage_timings_s` and `GET /api/v1/status` include non-negative `stage0_s`, `stage1_s`, `graph_s`, `stage2_prefetch_s`, `stage2_sim_s`, `stage3_s`.
  4. `AppSettings.from_yaml(Path("config/settings.example.yaml"))` loads `thresholds.max_cycle_gap_s == 300.0` and `scheduler.goplus_cache_ttl_s == 3600.0`.

- [ ] **Step 2: Run pytest to verify RED failure**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_edge_cache_ttl_and_timings.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: FAIL (`ModuleNotFoundError: No module named 'arb_monitor.engine.edge_cache'`).

- [ ] **Step 3: Create `engine/edge_cache.py`, update `config.py`, `settings.example.yaml`, `models/handoff.py`, `pipeline.py`, and `ui/server.py`**

- [ ] **Step 4: Run pytest to verify GREEN**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_edge_cache_ttl_and_timings.py tests/unit/test_m1_telemetry_and_cache.py tests/unit/test_phase2_models_and_config.py tests/integration/test_phase2_multihop_pipeline.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```bash
  git add src/arb_monitor/engine/edge_cache.py src/arb_monitor/engine/__init__.py src/arb_monitor/config.py config/settings.example.yaml src/arb_monitor/models/handoff.py src/arb_monitor/pipeline.py src/arb_monitor/ui/server.py tests/unit/test_edge_cache_ttl_and_timings.py
  git commit -m "perf(stage2): extract edge_cache with cross-cycle GoPlus TTL, stage latency timings, and 300s cycle gap"
  ```

---

### Task 5: Stage 1 Liquidity-Aware Anti-Starvation Ranking & Granular Stage 2 Reject Attribution

**Files:**
- Modify: `src/arb_monitor/engine/path_graph.py`
- Modify: `src/arb_monitor/engine/scoring.py`
- Modify: `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_stage1_quota_and_reject_attribution.py`

**Interfaces:**
- Produces in `engine/path_graph.py`:
  - `_stage1_priority_score(path: CandidatePath) -> float`
  - `discover_multihop_paths(..., max_paths: int = 25, max_paths_per_target: int = 3)`
- Produces in `engine/scoring.py`:
  - `score_and_classify_candidate(..., infeasible_reasons: Sequence[str] = ())`

- [ ] **Step 1: Write failing tests in `tests/unit/test_stage1_quota_and_reject_attribution.py`**
  Pin 3 behaviors:
  1. **Anti-starvation**: With `max_paths=5` and `max_paths_per_target=3`, seed 1 noisy unverified token (`NOISY`) with 6+ competing paths at 300% spread on `$6k` DEX pools alongside 1 verified token (`LIQ`) at 24% spread on a `$250k` DEX pool -> `LIQ` MUST appear in the returned Top 5 paths, and `NOISY` MUST occupy `<= 3` slots.
  2. **Granular reject attribution**: Passing `infeasible_reasons=["no_bridge_route", "no_bridge_route"]` into `score_and_classify_candidate` with `optimal_size_usd=0.0` produces `risk_profile.hard_reject_reasons == ["no_bridge_route"]` (not generic `"insufficient_liquidity"`). Passing `infeasible_reasons=()` still falls back to `["insufficient_liquidity"]`.
  3. **End-to-end report attribution**: A `MonitorPipeline` cycle where a path fails Stage 2 due to missing DEX ladder (`insufficient_dex_liquidity`) writes `"insufficient_dex_liquidity"` into `candidate_packets` and surfaces `"insufficient_dex_liquidity"` in `generate_shadow_run_report(...).top_hard_reject_reasons`.

- [ ] **Step 2: Run pytest to verify RED failure**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_stage1_quota_and_reject_attribution.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: FAIL.

- [ ] **Step 3: Implement `_stage1_priority_score` + `max_paths_per_target` in `path_graph.py`, `infeasible_reasons` in `scoring.py`, and wire into `pipeline.py`**

- [ ] **Step 4: Run pytest to verify GREEN**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_stage1_quota_and_reject_attribution.py tests/unit/test_multihop_graph_and_sim.py tests/unit/test_cycle_stability_and_scoring.py tests/unit/test_hybrid_dex_collector_and_graph.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```bash
  git add src/arb_monitor/engine/path_graph.py src/arb_monitor/engine/scoring.py src/arb_monitor/pipeline.py tests/unit/test_stage1_quota_and_reject_attribution.py
  git commit -m "fix(funnel): add liquidity-aware Stage 1 anti-starvation ranking and granular Stage 2 reject attribution"
  ```

---

### Task 6: Operational Health Monitor & Circuit-Breaker Webhook Alerting (Binance-First M2 Foundation)

**Files:**
- Create: `src/arb_monitor/ops/__init__.py`, `src/arb_monitor/ops/health.py`
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/notifier/webhook.py`, `src/arb_monitor/notifier/__init__.py`
- Modify: `src/arb_monitor/models/handoff.py`, `src/arb_monitor/pipeline.py`, `src/arb_monitor/ui/server.py`
- Create Test: `tests/unit/test_ops_health_alerts.py`

**Interfaces:**
- Produces in `config.py`:
  - `OpsHealthConfig(enabled: bool = True, alert_cooldown_minutes: float = 15.0, dex_outage_cycle_threshold: int = 3, required_cex_venues: list[str] = ["binance"])`
  - `AppSettings.ops: OpsHealthConfig`
- Produces in `ops/health.py`:
  - `HealthAlertEvent(BaseModel)`: `code: str`, `severity: Literal["INFO", "WARNING", "CRITICAL"]`, `title: str`, `detail: str`, `ts: datetime`.
  - `HealthMonitor.evaluate_cycle(...) -> list[HealthAlertEvent]`
  - `HealthMonitor.status_summary() -> dict[str, Any]`
- Produces in `notifier/webhook.py`:
  - `format_health_telegram_markdown(event: HealthAlertEvent) -> str`
  - `format_health_feishu_card(event: HealthAlertEvent) -> dict[str, Any]`
  - **`async def dispatch_system_alert(self, event: HealthAlertEvent) -> list[bool]`** — must be a coroutine function, matching `async def dispatch` / `async def _post_json`; the pipeline awaits it.

- [ ] **Step 1: Write failing tests in `tests/unit/test_ops_health_alerts.py`**
  Pin 4 behaviors:
  1. **DEX outage threshold + cooldown + recovery**: Cycles 1 & 2 with `dex_tasks_count=4, dex_quotes_count=0` emit `[]`; Cycle 3 emits `[DEX_COVERAGE_OUTAGE (CRITICAL)]`; Cycle 4 (within 15m cooldown) emits `[]`; Cycle 5 with `dex_quotes_count=120` emits `[DEX_COVERAGE_RECOVERED (INFO)]`.
  2. **Circuit breaker & Binance-first missing CEX**: Open `dexscreener` or `binance` breaker emits `CRITICAL`, open `gate` breaker emits `WARNING`; missing `binance` emits `REQUIRED_CEX_MISSING:binance (CRITICAL)` while missing `okx` does NOT emit `REQUIRED_CEX_MISSING`.
  3. **Webhook dispatch & error safety**: `inspect.iscoroutinefunction(WebhookNotifier.dispatch_system_alert)` is `True`; `await notifier.dispatch_system_alert(event)` posts to mocked Telegram & Feishu webhooks (`[True, True]`), handles HTTP 500 cleanly (`[False]`), and never leaks secrets into payload text.
  4. **Status API integration**: `GET /api/v1/status` exposes `health_status` with `healthy`, `consecutive_dex_zero_cycles`, `open_breakers`, and `active_alerts`.

- [ ] **Step 2: Run pytest to verify RED failure**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_ops_health_alerts.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: FAIL (`ModuleNotFoundError: No module named 'arb_monitor.ops'`).

- [ ] **Step 3: Implement `ops/health.py`, `OpsHealthConfig`, `WebhookNotifier.dispatch_system_alert`, and wire into `pipeline.py`, `models/handoff.py`, `ui/server.py`**

- [ ] **Step 4: Run pytest to verify GREEN**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_ops_health_alerts.py tests/unit/test_fsm_ai_and_webhook.py tests/unit/test_console_api_and_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  ```
  Expected: PASS.

- [ ] **Step 5: Commit**
  ```bash
  git add src/arb_monitor/ops/ src/arb_monitor/config.py config/settings.example.yaml src/arb_monitor/notifier/ src/arb_monitor/models/handoff.py src/arb_monitor/pipeline.py src/arb_monitor/ui/server.py tests/unit/test_ops_health_alerts.py
  git commit -m "feat(ops): add Binance-first health monitor and circuit-breaker/outage webhook alerts"
  ```

---

### Task 7: Documentation Sync, Full Regression Suite & Binance-First 24h Runbook Verification

**Files:**
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`

- [ ] **Step 1: Update `README.md` and `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`**
  - Document:
    - Updated M1 Exit Gate (`>= 24h`, `regular_cycle_p95_s < 45s`, Binance-first CEX wallet verification, **error-cycle budget `<= 2%` instead of zero-tolerance**, and **required venues served from stale mappings cannot pass**);
    - CLI flags `--max-duration-s`, `--max-regular-p95-s`, `--required-cex-venues`, `--min-cex-verified-ratio`, `--max-error-cycle-ratio`, `preflight --required-venues`;
    - `ARB_MONITOR__AGGREGATORS__COINGECKO_API_KEY` optional Demo key;
    - Daily Parquet compaction CLI (`python -m arb_monitor.storage.compaction`);
    - `data/mapping/mapping_freshness.json` sidecar semantics (runtime artifact under git-ignored `data/`, safe to delete, missing = assume fresh);
    - `GET /api/v1/status` new `stage_timings_s` & `health_status` fields;
    - Link to [M1 Closure & M2 Core Hardening Design](docs/superpowers/specs/2026-11-28-arb-monitor-m1-close-and-m2-hardening-design.md).

- [ ] **Step 2: Run full regression test suite and all offline CLI smoke checks**
  Run:
  ```powershell
  $env:PYTHONPATH="E:/arbitrage/src"
  & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
  & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json
  & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --print-table --data-dir .tmp-pytest/m1_close_smoke
  & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir .tmp-pytest/m1_close_smoke --hours 72 --output .tmp-pytest/m1_close_smoke/report.md
  & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.storage.compaction --data-dir .tmp-pytest/m1_close_smoke --dry-run --json
  ```
  Expected:
  - Full `pytest` passes (`0 failed`, `0 skipped`).
  - `preflight --offline --json` outputs valid JSON with zero secrets.
  - `main --once --dry-run` writes `latest_candidates.json` containing `stage_timings_s` and `health_status`.
  - `report` writes Markdown showing `Regular Cycle p95 Limit (s) | 45.0`, `Required CEX Coverage (binance)`, an `Error Cycles` row in the runtime table, and `Error Cycle Budget <= 2.0%`.
  - `compaction --dry-run --json` exits `0` with valid JSON.

- [ ] **Step 3: Commit documentation sync**
  ```bash
  git add README.md docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md
  git commit -m "docs: align README and Phase 3 roadmap with 45s p95 Binance-first M1 gate and M2 core hardening"
  ```

- [ ] **Step 4: Operator Live 24h Verification Runbook (Post-Merge)**
  1. Export read-only `ARB_MONITOR_CEX_BINANCE_API_KEY` / `API_SECRET` (plus optional `ARB_MONITOR__AGGREGATORS__COINGECKO_API_KEY` and Telegram/Feishu webhook env vars) and verify:
     ```powershell
     & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.local.yaml --strict --required-venues binance
     ```
  2. Start 24h shadow run with console & stage timings enabled:
     ```powershell
     & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --config config/settings.local.yaml --data-dir data/m1_24h --max-duration-s 86400 --serve
     ```
  3. Generate final calibration report and verify `Exit Gate Passed: True`:
     ```powershell
     & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir data/m1_24h --hours 25 --output reports/m1_shadow_24h_report.md
     ```
  4. Confirm real non-false-positive `TIER_A`/`TIER_B` candidates & granular reject breakdown -> **Unlock Phase 3 M3 (Paper-Execution Drift Simulator)**.
