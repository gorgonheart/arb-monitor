# Phase 3 Milestone 1 (Shadow Live Calibration & Telemetry) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes Tasks 1–5 via TDD in `conda alpha311`; a fresh acceptance conversation performs code review and final verification.

**Goal:** Deliver Phase 3 Milestone 1 (M1) capabilities so `arb-monitor` can run a 24–72h authenticated read-only live shadow run with broken DEX pool pre-filtering, `Stage2EdgeCache` hit/miss & `cycle_telemetry` Parquet persistence, a read-only preflight checker, and an automated DuckDB calibration report CLI.

**Architecture:** Extends Phase 2 (`6b566e9`) without modifying existing Parquet schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`) or CLI flags. Adds per-CEX read-only env credential hydration in `config.py`, pure Stage 1 dust/outlier pool filtering in `engine/sanity_guard.py`, `Stage2EdgeCache` hit/miss counters + Hive-partitioned `cycle_telemetry` sink/repository persistence, and two read-only diagnostic CLIs under `src/arb_monitor/diagnostics/` (`preflight.py` and `report.py`).

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `pydantic 2.11`, `pydantic-settings`, `polars 1.36`, `pyarrow 17.0`, `duckdb 2.0`, `fastapi`, `rich`, `structlog`, `pytest`, `pytest-asyncio` (all pre-installed in `alpha311` — zero `pip install`).

**Spec:** [docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md](../specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md)

## Global Constraints

- **Observation-Only Invariant**: Zero private keys, zero trading/withdrawal write calls. CEX API keys hydrated by M1 are strictly read-only metadata credentials (`fetch_currencies`).
- **Zero Secret Leakage**: CEX `api_key`, `api_secret`, `password`, `llm.api_key`, `search_api_key`, and webhook tokens MUST NEVER appear in logs, CLI output, JSON snapshots, Parquet files, or `/api/v1/*` responses.
- **Repository & Environment Isolation**:
  - Working repository root: `E:/arbitrage` (NEVER modify files or run `git` outside `E:/arbitrage`).
  - Python interpreter: `C:/Users/Administrator/miniconda3/envs/alpha311/python.exe` (NEVER run `pip install`).
  - Standard pytest command from `E:/arbitrage`:
    ```powershell
    $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
    ```
- **Backward Compatibility**: All 61 existing Phase 1–2 tests MUST pass without regressions.
- **Canonical M1 Constants**:
  - `min_sane_price_usd = 1e-12`, `max_stage1_dex_cex_price_ratio = 100.0`.
  - Per-CEX env var format: `ARB_MONITOR_CEX_{VENUE_ID_UPPER}_API_KEY`, `_API_SECRET`, `_PASSWORD`.
  - M1 Exit Criteria thresholds: `min_shadow_hours = 24.0`, `max_regular_cycle_p95_s = 15.0`, `min_verified_cexs = 3`, `min_cex_verified_ratio = 0.80`.

## Review Focus

1. **Secret Leakage in Preflight / API / Logs** — When `ARB_MONITOR_CEX_BINANCE_API_KEY="sk-live-secret-123"` is set, neither `preflight.py --json`, `GET /api/v1/status`, nor `latest_candidates.json` may contain the substring `"sk-live-secret-123"` (pinned in Task 1 & Task 4 tests).
2. **Over-Filtering Legitimate Split Suspects (`~10x`)** — `filter_noisy_stage1_quotes` must drop `1.875e-18` broken pools (`> 100x` deviation from CEX median) while preserving `NFLXON` (`9.74x` split suspect, `< 100x`) so Stage 2 still audits and quarantines it as `CORP_ACTION_SPLIT_SUSPECT` (pinned in Task 2 tests).
3. **Pure Cross-Chain DEX-DEX Tokens Without CEX Quotes** — A token with zero CEX quotes and two valid DEX quotes (`$1.00` on Base, `$1.30` on Arbitrum) must NOT be dropped by the DEX-vs-CEX median check in `filter_noisy_stage1_quotes` (pinned in Task 2 tests).
4. **Edge Cache Hit-Rate Accuracy When Zero Paths Run** — On a quiet cycle with `0` Stage 1 paths (`hits=0, misses=0`), `Stage2EdgeCache.hit_rate` must return `0.0` without `ZeroDivisionError`, and `cycle_telemetry` must still persist cleanly (pinned in Task 3 tests).
5. **Cold-Start / Partial Data Report Resilience** — Running `arb_monitor.diagnostics.report` against an empty `data_dir` or a directory with only `cycle_telemetry` (no `candidate_packets` yet) must succeed with exit code `0`, zero DuckDB errors, and `m1_exit_passed = False` (pinned in Task 4 tests).

---

## File Structure

- **Modify**: `.gitignore`, `config/settings.example.yaml`, `src/arb_monitor/config.py`
- **Modify**: `src/arb_monitor/engine/sanity_guard.py`, `src/arb_monitor/engine/__init__.py`
- **Modify**: `src/arb_monitor/models/handoff.py`, `src/arb_monitor/models/__init__.py`
- **Modify**: `src/arb_monitor/storage/sink.py`, `src/arb_monitor/storage/repository.py`, `src/arb_monitor/pipeline.py`, `src/arb_monitor/ui/server.py`
- **Create**: `src/arb_monitor/diagnostics/__init__.py`, `src/arb_monitor/diagnostics/preflight.py`, `src/arb_monitor/diagnostics/report.py`
- **Modify**: `README.md`
- **Create Tests**:
  - `tests/unit/test_m1_credentials_and_noise_filter.py`
  - `tests/unit/test_m1_telemetry_and_cache.py`
  - `tests/unit/test_m1_diagnostics_cli.py`

---

### Task 1: Read-Only CEX Env Hydration, Secret Hygiene & M1 Config Knobs

**Files:**
- Modify: `.gitignore`, `config/settings.example.yaml`, `src/arb_monitor/config.py`
- Test: `tests/unit/test_m1_credentials_and_noise_filter.py`

**Interfaces:**
- Produces in `config.py`:
  - `hydrate_cex_credentials_from_env(cexs: list[CEXVenueConfig], environ: Mapping[str, str] | None = None) -> list[CEXVenueConfig]`
  - `AppSettings.from_yaml(path: Path)` automatically applies `hydrate_cex_credentials_from_env` to loaded `cexs`.
  - `ThresholdsConfig.min_sane_price_usd: float = 1e-12`
  - `ThresholdsConfig.max_stage1_dex_cex_price_ratio: float = 100.0`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_m1_credentials_and_noise_filter.py`**

```python
from pathlib import Path
from arb_monitor.config import AppSettings, hydrate_cex_credentials_from_env


def test_cex_env_hydration_overrides_specific_venue_only(monkeypatch):
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "ro-bin-key")
    monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_SECRET", "ro-bin-sec")
    monkeypatch.setenv("ARB_MONITOR_CEX_OKX_PASSWORD", "ro-okx-pass")

    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    by_id = {c.id: c for c in settings.cexs}
    assert by_id["binance"].api_key == "ro-bin-key"
    assert by_id["binance"].api_secret == "ro-bin-sec"
    assert by_id["okx"].password == "ro-okx-pass"
    assert by_id["gate"].api_key is None
    assert settings.thresholds.min_sane_price_usd == 1e-12
    assert settings.thresholds.max_stage1_dex_cex_price_ratio == 100.0


def test_gitignore_protects_local_settings_and_env():
    gi = Path(".gitignore").read_text(encoding="utf-8")
    assert "config/settings.local.yaml" in gi
    assert ".env" in gi
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_credentials_and_noise_filter.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL (`ImportError: cannot import name 'hydrate_cex_credentials_from_env'`)

- [ ] **Step 3: Implement `hydrate_cex_credentials_from_env`, update `AppSettings.from_yaml`, `ThresholdsConfig`, `config/settings.example.yaml`, and `.gitignore`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_credentials_and_noise_filter.py tests/unit/test_phase2_models_and_config.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add .gitignore config/settings.example.yaml src/arb_monitor/config.py tests/unit/test_m1_credentials_and_noise_filter.py
git commit -m "feat(m1): add per-CEX read-only env credential hydration and secret gitignore rules"
```

---

### Task 2: Stage 1 Broken/Dust DEX Pool Pre-Filter

**Files:**
- Modify: `src/arb_monitor/engine/sanity_guard.py`, `src/arb_monitor/engine/__init__.py`
- Test: `tests/unit/test_m1_credentials_and_noise_filter.py`

**Interfaces:**
- Consumes: `CoarseQuote`, `ThresholdsConfig.min_sane_price_usd`, `ThresholdsConfig.max_stage1_dex_cex_price_ratio`.
- Produces in `engine/sanity_guard.py`:
  - `filter_noisy_stage1_quotes(quotes: Sequence[CoarseQuote], *, min_sane_price_usd: float = 1e-12, max_dex_cex_price_ratio: float = 100.0) -> tuple[list[CoarseQuote], int]`

- [ ] **Step 1: Add failing unit tests to `tests/unit/test_m1_credentials_and_noise_filter.py`**

Pin 3 behaviors:
1. Broken Uniswap v4 dust pool (`price_usd = 1.875e-18`) alongside CEX `$0.073` is dropped (`dropped == 1`).
2. `150x` DEX outlier (`$15.0` DEX vs `$0.10` CEX median) is dropped (`dropped == 1`), whereas `9.74x` tokenized stock split suspect (`NFLXON` `$60.25` vs `$587.06`) is **preserved** so Stage 2 still audits and quarantines it.
3. Pure cross-chain DEX-DEX asset with zero CEX quotes (`$1.00` Base, `$1.30` Arb) is preserved (`dropped == 0`).

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_credentials_and_noise_filter.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL (`ImportError: cannot import name 'filter_noisy_stage1_quotes'`)

- [ ] **Step 3: Implement `filter_noisy_stage1_quotes` in `src/arb_monitor/engine/sanity_guard.py` and export it in `src/arb_monitor/engine/__init__.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_credentials_and_noise_filter.py tests/unit/test_dynamic_mapping_and_sanity_guard.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/engine/sanity_guard.py src/arb_monitor/engine/__init__.py tests/unit/test_m1_credentials_and_noise_filter.py
git commit -m "feat(m1): add Stage 1 dust and extreme-outlier DEX pool pre-filter"
```

---

### Task 3: `Stage2EdgeCache` Hit/Miss Instrumentation, `cycle_telemetry` Persistence & Status API

**Files:**
- Modify: `src/arb_monitor/models/handoff.py`, `src/arb_monitor/models/__init__.py`
- Modify: `src/arb_monitor/storage/sink.py`, `src/arb_monitor/storage/repository.py`
- Modify: `src/arb_monitor/pipeline.py`, `src/arb_monitor/ui/server.py`
- Test: `tests/unit/test_m1_telemetry_and_cache.py`

**Interfaces:**
- Consumes: `filter_noisy_stage1_quotes` (Task 2), `BufferedParquetSink`, `DuckDBRepository`, `Stage2EdgeCache`.
- Produces in `models/handoff.py`:
  - `CycleTelemetryRecord` (exact fields from Spec §3.3).
  - `HandoffCycleSnapshot` extended with `is_discovery_cycle: bool = False`, `stage1_noise_pools_filtered: int = 0`, `edge_cache_hit_rate: float = 0.0`, `collector_error_count: int = 0`, `wallet_verified_by_venue: dict[str, float] = Field(default_factory=dict)`.
- Produces in `storage/sink.py`:
  - `CYCLE_TELEMETRY_ARROW_SCHEMA`
  - `BufferedParquetSink.enqueue_cycle_telemetry(record: CycleTelemetryRecord) -> None`
  - `BufferedParquetSink.peek_cycle_telemetry() -> list[dict[str, Any]]`
- Produces in `storage/repository.py`:
  - `DuckDBRepository.query_cycle_telemetry(hours: float = 72.0, limit: int = 10000) -> pl.DataFrame`
- Produces in `pipeline.py`:
  - `Stage2EdgeCache.hits: int`, `Stage2EdgeCache.misses: int`, `Stage2EdgeCache.hit_rate: float`.
  - `MonitorPipeline.run_cycle()` applies `filter_noisy_stage1_quotes`, tracks `_last_cycle_was_discovery` & `collector_error_count`, enqueues `CycleTelemetryRecord`, and populates the new `HandoffCycleSnapshot` fields.
- Produces in `ui/server.py`:
  - `GET /api/v1/status` includes `is_discovery_cycle`, `stage1_noise_pools_filtered`, `edge_cache_hit_rate`, `collector_error_count`, `wallet_verified_by_venue`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_m1_telemetry_and_cache.py`**

Pin:
1. `Stage2EdgeCache` with `0` hits/misses returns `hit_rate == 0.0`; with `3` hits and `2` misses returns `0.6`.
2. `BufferedParquetSink.enqueue_cycle_telemetry` + `flush_all()` writes Hive-partitioned `timeseries/cycle_telemetry/dt=.../*.parquet`, and `DuckDBRepository.query_cycle_telemetry(hours=72)` unions unflushed buffer + disk Parquet cleanly.
3. Running `FixturePipelineFactory` on `recorded_multihop_bundle.json` (2 cycles) writes `cycle_telemetry` rows with `edge_cache_hits >= 1`, `wallet_verified_by_venue` populated, and `GET /api/v1/status` exposes the new telemetry fields without any secret keys.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_telemetry_and_cache.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `CycleTelemetryRecord`, `CYCLE_TELEMETRY_ARROW_SCHEMA`, `DuckDBRepository.query_cycle_telemetry`, `Stage2EdgeCache` counters, `MonitorPipeline` wiring, and `/api/v1/status` updates**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_telemetry_and_cache.py tests/integration/test_phase2_multihop_pipeline.py tests/unit/test_console_api_and_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/models/ src/arb_monitor/storage/ src/arb_monitor/pipeline.py src/arb_monitor/ui/server.py tests/unit/test_m1_telemetry_and_cache.py
git commit -m "feat(m1): instrument Stage2EdgeCache hit rate and persist cycle_telemetry Parquet"
```

---

### Task 4: Read-Only Preflight CLI & Automated 72h DuckDB Calibration Report CLI

**Files:**
- Create: `src/arb_monitor/diagnostics/__init__.py`, `src/arb_monitor/diagnostics/preflight.py`, `src/arb_monitor/diagnostics/report.py`
- Test: `tests/unit/test_m1_diagnostics_cli.py`

**Interfaces:**
- Consumes: `AppSettings`, `DuckDBRepository`, `load_mapping_parquet`, `CycleTelemetryRecord`, `ExecutionCandidatePacket`.
- Produces in `diagnostics/preflight.py`:
  - `VenuePreflightStatus(BaseModel)`: `venue_id: str`, `enabled: bool`, `has_api_key: bool`, `has_api_secret: bool`, `has_password: bool`, `proxy_configured: bool`, `live_currencies_verified: int | None = None`, `error: str | None = None`.
  - `PreflightReport(BaseModel)`: `config_path: str`, `observation_only: bool = True`, `venues: list[VenuePreflightStatus]`, `llm_ready: bool`, `search_ready: bool`, `webhook_ready: bool`, `warnings: list[str]`.
  - `async def run_preflight(settings: AppSettings, *, config_path: Path, offline: bool = False) -> PreflightReport`
  - CLI entrypoint `python -m arb_monitor.diagnostics.preflight --config ... [--offline] [--json] [--strict]`.
- Produces in `diagnostics/report.py`:
  - `M1ExitGateStatus(BaseModel)`: `passed: bool`, `span_hours_ok: bool`, `regular_cycle_p95_ok: bool`, `wallet_coverage_ok: bool`, `zero_fatal_errors_ok: bool`, `reasons: list[str]`.
  - `ShadowRunReport(BaseModel)`: `generated_at: datetime`, `data_dir: str`, `window_hours: float`, `total_cycles: int`, `observed_span_hours: float`, `regular_cycle_p50_s: float`, `regular_cycle_p95_s: float`, `discovery_cycle_max_s: float`, `avg_edge_cache_hit_rate: float`, `total_noise_pools_filtered: int`, `total_collector_errors: int`, `wallet_verified_by_venue: dict[str, dict[str, float | int]]`, `tier_counts: dict[str, int]`, `top_hard_reject_reasons: dict[str, int]`, `top_dislocation_flags: dict[str, int]`, `ai_verdict_counts: dict[str, int]`, `score_quantiles: dict[str, float]`, `profit_quantiles_usd: dict[str, float]`, `top_candidates: list[dict[str, Any]]`, `calibration_recommendations: list[str]`, `exit_gate: M1ExitGateStatus`.
  - `generate_shadow_run_report(data_dir: Path, *, hours: float = 72.0) -> ShadowRunReport`
  - `render_shadow_report_markdown(report: ShadowRunReport) -> str`
  - CLI entrypoint `python -m arb_monitor.diagnostics.report --data-dir data --hours 72 [--output reports/m1_shadow_report.md] [--json]`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_m1_diagnostics_cli.py`**

Pin:
1. `run_preflight(..., offline=True)` with `ARB_MONITOR_CEX_BINANCE_API_KEY="super-secret-xyz"` reports `has_api_key=True`, `llm_ready=False`, and `report.model_dump_json()` does NOT contain `"super-secret-xyz"`.
2. `generate_shadow_run_report(empty_dir)` succeeds with `total_cycles == 0`, `exit_gate.passed is False`, and `render_shadow_report_markdown(report)` renders valid Markdown with all 5 sections.
3. `generate_shadow_run_report(populated_dir)` (seeded with 26 hours of synthetic `cycle_telemetry`, 3 CEXs `>= 85%` verified in `asset_mapping.parquet`, and `candidate_packets` containing `TIER_A`, `QUARANTINED`, `REJECTED`) computes exact `regular_cycle_p95_s < 15.0`, `wallet_coverage_ok is True`, `exit_gate.passed is True`, and populates `top_hard_reject_reasons`, `score_quantiles`, and `calibration_recommendations`.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_diagnostics_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL (`ModuleNotFoundError: No module named 'arb_monitor.diagnostics'`)

- [ ] **Step 3: Implement `diagnostics/__init__.py`, `diagnostics/preflight.py`, and `diagnostics/report.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_diagnostics_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/diagnostics/ tests/unit/test_m1_diagnostics_cli.py
git commit -m "feat(m1): add read-only preflight checker and DuckDB shadow-run calibration report CLI"
```

---

### Task 5: Documentation & End-to-End M1 Verification

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Update `README.md` with Phase 3 Roadmap links, per-CEX read-only env vars (`ARB_MONITOR_CEX_*`), Preflight CLI, and Shadow-Run Calibration Report CLI usage**

- [ ] **Step 2: Run full test suite and offline CLI smoke checks**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --print-table --data-dir .tmp-pytest/m1_smoke
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir .tmp-pytest/m1_smoke --hours 72 --output .tmp-pytest/m1_smoke/report.md
```
Expected: All unit + integration tests PASS; `preflight` outputs valid JSON with zero secrets; `main --dry-run` writes `cycle_telemetry` + `candidate_packets` + `latest_candidates.json`; `report` writes `.tmp-pytest/m1_smoke/report.md` with exit code `0`.

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs(m1): document read-only CEX env keys, preflight CLI, and shadow-run calibration report"
```
