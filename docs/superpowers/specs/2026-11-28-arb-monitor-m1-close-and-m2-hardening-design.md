# Web3 Cross-Venue Arbitrage Monitor — Phase 3 M1 Exit-Gate Closure & M2 Core Hardening Design

> **Date**: `2026-11-28`
> **Repository**: `E:/arbitrage` (`gorgonheart/arb-monitor`)
> **Baseline**: Commit `109c6ec` (`docs(reports): publish M1 shadow-run calibration and 8h exit-gate reports`)
> **Related Plan**: [docs/superpowers/plans/2026-11-28-arb-monitor-m1-close-and-m2-hardening.md](../plans/2026-11-28-arb-monitor-m1-close-and-m2-hardening.md)
> **Execution Split**: `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes Tasks 1–7 via TDD in `conda alpha311`; a fresh acceptance conversation performs independent code review and final verification.

---

## 1. Intent, Empirical Findings & User Rulings

An 8-hour live shadow run (`reports/m1_shadow_8h_report.md`, 466 cycles, `2026-11-28`) verified end-to-end stability with `0` reported crashes, while exposing **6 concrete engineering bottlenecks** that block a clean 24h+ M1 Exit Gate and 7×24 unattended operation:

1. **M1 Gate Misaligned with Pragmatic Rollout**:
   - The original M1 gate required `>= 3` traditional CEXs at `>= 80%` verified coverage and `regular_cycle_p95_s < 15.0s`.
   - In the 8h live run, `regular_cycle_p50_s = 39.26s`, `regular_cycle_p95_s = 72.50s`, `discovery_cycle_max_s = 237.86s`, and only `binance` had live authenticated read-only wallet verification (`100%` quoted-asset executability).
   - All 18 `TIER_A_TRIAL_EXEC` rows were `SNDKB` 8x tokenized-stock unit mismatches (subsequently quarantined in `ead1e54`). Excluding `SNDKB`, real `TIER_A = 0`, `TIER_B = 4`, `REJECTED = 1,608`.
2. **Stage 0 Rebuild Wipes Healthy Venues on Partial Failure**:
   - `okx`, `gate`, and `mexc` disappeared completely from `asset_mapping.parquet` after CoinGecko HTTP 429 during Stage 0 rebuild because `refresh_mappings_if_due` overwrites the Parquet file wholesale.
3. **Unbounded DuckDB Full-History Parquet Scans**:
   - `DuckDBRepository._open_table_connection()` loads `sorted(table_dir.rglob("*.parquet"))` across all historical `dt=` partitions on every Stage 2 `query_route_stability()` call (up to 25 times/cycle), with no daily Parquet compaction. Over 24h–7d runs, query latency and file counts grow linearly without bound.
4. **Redundant Per-Cycle GoPlus Fetches & Discovery-Cycle Persistence Reset**:
   - `Stage2EdgeCache` only memoizes within a single cycle, re-fetching slow-changing GoPlus contract reports every minute.
   - `max_cycle_gap_s = 180.0s` is shorter than observed discovery cycles (`237.86s`), falsely resetting `consecutive_duration_min` back to `1` right after discovery passes.
   - There is no per-stage wall-clock timing breakdown to attribute latency across Stage 0, Stage 1 CEX/DEX, Graph, Stage 2 Edge Prefetch, Stage 2 Sim, and Stage 3.
5. **Stage 1 Raw-Spread Quota Starvation & Opaque Stage 2 Reject Buckets**:
   - `path_graph.py` truncates Stage 1 candidates to `max_paths = 25` strictly by `coarse_net_spread_pct`, allowing extreme-spread thin/broken pools to crowd out liquid 15%–35% opportunities.
   - `engine/scoring.py` collapses all `optimal_size_usd <= 0.0` paths into a single generic `"insufficient_liquidity"` reason, hiding exact `multihop_sim.py` reasons (`no_bridge_route`, `insufficient_dex_liquidity`, `below_min_withdraw`, `insufficient_buy_liquidity`, `insufficient_sell_liquidity`).
6. **Silent Multi-Hour Collector Outages**:
   - On 2026-11-28 (`02:14–06:01`), DexScreener tripped its circuit breaker and returned 0 DEX quotes for 240 consecutive cycles (~4 hours) without emitting any operator alert.

### Locked User Rulings (`2026-11-28`)

- **Ruling #1 (Latency SLO)**: Actively optimize cycle p95 latency (DuckDB partition pruning + cross-cycle GoPlus TTL cache + per-stage latency profiling), while updating the pragmatic M1 regular-cycle p95 gate default to **`45.0s`** (`MAX_REGULAR_CYCLE_P95_S = 45.0`, overridable via `--max-regular-p95-s`).
- **Ruling #2 (Binance-First M1 CEX Gate)**: Remove the mandatory `>= 3` CEXs and `>= 80%` threshold from the default M1 Exit Gate. Focus first on **`binance`** (`DEFAULT_REQUIRED_CEX_VENUES = ("binance",)`, `MIN_CEX_VERIFIED_RATIO = 0.0`, requiring `binance` to be present as `venue_class == "CEX"` with `> 0` verified quoted assets). Keyless `HYBRID_DEX` venues (`hyperliquid`, `aster`, `backpack`) MUST still never satisfy the CEX gate. Keep multi-CEX / ratio tightening available via CLI flags (`--required-cex-venues`, `--min-cex-verified-ratio`).
- **Ruling #3 (Gradual Refactoring Boundary)**: Extract only the newly enhanced modules (`engine/edge_cache.py`, `storage/compaction.py`, `ops/health.py`) cleanly without breaking existing imports, Parquet schemas, or unit/integration test contracts.
- **Ruling #4 (Error Budget Instead of Zero-Tolerance, review 2026-11-28 09:05)**: `zero_fatal_errors_ok` currently evaluates `total_collector_errors == 0` (`report.py:334`), which no live run can satisfy: the 8h run logged `Total Collector Errors = 0` only because the empty-DEX-coverage counter landed *after* that process started (`0bd01a3`, `00:33`), while the `02:14–06:01` DexScreener breaker outage spanned **228 cycles**. Under current code the same outage would record 228 error cycles and fail the gate; a single transient CoinGecko hiccup would fail it too. Replace the boolean with an **error-cycle budget**: `error_cycle_ratio <= max_error_cycle_ratio` (default `0.02`, CLI `--max-error-cycle-ratio`), computed from per-cycle `collector_error_count` in `cycle_telemetry`. `total_cycles == 0` remains a hard fail. The `zero_fatal_errors_ok` field name is **retained** (backward-compatible symbol, existing tests) but now means "error budget respected"; the report additionally exposes `error_cycle_ratio` and `max_error_cycle_ratio` so the verdict is auditable.
- **Ruling #5 (Stale Mapping Must Not Fake-Verify, review 2026-11-28 09:05)**: Stale-while-revalidate (Task 2) preserves old `asset_mapping.parquet` rows, and `_compute_wallet_coverage` (`report.py:138-154`) grades `wallet_status_verified` straight off that file with no notion of freshness. Under Binance-first this is harmless, but a strict `--required-cex-venues binance,okx,gate --min-cex-verified-ratio 0.8` run would read last rebuild's verification for `okx`/`gate` and pass on stale data. The pipeline MUST persist preserved-stale venue names to a sidecar `data/mapping/mapping_freshness.json` (no Parquet schema change — Anti-Goal), and the report MUST fail any **required** venue whose mapping came from stale data, marking it in the coverage table.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
- **G1 (Ruling-Aligned M1 Gate & Preflight)**: Update `diagnostics/report.py` (`45s` p95 default, Binance-first CEX gate with optional multi-CEX CLI overrides, **2% error-cycle budget** per Ruling #4, **stale-mapping rejection for required venues** per Ruling #5) and add `--required-venues` to `diagnostics/preflight.py` so Binance-first operators can run strict preflight cleanly.
- **G2 (Stage 0 Stale-While-Revalidate Venue Preservation)**: Never wipe previously healthy CEX venues from `asset_mapping.parquet` when a rebuild suffers CoinGecko 429 or transient errors; persist preserved venue names to `data/mapping/mapping_freshness.json` so the exit gate can refuse to grade stale rows (Ruling #5); support optional CoinGecko Demo API key via `ARB_MONITOR__AGGREGATORS__COINGECKO_API_KEY`.
- **G3 (Bounded-Time DuckDB Queries & Daily Compaction)**: Add Hive `dt=YYYY-MM-DD` partition pruning to `DuckDBRepository` and provide an atomic daily Parquet compaction utility/CLI (`storage/compaction.py`) that never modifies today's active partition.
- **G4 (Cross-Cycle GoPlus TTL Cache, Latency Profiling & 300s Cycle Gap)**: Extract `Stage2EdgeCache` + add persistent `GoPlusTTLCache` (`3600s` TTL) in `engine/edge_cache.py`, instrument per-stage cycle wall-clock timings (`stage_timings_s`), and raise `ThresholdsConfig.max_cycle_gap_s` to `300.0s`.
- **G5 (Liquidity-Aware Stage 1 Ranking & Granular Stage 2 Attribution)**: Prevent noisy/thin high-spread tokens from starving Stage 2 (`<= 3` paths per token + spread-capped liquidity-weighted ranking) and propagate exact `multihop_sim.py` `infeasible_reason` codes into `RiskProfile.hard_reject_reasons` and calibration reports.
- **G6 (Operational Health & Circuit-Breaker Alerting)**: Add `ops/health.py` + `WebhookNotifier.dispatch_system_alert` to alert within 3 cycles on DEX outages, open circuit breakers, or missing `required_cex_venues` (Binance-first), with cooldown suppression and recovery notifications.

### Non-Goals
- No M3 paper-execution drift simulator yet (unlocked immediately after the clean 24h Binance-first M1 exit gate passes).
- No new exchanges (`Bybit`, `Bitget`) or Ethereum mainnet (`eip155:1`) activation in this iteration.
- No OS-level daemon/systemd/NSSM wrapper scripts yet.

### Anti-Goals
- **NEVER** break the Observation-Only invariant (zero private keys, zero trade/withdraw execution calls).
- **NEVER** break existing Hive Parquet table schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`) or invalidate existing Parquet files on disk.
- **NEVER** leak `coingecko_api_key`, CEX keys, LLM keys, or webhook tokens in logs, health alerts, `/api/v1/*`, or CLI JSON output.
- **NEVER** allow `HYBRID_DEX` venues to satisfy the CEX M1 exit gate.
- **NEVER** run `pip install` or modify `conda alpha311`.

---

## 3. Detailed Component Contracts

### 3.1 M1 Exit Gate & Preflight Realignment (`diagnostics/report.py`, `diagnostics/preflight.py`)

#### `src/arb_monitor/diagnostics/report.py`
- Updated module constants:
  - `MIN_SHADOW_HOURS = 24.0`
  - `MAX_REGULAR_CYCLE_P95_S = 45.0` *(Ruling #1)*
  - `DEFAULT_REQUIRED_CEX_VENUES: tuple[str, ...] = ("binance",)` *(Ruling #2)*
  - `MIN_CEX_VERIFIED_RATIO = 0.0` *(Ruling #2)*
  - `MIN_VERIFIED_CEXS = 1` *(retained for symbol backward compatibility)*
  - `MAX_ERROR_CYCLE_RATIO = 0.02` *(Ruling #4 — 2% of cycles may carry `collector_error_count > 0`)*
- Extend `ShadowRunReport` with backward-compatible defaults:
  - `regular_p95_limit_s: float = MAX_REGULAR_CYCLE_P95_S`
  - `required_cex_venues: list[str] = Field(default_factory=lambda: list(DEFAULT_REQUIRED_CEX_VENUES))`
  - `min_cex_verified_ratio: float = MIN_CEX_VERIFIED_RATIO`
  - `max_error_cycle_ratio: float = MAX_ERROR_CYCLE_RATIO`
  - `error_cycle_ratio: float = 0.0` *(observed: `cycles_with_errors / total_cycles`, `0.0` when `total_cycles == 0`)*
  - `error_cycles: int = 0`
  - `stale_required_venues: list[str] = Field(default_factory=list)`
- Extend `generate_shadow_run_report`:
  ```python
  def generate_shadow_run_report(
      data_dir: Path,
      *,
      hours: float = 72.0,
      max_regular_p95_s: float = MAX_REGULAR_CYCLE_P95_S,
      required_cex_venues: Sequence[str] = DEFAULT_REQUIRED_CEX_VENUES,
      min_cex_verified_ratio: float = MIN_CEX_VERIFIED_RATIO,
      max_error_cycle_ratio: float = MAX_ERROR_CYCLE_RATIO,
  ) -> ShadowRunReport:
  ```
- **Required CEX Coverage Gate Evaluation**:
  - Normalize `req_venues = [v.strip().lower() for v in required_cex_venues if v and v.strip()]`.
  - Build lowercase lookup `coverage_by_venue = {k.lower(): v for k, v in wallet_verified_by_venue.items()}`.
  - Load `base_dir / "mapping" / "mapping_freshness.json"` if present (`{"stale_venues": [...], "ts": "<iso>"}`) and build `stale_set = {v.strip().lower() for v in payload.get("stale_venues", [])}`; a missing or malformed sidecar means `stale_set == set()` (never raises).
  - For each `venue` in `req_venues`:
    - Must exist in `coverage_by_venue`;
    - **Must NOT be in `stale_set`** *(Ruling #5 — a preserved-from-previous-rebuild venue cannot be graded as fresh verification; record it in `stale_required_venues`)*;
    - `str(stats.get("venue_class", "CEX")) == "CEX"` (blocks `HYBRID_DEX` inflation);
    - `quoted_total = int(stats.get("quoted_total", 0))`;
    - `eff_verified = int(stats.get("quoted_verified", 0)) if quoted_total > 0 else int(stats.get("verified", 0))`;
    - Passes iff `eff_verified > 0` and `float(stats.get("ratio", 0.0)) >= min_cex_verified_ratio`.
  - `wallet_coverage_ok = bool(req_venues) and len(missing_or_unverified_required) == 0`.
  - `stale_required_venues` is surfaced in `M1ExitGateStatus.reasons` (e.g. `"binance mapping is stale (preserved from previous rebuild); rerun Stage 0 before grading"`) and in the markdown coverage table as a `(stale)` marker.
- **Error Budget Gate Evaluation** *(Ruling #4)*:
  - `total_cycles = len(telemetry_rows)`; `error_cycles = sum(1 for r in telemetry_rows if int(r.get("collector_error_count", 0)) > 0)`.
  - `error_cycle_ratio = round(error_cycles / total_cycles, 4) if total_cycles > 0 else 0.0`.
  - `zero_fatal_errors_ok = total_cycles > 0 and error_cycle_ratio <= max_error_cycle_ratio`.
  - When the budget is exceeded, `M1ExitGateStatus.reasons` reports the concrete numbers (`"{error_cycles}/{total_cycles} cycles ({ratio:.1%}) carried collector errors, budget {max:.1%}"`) so the operator can tell a 4-hour outage from a one-cycle blip without re-reading Parquet.
- Extend CLI `build_arg_parser()`:
  - `--max-regular-p95-s` (default `45.0`)
  - `--required-cex-venues` (default `"binance"`, comma-separated)
  - `--min-cex-verified-ratio` (type `float`, default `0.0`)
  - `--max-error-cycle-ratio` (type `float`, default `0.02`)
- Update `render_shadow_report_markdown()`:
  - Section 1 adds `| Error Cycles (collector_error_count > 0) | {error_cycles} / {total_cycles} ({error_cycle_ratio:.1%}) |` right after `Total Collector Errors`.
  - Section 5 displays `- **Regular Cycle p95 < {report.regular_p95_limit_s:.0f}s**: ...`, `- **Required CEX Coverage ({', '.join(report.required_cex_venues)})**: ...`, and `- **Error Cycle Budget <= {report.max_error_cycle_ratio:.1%}**: ...` (the `zero_fatal_errors_ok` line is relabelled, not removed).
  - The coverage table appends ` (stale)` to any venue listed in `stale_required_venues`.

#### `src/arb_monitor/diagnostics/preflight.py`
- Add CLI flag `--required-venues` (optional comma-separated string, default `None`).
- Update `_strict_passed(report: PreflightReport, *, offline: bool, required_venues: Sequence[str] | None = None) -> bool`:
  - If `required_venues` is provided and non-empty:
    - Normalize to lowercase set `req_set`.
    - Build `by_id = {v.venue_id.lower(): v for v in report.venues}`.
    - Every venue in `req_set` must exist, have `enabled is True`, `error is None`, `has_api_key and has_api_secret` (when `requires_auth is True`), and `(live_currencies_verified or 0) > 0` (when `not offline`).
  - If `required_venues is None`: preserve exact existing behavior (checks every enabled venue).

---

### 3.2 Stage 0 Per-Venue Stale-While-Revalidate Merge (`config.py`, `mapping/sources.py`, `pipeline.py`)

- Add `coingecko_api_key: str | None = None` to `AggregatorsConfig` (`config.py`, `config/settings.example.yaml`).
- Update `fetch_coingecko_coins_list` and `fetch_coingecko_exchange_tickers` in `src/arb_monitor/mapping/sources.py` to accept optional `api_key: str | None = None`, passing `headers={"x-cg-demo-api-key": api_key}` when non-empty (never logging the key).
- Add pure helper in `src/arb_monitor/pipeline.py`:
  ```python
  def merge_mappings_preserving_missing_venues(
      fresh: Sequence[VenueAssetMapping],
      previous: Sequence[VenueAssetMapping],
      enabled_cex_ids: set[str],
  ) -> tuple[list[VenueAssetMapping], list[str]]:
  ```
  - Identifies enabled traditional CEX IDs present in `previous` but absent from `fresh`.
  - Preserves their `previous` CEX rows (and matching `(chain_id, contract_address)` DEX rows from `previous` if absent in `fresh`), deduplicated cleanly.
  - Returns `(merged_mappings, preserved_stale_venues)`.
- Update `MonitorPipeline.refresh_mappings_if_due` & `_audit_venue_coverage`:
  - Loads prior `self.mappings` (or existing `asset_mapping.parquet` on cold start) as `previous`.
  - Merges `fresh` with `previous` via `merge_mappings_preserving_missing_venues` before atomic `save_mapping_parquet`.
  - Audits `fresh` (pre-merge) against enabled CEXs:
    - Schedules bounded 15m retry (`_mapping_retry_after`, `_mapping_retry_budget`) whenever any enabled CEX was missing in `fresh`.
    - Increments `self._current_cycle_error_count += 1` if any enabled CEX has **zero rows even after merge** (preserves existing `test_missing_cex_venue_forces_a_bounded_mapping_retry`!), OR if any venue in `settings.ops.required_cex_venues` (default `["binance"]`) fell back to stale.
    - Non-required venues preserved from stale log `stage0_venue_preserved_stale` (warning) without poisoning `collector_error_count`.
- **Persist freshness sidecar** *(Ruling #5)*:
  - `src/arb_monitor/storage/sink.py` (or a small helper in `pipeline.py`) gains
    `write_mapping_freshness(path: Path, stale_venues: Sequence[str], ts: datetime) -> None` that atomically writes
    `data/mapping/mapping_freshness.json` as `{"stale_venues": [...sorted unique...], "ts": "<iso8601>"}` via `.tmp` + `os.replace`.
  - `refresh_mappings_if_due` calls it after every rebuild — including the **success-with-preserved-stale** path and the
    **fully successful** path (empty list), so a later healthy rebuild clears the marker instead of leaving last week's
    staleness pinned on the venue.
  - The sidecar is deliberately **not** a Parquet table: `asset_mapping.parquet` keeps its exact schema (Anti-Goal),
    and a missing sidecar degrades to "assume fresh", which only reproduces today's behaviour rather than failing closed.
  - `diagnostics/report.py` reads it read-only; a malformed sidecar logs a warning and is treated as empty.

---

### 3.3 DuckDB `dt=` Partition Pruning & Atomic Daily Parquet Compaction (`storage/repository.py`, `storage/compaction.py`)

#### `src/arb_monitor/storage/repository.py`
- Add pure helper `_list_pruned_parquet_files(table_dir: Path, *, min_dt: date | None = None, max_dt: date | None = None) -> list[Path]`:
  - Inspects `table_dir.iterdir()`. For directories named `dt=YYYY-MM-DD`, parses `part_dt = date.fromisoformat(d.name[3:])` and skips if `(min_dt and part_dt < min_dt) or (max_dt and part_dt > max_dt)`.
  - Preserves compatibility with any non-Hive `.parquet` files directly under `table_dir`.
- Extend `_open_table_connection(..., min_dt: date | None = None, max_dt: date | None = None)` to call `_list_pruned_parquet_files`.
- Apply pruning in query methods:
  - `query_route_stability`: `min_dt = (now_utc - timedelta(hours=2)).date()`, `max_dt = (now_utc + timedelta(days=1)).date()`.
  - `query_recent_price_trajectory`: `min_dt = (now_utc - timedelta(minutes=max(60, window_minutes * 2))).date()`, `max_dt = (now_utc + timedelta(days=1)).date()`.
  - `query_cycle_telemetry(hours=...)` & `query_cex_quoted_assets(hours=...)`: find latest `dt=` directory date (`latest_dt`); when `hours > 0.0` and `latest_dt is not None`, set `min_dt = latest_dt - timedelta(days=math.ceil(hours / 24.0) + 1)`.
  - `query_verified_anomalies` / `query_candidate_packets`: keep full scan when `hours` is unspecified so small/synthetic test fixtures with historical timestamps remain 100% compatible.

#### `src/arb_monitor/storage/compaction.py`
- Pydantic model `CompactionResult(table_name: str, dt: str, input_files: int, rows_written: int, output_path: str)`.
- Function:
  ```python
  def compact_completed_partitions(
      base_dir: Path,
      *,
      tables: Sequence[str] = (
          "coarse_quotes",
          "verified_anomalies",
          "candidate_packets",
          "cycle_telemetry",
      ),
      today_utc: date | None = None,
      min_files_to_compact: int = 2,
      dry_run: bool = False,
  ) -> list[CompactionResult]:
  ```
  - Strictly skips any `dt=` directory with `part_dt >= effective_today` (never touches today's active writer partition).
  - For any past `dt=` directory with `>= min_files_to_compact` `*.parquet` files:
    - Reads all input Parquet tables via `pyarrow.parquet.read_table`, concatenates (`pa.concat_tables(..., promote_options="default")`), writes `compact-{dt}-{epoch_ms}.parquet.tmp` (`compression="snappy"`), atomically `os.replace`s to `.parquet`, and only after replace succeeds removes the original input files.
- CLI entrypoint: `python -m arb_monitor.storage.compaction --data-dir data [--dry-run] [--json]`.

---

### 3.4 Cross-Cycle GoPlus TTL Cache, Stage Profiling & 300s Discovery Gap (`engine/edge_cache.py`, `pipeline.py`, `models/handoff.py`, `ui/server.py`)

- Extract `Stage2EdgeCache` from `pipeline.py` into `src/arb_monitor/engine/edge_cache.py` and re-export `Stage2EdgeCache` in `pipeline.py` (100% backward compatibility).
- Add `GoPlusTTLCache` in `src/arb_monitor/engine/edge_cache.py`:
  - `GoPlusTTLCache(ttl_s: float = 3600.0, max_entries: int = 4096)`
  - Key: `(chain_id: str, norm_contract: str)`
  - Caches non-`None` `SecurityReport` objects (never caches transient network failures returning `None`, so failed lookups retry next cycle).
  - Exposes `get(key, now_mono=None) -> tuple[bool, SecurityReport | None]`, `put(key, report, now_mono=None)`, `hits`, `misses`, `size`.
  - Evicts oldest inserted entry when exceeding `max_entries`.
- Config updates (`src/arb_monitor/config.py`, `config/settings.example.yaml`):
  - `ThresholdsConfig.max_cycle_gap_s: float = 300.0` (raised from `180.0` to bridge ~240s discovery scans cleanly).
  - `SchedulerConfig.goplus_cache_ttl_s: float = 3600.0`.
- Pipeline wiring (`src/arb_monitor/pipeline.py`):
  - `MonitorPipeline.__init__` initializes `self._goplus_ttl_cache = GoPlusTTLCache(ttl_s=settings.scheduler.goplus_cache_ttl_s)`.
  - In `_prefetch_edge_cache`, check `self._goplus_ttl_cache.get(g_key)` before scheduling `goplus_requests`: on hit, populate `cache.security_by_contract[g_key]` and increment `cache.hits += 1` without making an HTTP call; on miss, after Wave 1 returns a non-`None` `SecurityReport`, call `self._goplus_ttl_cache.put(g_key, res)`.
  - Measure per-stage durations in `run_cycle()`:
    `stage_timings_s = {"stage0_s": ..., "stage1_s": ..., "graph_s": ..., "stage2_prefetch_s": ..., "stage2_sim_s": ..., "stage3_s": ...}`
  - Emit structured log `cycle_stage_timings` and attach `stage_timings_s` onto `HandoffCycleSnapshot` (optional default `{}`) and `GET /api/v1/status`.

---

### 3.5 Stage 1 Anti-Starvation Ranking & Granular Stage 2 Reject Attribution (`engine/path_graph.py`, `engine/scoring.py`, `pipeline.py`, `diagnostics/report.py`)

#### `src/arb_monitor/engine/path_graph.py`
- Add pure scoring helper `_stage1_priority_score(path: CandidatePath) -> float`:
  - `capped_spread = min(1.0, max(0.0, path.coarse_net_spread_pct))` (caps spread weight at 100% so 400%+ unverified anomalies cannot dominate liquid 20%–35% opportunities).
  - Compute liquidity proxy across legs:
    - Collect positive `leg.pool_liquidity_usd` from `DEX_SWAP` legs.
    - `liq_usd = min(dex_liqs)` if `dex_liqs` else `50_000.0` (neutral anchor for pure CEX-CEX).
    - `liq_factor = math.log1p(max(0.0, liq_usd))`.
  - Wallet verification bonus:
    - Transfer legs = `[leg for leg in path.legs if leg.kind in ("ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT")]`.
    - `wallet_mult = 1.25` if (not transfer_legs or all `leg.wallet_status_verified`) else `0.75`.
  - Return `capped_spread * liq_factor * wallet_mult`.
- Extend `discover_multihop_paths(..., max_paths: int = 25, max_paths_per_target: int = 3)`:
  - Sort `discovered` by `(-_stage1_priority_score(p), -p.coarse_net_spread_pct)`.
  - Enforce both existing `bucket_counts[(target_cid, entry_venue, exit_venue)] < 2` AND `target_counts[target_cid] < max_paths_per_target` so no single noisy token can monopolize Stage 2's 25-path quota.

#### `src/arb_monitor/engine/scoring.py` & `pipeline.py`
- Extend `score_and_classify_candidate(..., infeasible_reasons: Sequence[str] = ())`:
  - When `capacity.optimal_size_usd <= 0.0`:
    - Extract ordered unique non-empty strings from `infeasible_reasons` not already in `hard_reject_reasons`.
    - If non-empty, extend `hard_reject_reasons` with those exact reasons (`no_bridge_route`, `insufficient_dex_liquidity`, `below_min_withdraw`, `insufficient_buy_liquidity`, `insufficient_sell_liquidity`, etc.).
    - Otherwise (fallback / legacy direct unit calls), append `"insufficient_liquidity"`.
- In `pipeline.py`: collect unique `m.simulation.infeasible_reason` across `multi_sims` and pass `infeasible_reasons=sim_infeasible_reasons` into `score_and_classify_candidate`.

---

### 3.6 Operational Health Monitor & Circuit-Breaker Alerting (`ops/health.py`, `notifier/webhook.py`, `config.py`, `pipeline.py`, `ui/server.py`)

- Config (`src/arb_monitor/config.py`, `config/settings.example.yaml`):
  ```python
  class OpsHealthConfig(BaseModel):
      enabled: bool = True
      alert_cooldown_minutes: float = 15.0
      dex_outage_cycle_threshold: int = 3
      required_cex_venues: list[str] = Field(default_factory=lambda: ["binance"])
  ```
  Attach `ops: OpsHealthConfig = Field(default_factory=OpsHealthConfig)` to `AppSettings`.
- Module `src/arb_monitor/ops/health.py`:
  - `HealthAlertEvent(BaseModel)`: `code: str`, `severity: Literal["INFO", "WARNING", "CRITICAL"]`, `title: str`, `detail: str`, `ts: datetime`.
  - `HealthMonitor(config: OpsHealthConfig)`:
    - `evaluate_cycle(*, ts: datetime, dex_quotes_count: int, dex_tasks_count: int, open_breakers: Sequence[str], present_cex_venues: set[str], enabled_cex_venues: Sequence[str]) -> list[HealthAlertEvent]`
    - Rules:
      1. **DEX Coverage Outage**: increments `_consecutive_dex_zero_cycles` whenever `dex_tasks_count > 0 and dex_quotes_count == 0`. Emits `DEX_COVERAGE_OUTAGE` (`CRITICAL`) once count `>= dex_outage_cycle_threshold`. When `dex_quotes_count > 0` after an active outage, resets counter and emits `DEX_COVERAGE_RECOVERED` (`INFO`).
      2. **Circuit Breaker Tripped**: for each collector name in `open_breakers`, emits `COLLECTOR_CIRCUIT_OPEN:{name}` (`CRITICAL` for `"dexscreener"` or required CEX venues, `WARNING` otherwise). Emits `COLLECTOR_CIRCUIT_RECOVERED:{name}` (`INFO`) once cleared.
      3. **Required CEX Coverage Missing**: for each venue in `required_cex_venues` (default `["binance"]`) that is enabled yet absent from `present_cex_venues`, emits `REQUIRED_CEX_MISSING:{venue}` (`CRITICAL`). Emits `REQUIRED_CEX_RECOVERED:{venue}` (`INFO`) once restored.
      4. **Cooldown Suppression**: suppresses duplicate alerts for the same `code` within `alert_cooldown_minutes`.
    - `status_summary() -> dict[str, Any]`: returns `{"healthy": bool, "consecutive_dex_zero_cycles": int, "open_breakers": list[str], "active_alerts": list[str]}`.
- Webhook extension (`src/arb_monitor/notifier/webhook.py`):
  - `format_health_telegram_markdown(event: HealthAlertEvent) -> str`
  - `format_health_feishu_card(event: HealthAlertEvent) -> dict[str, Any]`
  - **`async def dispatch_system_alert(self, event: HealthAlertEvent) -> list[bool]`** — MUST be `async`, matching the
    existing `async def dispatch` / `async def _post_json` on this class. A synchronous signature would be called without
    `await` from `run_cycle`, silently returning an un-awaited coroutine and recreating the exact invisible-outage failure
    mode Task 6 exists to fix. Pipeline calls it as `await self.webhook_notifier.dispatch_system_alert(event)` inside
    `asyncio.gather`-compatible code (or awaits each event sequentially); it uses configured Telegram/Feishu endpoints,
    catches all transport/HTTP errors cleanly without raising, and never prints secrets.
- Pipeline & Console wiring:
  - `MonitorPipeline` runs `self.health_monitor.evaluate_cycle(...)` at the end of each cycle (collecting open breakers from `cex_collectors`, `dex_screener`, `dex_quote`, `bridge_collector`, `goplus_collector`), dispatches emitted events via `webhook_notifier.dispatch_system_alert(...)` when `settings.ops.enabled`, and writes `health_status = self.health_monitor.status_summary()` to `HandoffCycleSnapshot` and `GET /api/v1/status`.

---

## 4. Existing Test Compatibility Matrix

| Existing Test File | Impact | Required Action |
| :--- | :--- | :--- |
| `tests/unit/test_m1_diagnostics_cli.py` | Line 237 asserts `report.regular_p95_limit_s == pytest.approx(15.0)`; existing telemetry fixtures seed `collector_error_count = 0` | Update expected default to `45.0` (Ruling #1), add Binance-first + strict multi-CEX override assertions (Ruling #2), and add error-budget fixtures (Ruling #4): 100 cycles with 3 error cycles passes at `0.02` and fails at `0.001`; plus a `mapping_freshness.json` fixture where `binance` is stale → `wallet_coverage_ok is False` (Ruling #5). |
| `tests/unit/test_hybrid_dex_diagnostics.py` | `test_m1_exit_gate_rejects_when_only_hybrid_dex_venues_verified` seeds `binance` with `verified=10/20` | Update fixture to `binance: verified=0` (and 3 `HYBRID_DEX` at 100%) so the Non-Inflation test verifies `HYBRID_DEX` cannot pass the Binance-first gate. |
| `tests/unit/test_whitelist_and_runtime_fixes.py` | `test_missing_cex_venue_forces_a_bounded_mapping_retry` expects `_current_cycle_error_count == 1` when `gate` has 0 prior & 0 fresh rows | Preserved automatically: error increments whenever a venue has 0 rows after merge (cold-start loss). |
| `tests/unit/test_phase2_models_and_config.py` | Does NOT pin `max_cycle_gap_s == 180.0` | Zero breakage; add assertion for `max_cycle_gap_s == 300.0` and `ops.required_cex_venues == ["binance"]`. |
| `tests/unit/test_cycle_stability_and_scoring.py` | Calls `score_and_classify_candidate(...)` without `infeasible_reasons` | Zero breakage (`infeasible_reasons: Sequence[str] = ()` defaults to `"insufficient_liquidity"`). |
| `tests/unit/test_cli_runtime_windows.py` | Calls `preflight --offline --json --strict` with zero keys expecting `rc == 2` | Zero breakage (`--required-venues` defaults to `None` = all enabled venues). |
| All other Phase 1 / Phase 2 / M1 / Hybrid DEX tests | Fully backward compatible | Must pass with `0 failed`, `0 skipped`. |
