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

- [x] **Step 1: Write failing tests in `tests/unit/test_paper_drift_simulator.py`**
  - `test_paper_exit_requote_prefers_leg_decimals_over_stale_mapping`
  - `test_paper_exit_unit_mismatch_blocks_10x_and_1e9_explosions_flat_accounting`
  - `test_paper_exit_allows_normal_transit_drift_within_unit_mismatch_bounds`
- [x] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_paper_drift_simulator.py -k "leg_decimals or unit_mismatch or normal_transit_drift" -v -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
  - Expected: FAIL
- [x] **Step 3: Implement minimal changes in `path.py`, `handoff.py`, `multihop_sim.py`, `scoring.py`, `simulator.py`**
- [x] **Step 4: Run `tests/unit/test_paper_drift_simulator.py` and confirm GREEN**
- [x] **Step 5: Commit Task 1** (`ec8bb42`)

---

### Task 2: Stage 0 Full-Rebuild Timestamp & Enabled-Venue Cache Invalidation

**Files:**
- Modify: `src/arb_monitor/pipeline.py` (`read_mapping_freshness`, `refresh_mappings_if_due`)
- Test: `tests/unit/test_stage0_venue_merge_resilience.py`

**Interfaces:**
- Produces: `read_mapping_freshness(path: Path) -> tuple[list[str], datetime | None]` and cache invalidation in `refresh_mappings_if_due()` when freshness `ts` exceeds TTL (even if parquet `st_mtime` was bumped by incremental refresh) or when any enabled `CEX` venue is absent from cached mappings.

- [x] **Step 1: Write failing tests in `tests/unit/test_stage0_venue_merge_resilience.py`**
  - `test_refresh_mappings_uses_freshness_ts_not_incremental_parquet_mtime`
  - `test_refresh_mappings_forces_rebuild_when_newly_enabled_cex_missing_from_cache`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement `read_mapping_freshness` and update `refresh_mappings_if_due` in `src/arb_monitor/pipeline.py`**
- [x] **Step 4: Run `tests/unit/test_stage0_venue_merge_resilience.py` and confirm GREEN**
- [x] **Step 5: Commit Task 2** (`962fad0`)

---

### Task 3: Include `wecom_webhook_url` in `diagnostics.preflight`

**Files:**
- Modify: `src/arb_monitor/diagnostics/preflight.py` (`run_preflight` `webhook_ready` check & warning text)
- Test: `tests/unit/test_m1_diagnostics_cli.py`

**Interfaces:**
- Produces: `PreflightReport.webhook_ready == True` when `settings.webhook.wecom_webhook_url` is non-empty.

- [x] **Step 1: Write failing test in `tests/unit/test_m1_diagnostics_cli.py`**
  - `test_preflight_marks_webhook_ready_when_wecom_configured`
- [x] **Step 2: Run targeted test and confirm RED**
- [x] **Step 3: Update `webhook_ready` and warning message in `src/arb_monitor/diagnostics/preflight.py`**
- [x] **Step 4: Run `tests/unit/test_m1_diagnostics_cli.py` and confirm GREEN**
- [x] **Step 5: Commit Task 3** (`6dd67c8`)

---

### Task 4: Full Verification

- [x] Run full pytest suite: **251 passed, 0 failed** (46 test files)
- [x] Run Black-Swan CLI: `arb_monitor.diagnostics.black_swan --json` (**9/9 PASS**)
- [x] Verify clean `git status` and commit summary (`d6deabc..3441568`)

---

## Live Deployment & Preflight Acceptance Report (`6dd67c8` on `43.173.122.28`)

- **Deployed Commit:** `6dd67c8` (all 3 Phase 1 fixes live)
- **Server Backup:** `~/backups/arb-monitor-code-20261203-221815.tar.gz` (`1.5 MB`)
- **Protected Files Verified (md5 unchanged before/after sync):** `config/settings.yaml`, `config/settings.validation.yaml`, `config/chain_registry.yaml`, `.env`; `data/` untouched.
- **Server-Side Gate Results (3/3 Green):**

| Gate | Result |
| :--- | :--- |
| `pytest` | **251 passed** (`84s`) |
| `black_swan --json` | **9/9 PASS** |
| `preflight --strict` | **EXIT=0**, `webhook_ready=True` (`preflight.py` updated `3b65307... -> 4bbe583...`, WeCom gap closed) |

- **Polluted `dt=2026-12-03` Paper Row Isolation (2 Deviations Handled):**
  1. **Path Correction:** Paper trades are stored under `data/validation/paper_trial/` and `data/validation/paper_optimal/` (per PM2 `--data-dir`), NOT `data/validation/timeseries/paper_trades/`. Sign-off `paper report` MUST target those two subdirectories separately.
  2. **Scope Expansion:** Expanded symbol filter to include `XSTRC` alongside `GRAM`/`STRCX`; **24 polluted rows** isolated (`data/validation/quarantine/paper_trades_unit_mismatch_2026-12-03/`, reversible backup at `~/backups/paper_trades_dt_2026-12-03_20261203-223401/`):

| Partition | Kept | Isolated | Clean Net PnL |
| :--- | :---: | :---: | :---: |
| `paper_trial` | 31 | 19 | `+$1,342.10` |
| `paper_optimal` | 36 | 5 | `+$12,764.25` |

  All legitimate `GRAM` trades preserved (`08:33:46`, `10:11:43`, plus 9 others, ratio `1.02–1.12`); `0` residual ratio-anomaly rows remain.
- **Clean Observation Window:**
  - All 3 processes (`arb-monitor-validation`, `arb-paper-trial`, `arb-paper-optimal`) online with `0` crash restarts (`pm2 save` executed).
  - Window start: **`2026-12-03T14:34:40Z`** (`22:34:40 CST`).
  - One-shot automation scheduled for **`2026-12-04 22:40 CST`** to run all 3 sign-off reports (monitor + `paper_trial` + `paper_optimal`).

### Open Risks Surfaced by Live Deployment

1. **p95 Gate (`< 90s`) At High Risk:** 2h smoke window recorded `regular p95 = 132.2s` (`p50 = 49.3s`, `0` error cycles, `429 = 4`, `exit_gate_passed = False`), compared to `83.9s` in the earlier 4.3h window — high tail-latency variance driven by `stage2_prefetch` (LI.FI 4-anchor rate limit + `kyberswap:eip155:1` IP-ban cooldowns) and unaccounted cycle wall-time gap.
2. **Decimals Origin Still Mapping-Driven in Stage 0/1/2:** While `ec8bb42`'s `0.5x–1.5x` `EXIT_UNIT_MISMATCH` guard prevents 10× / 1e-9 rows from corrupting PnL (flat accounting `exit_feasible=False`), `PathLegSpec.in_decimals` / `out_decimals` in `path_graph.py` still originate from `asset_mapping.parquet` (where missing decimals default to `18` even on Solana/non-18 EVM tokens, and `DexQuoteCollector` ignores authoritative `action.fromToken.decimals` / `action.toToken.decimals` returned by LI.FI). Until fixed at the source, `GRAM`/`XSTRC` will trip `EXIT_UNIT_MISMATCH` instead of quoting accurately.
3. **Cross-CEX False Mappings (`baby-doge-coin`, `status`, `endurance`):** `1MBABYDOGE` lacks `1M` prefix parsing, OKX 6-char `ctAddr` suffix is discarded before CoinGecko fallback, and `2.0x–5.0x` CEX-CEX gaps have no dislocation guard.
4. **Sign-Off CLI Footgun:** Running `paper report --data-dir data/validation` silently returns `0` trades when data lives in `paper_trial/` and `paper_optimal/`.

---

## Phase 2 TDD Implementation Plan (Post-Deployment Root-Cause Fixes)

### Phase 2 Review Focus

- LI.FI quote returning `action.fromToken.decimals != from_decimals`: must detect the mismatch, cache authoritative decimals per `(chain_id, norm_contract)`, and re-quote once (bounded to 1 retry, no infinite loop).
- Solana tokens missing explicit decimals in CEX `fetch_currencies` / CoinGecko fallback: must not silently default to `18` when chain default is `9` (and must prefer LI.FI / on-chain metadata).
- Per-chain KyberSwap skip (`kyberswap_disabled_chains: ["eip155:1"]`): must route Ethereum directly to LI.FI without burning cooldown retries, while keeping KyberSwap active on unbanned chains (e.g., BSC/Arbitrum/Base).
- `1M` / `1K` multiplier parsing must never mis-parse tokens whose real underlying symbol starts with `1` (e.g. `1INCH`).
- `CEX_CEX_FALSE_MAPPING_SUSPECT` (`>= 2.0x`) must NOT affect legitimate `15%–80%` black-swan CEX-CEX gaps (Scenario `S6` at `28%` must remain `TIER_A_TRIAL_EXEC`).

---

### Task 5 (P0): Authoritative DEX Decimals Reconciliation & Chain-Safe Defaults

**Files:**
- Modify: `src/arb_monitor/collectors/dex_quote.py` (extract `action.fromToken.decimals` / `action.toToken.decimals` from LI.FI responses, cache `(chain_id, norm_contract) -> int`, single bounded re-quote when `from_decimals` was wrong; expose `get_verified_decimals(chain_id, contract) -> int | None`)
- Modify: `src/arb_monitor/mapping/sources.py` & `src/arb_monitor/mapping/builder.py` (replace hardcoded `18` fallback with chain-aware default: `9` for `solana:mainnet`, `6` for `tron:mainnet`, `18` for EVM)
- Modify: `src/arb_monitor/paper/simulator.py` (consult `self.dex_quote.get_verified_decimals(chain_id, contract)` ahead of `leg.in_decimals` / `_resolve_token_decimals()`)
- Test: `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`, `tests/unit/test_paper_drift_simulator.py`, `tests/unit/test_mapping_builder.py`

**Interfaces:**
- Produces: `DexQuoteCollector.get_verified_decimals(chain_id: str, contract: str) -> int | None` and `DexQuoteLadder.resolved_from_decimals: int | None`, `DexQuoteLadder.resolved_to_decimals: int | None`.

- [x] **Step 1: Write failing tests (RED)**
  - `test_lifi_quote_detects_from_decimals_mismatch_caches_and_requotes_once` (in `test_multisource_dex_quotes_and_amm_fallback.py`): caller passes `from_decimals=18`, LI.FI returns `action.fromToken.decimals=9`; assert collector re-quotes once with `10**9`, caches `(chain_id, contract) -> 9`, and returns accurate `amount_out`.
  - `test_lifi_quote_uses_action_to_token_decimals_for_output_scaling` (in `test_multisource_dex_quotes_and_amm_fallback.py`).
  - `test_solana_mapping_fallback_defaults_to_9_decimals_not_18` (in `test_mapping_builder.py`).
  - `test_paper_exit_prefers_dex_quote_verified_decimals_cache` (in `test_paper_drift_simulator.py`).
- [x] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_multisource_dex_quotes_and_amm_fallback.py tests/unit/test_mapping_builder.py tests/unit/test_paper_drift_simulator.py -k "lifi_quote_detects or action_to_token_decimals or solana_mapping_fallback or verified_decimals_cache" -v -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
  - Expected: FAIL
- [x] **Step 3: Implement minimal decimals reconciliation & chain-aware defaults**
- [x] **Step 4: Run targeted test files and confirm GREEN**
- [x] **Step 5: Commit Task 5** (`fix(dex): reconcile authoritative aggregator decimals and fix Solana default`)

---

### Task 6 (P0/P1): Regular Cycle p95 (`< 90s`) Latency Hardening & Stage Gap Telemetry

**Files:**
- Modify: `src/arb_monitor/config.py` (`AggregatorsConfig.kyberswap_disabled_chains: list[str] = Field(default_factory=list)`)
- Modify: `src/arb_monitor/collectors/dex_quote.py` (skip KyberSwap immediately when `chain_info.chain_id in self.kyberswap_disabled_chains` so IP-banned `eip155:1` never burns cooldowns)
- Modify: `src/arb_monitor/pipeline.py` (pass `kyberswap_disabled_chains` into `DexQuoteCollector`; record `unaccounted_s` / `persist_s` in `stage_timings_s` so the ~50s cycle wall-time gap is attributed)
- Modify: `config/profiles/validation.example.yaml` (document `kyberswap_disabled_chains` and 2-anchor `[500.0, 5000.0]` tuning option)
- Test: `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`, `tests/unit/test_edge_cache_ttl_and_timings.py`

**Interfaces:**
- Produces: `AggregatorsConfig.kyberswap_disabled_chains: list[str]`, `DexQuoteCollector(..., kyberswap_disabled_chains: Sequence[str] = ())`, and `stage_timings_s["persist_s"]` / `stage_timings_s["other_s"]`.

- [x] **Step 1: Write failing tests (RED)**
  - `test_kyberswap_disabled_chains_skips_banned_chain_and_falls_back_to_lifi` (assert 0 HTTP calls to KyberSwap on `eip155:1`, LI.FI called directly, while `eip155:56` still uses KyberSwap).
  - `test_stage_timings_accounts_for_full_cycle_duration` (assert `sum(stage_timings_s.values())` matches `cycle_duration_s` within `0.1s`).
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement `kyberswap_disabled_chains` and complete `stage_timings_s` accounting**
- [x] **Step 4: Run targeted test files and confirm GREEN**
- [x] **Step 5: Commit Task 6** (`perf(stage2): add per-chain kyberswap skip and complete cycle stage timing breakdown`)

---

### Task 7 (P1): Cross-CEX False-Mapping Guard (`1M` Multiplier, OKX `ctAddr` Suffix, `>= 2.0x` CEX-CEX Guard)

**Files:**
- Modify: `src/arb_monitor/mapping/chain_normalizer.py` (extend `parse_multiplier_symbol()` for `1M`/`1K`/`10K`/`100K` shorthand prefixes while protecting `1INCH`)
- Modify: `src/arb_monitor/mapping/sources.py` (preserve OKX 6-char truncated `ctAddr` in `RawCEXCurrencyNetwork.contract_suffix: str | None = None`)
- Modify: `src/arb_monitor/mapping/builder.py` (reject CoinGecko fallback contract if `backfill.contract_suffix` does not match `norm_addr.lower().endswith(suffix.lower())`; set `wallet_status_verified=False` on suffix-unconfirmed CoinGecko fallback rows)
- Modify: `src/arb_monitor/engine/sanity_guard.py` (add `1_000_000` to `_CANONICAL_SPLIT_FACTORS`; flag `CEX_CEX_FALSE_MAPPING_SUSPECT` when `not has_dex_leg and ratio >= 2.0` and (`not wallet_status_verified` or `is_split_multiple`))
- Test: `tests/unit/test_models_and_chain_normalizer.py`, `tests/unit/test_mapping_builder.py`, `tests/unit/test_dynamic_mapping_and_sanity_guard.py`

**Interfaces:**
- Produces: `parse_multiplier_symbol("1MBABYDOGE") -> (Decimal("1000000"), "BABYDOGE")`, `RawCEXCurrencyNetwork.contract_suffix: str | None = None`, and `"CEX_CEX_FALSE_MAPPING_SUSPECT"` dislocation flag.

- [x] **Step 1: Write failing tests (RED)**
  - `test_parse_multiplier_symbol_handles_1m_and_1k_without_breaking_1inch`
  - `test_okx_contract_suffix_rejects_mismatched_coingecko_fallback_and_accepts_match`
  - `test_sanity_guard_flags_cex_cex_2x_split_or_unverified_but_allows_28pct_black_swan`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement minimal changes in `chain_normalizer.py`, `sources.py`, `builder.py`, `sanity_guard.py`**
- [x] **Step 4: Run targeted test files + `black_swan --json` (verify `S6` still `TIER_A_TRIAL_EXEC`) and confirm GREEN**
- [x] **Step 5: Commit Task 7** (`fix(mapping): parse 1M/1K multipliers, verify OKX ctAddr suffixes, guard 2x CEX false mappings`)

---

### Task 8 (P2): Paper Report Subdirectory Auto-Hint (`paper_trial/` & `paper_optimal/`)

**Files:**
- Modify: `src/arb_monitor/paper/cli.py` (when `--data-dir` contains no `timeseries/paper_trades` directory but contains `paper_trial/` or `paper_optimal/` subdirectories, emit a clear stderr warning naming the actual subdirectories)
- Test: `tests/unit/test_paper_cli_and_report.py`

**Interfaces:**
- Produces: Non-silent CLI diagnostic warning when `paper report --data-dir` points to a parent validation directory containing `paper_trial/` / `paper_optimal/`.

- [x] **Step 1: Write failing test in `tests/unit/test_paper_cli_and_report.py`**
  - `test_paper_report_cli_warns_when_data_dir_has_paper_subdirectories`
- [x] **Step 2: Run targeted test and confirm RED**
- [x] **Step 3: Implement subdirectory detection warning in `src/arb_monitor/paper/cli.py`**
- [x] **Step 4: Run `tests/unit/test_paper_cli_and_report.py` and confirm GREEN**
- [x] **Step 5: Commit Task 8** (`fix(paper-cli): warn when report --data-dir points above paper_trial/paper_optimal`)

---

### Task 9: Phase 2 Full Verification & Sign-Off Readiness

- [x] Run full pytest suite: **261 passed, 0 failed** (all 46 test files).
- [x] Run `arb_monitor.diagnostics.black_swan --json` (**9/9 PASS**).
- [ ] Wait for or review `2026-12-04 22:40 CST` automated 24h sign-off reports (`monitor`, `paper_trial`, `paper_optimal`) before deciding whether to deploy Phase 2 immediately or fold into Wave 2.
