# Web3 Cross-Venue Arbitrage Monitor — Phase 3 Roadmap (M1–M4) & Milestone 1 (Shadow Live Calibration) Design

> **Date**: `2026-11-27` (Status updated `2026-12-01`)
> **Status**: **M1 Formally Signed Off (`2026-12-01`, PASS 4/4)** — see [reports/m1_signoff_2026-12-01.md](../../../reports/m1_signoff_2026-12-01.md). The post-M1 M2–M4 roadmap, dual-track validation vs. black-swan production model, and major-platform small-cap expansion plan are now maintained authoritatively in [docs/ROADMAP.md](../../ROADMAP.md).
> **Repository**: `E:/arbitrage`
> **Baseline**: Phase 1 ([SPEC.md](../../SPEC.md), [phase1-design.md](2026-11-26-arb-monitor-phase1-design.md)) & Phase 2 ([phase2-design.md](2026-11-26-arb-monitor-phase2-design.md), accepted at commit `6b566e9`)
> **Execution Split**: `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes the Milestone 1 TDD plan in `conda alpha311`; a fresh acceptance conversation performs code review and final verification.

---

## 1. Phase 3 Strategic Roadmap & 4-Milestone Progression

Phase 1 and Phase 2 delivered a verified read-only 4-stage pipeline, L1–L3 dynamic asset/wallet alignment, an extensible hub-constrained 2–4 hop path graph with hard settlement latency ceilings (`<= 600s` bridge, `<= 900s` total), two-layer on-chain risk profiling, `0–100` Actionability Scoring, dual-channel `ExecutionCandidatePacket` handoff (`latest_candidates.json` + `candidate_packets` Parquet), and a read-only FastAPI console.

Phase 3 bridges the gap between **offline-verified intelligence** and **proven small-capital (`$100`) live execution** through **4 strictly gated milestones** (each milestone's Exit Criteria must pass before unlocking the next):

| Milestone | Scope & Objective | Safety Boundary | Mandatory Exit Criteria |
| :--- | :--- | :--- | :--- |
| **M1 (Signed Off `2026-12-01`)** | **Shadow Live Run & Data Calibration**: Read-only CEX API key hydration, Stage 1 broken/dust pool pre-filtering, `Stage2EdgeCache` & `cycle_telemetry` instrumentation, preflight checker, and automated DuckDB 24–72h calibration report. *(Extended by [Hybrid Orderbook DEX & Cross-Chain Hubs Design](2026-11-27-arb-monitor-hybrid-dex-crosschain-design.md), amended by [M1 Closure & M2 Core Hardening Design](2026-11-28-arb-monitor-m1-close-and-m2-hardening-design.md) and [On-Chain Scaling, Tron & Network-Resilient Runtime Design](2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md). Formally signed off 4/4 in [reports/m1_signoff_2026-12-01.md](../../../reports/m1_signoff_2026-12-01.md).)* | Strictly Read-Only (zero trade/withdraw keys). | `>= 24h` crash-free shadow run; regular cycle p95 `< 120s` (with `O(1)` graph pruning, KyberSwap + SunSwap V2 quoting, batched DuckDB stability, and `ConnectivityGuard` offline auto-pause); Binance-only traditional `CEX` + 3 `HYBRID_DEX`s across 7 active chains (`ETH`, `SOL`, `BSC`, `TRON`, `Arbitrum`, `Base`, `HyperEVM`); Binance-first wallet verification (with `mapping_freshness.json` stale rejection, `--required-cex-venues` / `--min-cex-verified-ratio` overrides); error-cycle budget `<= 2%` (`--max-error-cycle-ratio`); DuckDB calibration report validates real non-false-positive `TIER_A`/`TIER_B` & granular reject attribution. |
| **M2** *(Refined in [ROADMAP.md](../../ROADMAP.md))* | **7×24 Production Ops & Venue Coverage**: Process supervisor / auto-restart, log rotation, daily Parquet compaction, circuit-breaker health alerts, optional `0x` (`/swap/allowance-holder/price`) / `1inch` + GeckoTerminal exact `15m` turnover, provider-scoped rate limiting & stateless quote/bridge failure attribution (`429`/cooldown telemetry, `union_by_name=True` schema evolution), two-stage DEX anchor probing, and incremental CEX/chain expansion (`OKX`, `Bybit`, `Bitget` — major platforms' small-cap focus). *(Batch-1 hardening executed via [2026-11-30 M2 Hardening & M3 Paper Plan](../plans/2026-11-30-arb-monitor-m2-hardening-and-m3-paper.md); D1–D7 closure & 7-day ops sign-off tracked in [ROADMAP.md](../../ROADMAP.md).)* | Strictly Read-Only. | 7-day unattended stability; bounded disk/memory growth; `< 5m` alerting on stalled/tripped collectors. |
| **M3** *(Revised Dual-Track in [ROADMAP.md](../../ROADMAP.md))* | **Paper-Execution Drift Simulator & Black-Swan Replay**: Standalone consumer (`python -m arb_monitor.paper run / report`) polling `GET /api/v1/candidates/top` or `latest_candidates.json`, locking `t0` entry quotes and re-fetching live exit orderbooks/DEX quotes at `t0 + estimated_seconds` into `timeseries/paper_trades` Parquet. *(Superseded into **M3-A** common-spread functional/drift calibration on isolated `validation` profile + **M3-B** deterministic black-swan replay suite on `20%` production profile in [ROADMAP.md](../../ROADMAP.md).)* | Strictly Read-Only (zero capital at risk). | See revised M3-A / M3-B Dual-Track Exit Criteria in [docs/ROADMAP.md](../../ROADMAP.md) (supersedes the single-profile 20%-threshold 30-trade gate). |
| **M4** | **Isolated AI Review + `$100` Trial Execution Loop**: Separate execution service/repo with isolated sub-account & hot wallet, whitelisted withdrawal addresses, hard caps (`$100`/trade, `<= 1` in-flight, `$50` daily loss breaker), pre-trade `eth_call`/`simulateTransaction`, Flashbots/Jito MEV protection, and execution-feedback calibration back into `chain_registry.yaml`. | **Separate Repo / Credential Domain** (`E:/arbitrage` stays Read-Only forever). | `>= 2` distinct route types (including `>= 1` 3–4 hop multi-hop path) completed end-to-end at `$100` with zero stuck funds and audited PnL reconciliation. |

---

## 2. Milestone 1 (M1) — Detailed Engineering Design

### 2.1 Intent & Why
Although all 61 Phase 1–2 automated tests pass against recorded fixtures, four concrete engineering gaps block a clean, measurable 24–72h live shadow run:

1. **Read-Only CEX API Key Ergonomics & Secret Hygiene**:
   - `AppSettings` defines `cexs` as a YAML list (`list[CEXVenueConfig]`), so standard `ARB_MONITOR__CEXS__...` env vars cannot inject individual exchange credentials (`api_key`, `api_secret`, `password`) without overwriting the entire list.
   - `.gitignore` does not yet ignore `config/settings.local.yaml` or `.env`, risking accidental secret commits.
2. **Stage 1 Broken / Dust DEX Pool Noise Consuming Stage 2 Quota**:
   - Live Phase 1 runs observed broken pools (e.g., Uniswap v4 `priceUsd = 1.875e-18` for `endurance` with `$6.2k` reported liquidity) producing `3.89e16` raw spreads and consuming Stage 2 API slots every cycle before failing aggregator quotes.
   - We must filter extreme dust/outlier DEX quotes *before* Stage 2 while still letting legitimate `5x–20x` corporate-action/split suspects (like `NFLXON` `~9.74x`) reach Stage 2 and be audited as `QUARANTINED`.
3. **Missing Runtime & Cache Telemetry Persistence**:
   - `Stage2EdgeCache` currently does not record `hits` vs `misses`, and per-cycle telemetry (`cycle_duration_s`, `is_discovery_cycle`, `stage1_noise_pools_filtered`, `edge_cache_hits`, `edge_cache_misses`, `cex_wallet_verified_by_venue`, `collector_error_count`) is not persisted to Parquet for 72h DuckDB analysis.
4. **No Automated Preflight Validator or 72h DuckDB Calibration Report**:
   - Operators need (a) a read-only preflight CLI to confirm proxy, authenticated read-only CEX currency coverage, LLM/Tavily, and Webhook readiness before a 72h run, and (b) an automated DuckDB report CLI that computes M1 Exit Criteria metrics and suggests calibrated thresholds directly from Parquet artifacts.

### 2.2 Goals, Non-Goals & Anti-Goals (M1)
- **Goals**:
  - **M1-G1**: Safe per-CEX read-only env-var credential hydration (`ARB_MONITOR_CEX_{VENUE}_API_KEY`, `_API_SECRET`, `_PASSWORD`) + `.gitignore` protection for `config/settings.local.yaml` and `.env`, with zero secret leakage in logs or `/api/v1/*`.
  - **M1-G2**: Deterministic Stage 1 dust & extreme-outlier DEX pool filter (`min_sane_price_usd = 1e-12`, `max_stage1_dex_cex_price_ratio = 100.0`) with counter telemetry (`stage1_noise_pools_filtered`).
  - **M1-G3**: `Stage2EdgeCache` hit/miss instrumentation + Hive-partitioned `cycle_telemetry` Parquet table (`data/timeseries/cycle_telemetry/dt=YYYY-MM-DD/*.parquet`) + extended `/api/v1/status` health payload.
  - **M1-G4**: Read-only Preflight CLI (`python -m arb_monitor.diagnostics.preflight`) and 24–72h DuckDB Shadow-Run Calibration Report CLI (`python -m arb_monitor.diagnostics.report`) generating structured JSON + Markdown reports with automated M1 Exit Criteria evaluation.
- **Non-Goals**:
  - No M2 daemon/compaction service, no M3 paper-execution trading loop, and no M4 order placement/signing.
- **Anti-Goals**:
  - **NEVER** log, print, or return CEX `api_key`, `api_secret`, `password`, `llm.api_key`, `search_api_key`, or webhook tokens in CLI output, logs, Parquet, JSON snapshots, or `/api/v1/*`.
  - **NEVER** install or modify packages in `conda alpha311`.
  - **NEVER** break existing Phase 1 / Phase 2 tests (`61 passed`) or existing Parquet table schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`).

---

## 3. Detailed M1 Component Contracts

### 3.1 Read-Only CEX Env Hydration & Secret Hygiene (`src/arb_monitor/config.py`, `.gitignore`)
- Add `config/settings.local.yaml`, `.env`, and `reports/` to `.gitignore`.
- In `AppSettings.from_yaml(path: Path)` (and a pure helper `hydrate_cex_credentials_from_env(cexs: list[CEXVenueConfig], environ: Mapping[str, str] | None = None) -> list[CEXVenueConfig]`):
  - For each `cex` in `settings.cexs`, derive `prefix = f"ARB_MONITOR_CEX_{cex.id.upper()}_"`.
  - If `f"{prefix}API_KEY"`, `f"{prefix}API_SECRET"`, or `f"{prefix}PASSWORD"` is present and non-empty in `environ`, override the corresponding field on `cex` (env vars take precedence over YAML, matching `AppSettings` precedence).
- Add M1 filter knobs to `ThresholdsConfig`:
  - `min_sane_price_usd: float = 1e-12`
  - `max_stage1_dex_cex_price_ratio: float = 100.0` (DEX pool quote whose `price_usd` is `< cex_median / 100.0` or `> cex_median * 100.0` for the same `canonical_id` is discarded as a broken/dust pool before Stage 1 graph & candidate generation).

### 3.2 Stage 1 Dust & Extreme-Outlier DEX Pool Filter (`src/arb_monitor/engine/sanity_guard.py`, `collectors/dex_screener.py`, `pipeline.py`)
- Pure function in `engine/sanity_guard.py`:
  - `filter_noisy_stage1_quotes(quotes: Sequence[CoarseQuote], *, min_sane_price_usd: float = 1e-12, max_dex_cex_price_ratio: float = 100.0) -> tuple[list[CoarseQuote], int]`
  - Rules:
    1. Drop any quote with `price_usd < min_sane_price_usd` (catches `1.875e-18` broken v4 pools immediately).
    2. For each `canonical_id` that has `>= 1` valid CEX quote (`price_usd >= min_sane_price_usd`), compute the median CEX `price_usd` (`cex_med`). Drop any DEX quote for that `canonical_id` where `max(dex_price / cex_med, cex_med / dex_price) > max_dex_cex_price_ratio`.
    3. Quotes without a CEX reference (pure cross-chain DEX-DEX assets) are only filtered by `min_sane_price_usd` so cross-chain discovery is unaffected.
    4. Returns `(clean_quotes, dropped_count)`.
- `MonitorPipeline.run_cycle()` invokes `filter_noisy_stage1_quotes` right after Stage 1 collection (before `discover_multihop_paths` and `scan_coarse_candidates`), recording `stage1_noise_pools_filtered = dropped_count`.

### 3.3 `Stage2EdgeCache` Instrumentation & `cycle_telemetry` Persistence (`models/handoff.py`, `storage/sink.py`, `storage/repository.py`, `pipeline.py`, `ui/server.py`)
- Add `Stage2EdgeCache` counters:
  - `hits: int = 0`, `misses: int = 0`, and `@property def hit_rate(self) -> float` (`hits / (hits + misses)` or `0.0` when `hits + misses == 0`).
  - Increment `misses` when a unique CEX/DEX/Bridge/GoPlus edge is scheduled for remote fetch; increment `hits` whenever a subsequent leg across paths reuses an already-scheduled/cached edge key within the same cycle!
- New Pydantic model `CycleTelemetryRecord` in `models/handoff.py`:
  - `ts: datetime`, `cycle_number: int`, `cycle_duration_s: float`, `is_discovery_cycle: bool`
  - `coarse_quotes_count: int`, `stage1_noise_pools_filtered: int`, `stage1_paths_count: int`, `stage2_evaluated_count: int`
  - `edge_cache_hits: int`, `edge_cache_misses: int`, `edge_cache_hit_rate: float`
  - `tier_a_count: int`, `tier_b_count: int`, `watchlist_count: int`, `quarantined_count: int`, `rejected_count: int`
  - `ai_calls_count: int`, `alerts_dispatched: int`, `collector_error_count: int`
  - `wallet_verified_json: str` (JSON map `{"binance": {"verified": 120, "total": 140, "ratio": 0.857}, ...}`).
- Extend `HandoffCycleSnapshot` with optional backward-compatible fields (`is_discovery_cycle: bool = False`, `stage1_noise_pools_filtered: int = 0`, `edge_cache_hit_rate: float = 0.0`, `collector_error_count: int = 0`, `wallet_verified_by_venue: dict[str, float] = Field(default_factory=dict)`).
- Extend `BufferedParquetSink` with `CYCLE_TELEMETRY_ARROW_SCHEMA`, `enqueue_cycle_telemetry(record: CycleTelemetryRecord)`, `peek_cycle_telemetry()`, and flush to `data/timeseries/cycle_telemetry/dt=YYYY-MM-DD/*.parquet`.
- Extend `DuckDBRepository` with `query_cycle_telemetry(hours: float = 72.0, limit: int = 10000) -> pl.DataFrame` and expose the new summary telemetry on `GET /api/v1/status`.

### 3.4 Shadow-Run Preflight & 72h DuckDB Calibration Report (`src/arb_monitor/diagnostics/`)
- **`src/arb_monitor/diagnostics/preflight.py`** (`python -m arb_monitor.diagnostics.preflight --config ...`):
  - Pure config audit + optional live check (`--offline` mode for unit tests / zero network):
    - Reports per-CEX credential presence (`has_api_key: bool`, never prints secrets!), proxy routing summary, LLM/Tavily/Webhook readiness, and (when online) tests `fetch_currencies_guarded()` per CEX to print live `wallet_status_verified` counts and exit `0` (or `2` if `--strict` fails).
- **`src/arb_monitor/diagnostics/report.py`** (`python -m arb_monitor.diagnostics.report --data-dir data --hours 72 --output reports/m1_shadow_report.md`):
  - Pure read-only DuckDB + Polars analyzer reading `cycle_telemetry`, `candidate_packets`, `verified_anomalies`, and `mapping/asset_mapping.parquet`:
    - Produces a `ShadowRunReport` Pydantic model + rendered Markdown report containing:
      1. **Runtime & Latency Summary**: total cycles, span hours, regular-cycle vs discovery-cycle `p50`/`p95`/`max` duration, total `stage1_noise_pools_filtered`, average `edge_cache_hit_rate`, total `collector_error_count`.
      2. **Wallet Verification Coverage**: per-CEX `verified / total` and ratio (`%`).
      3. **Funnel, Tier & Trap Attribution**: counts by `handoff_tier`, top `hard_reject_reasons`, top `dislocation_flags`, and AI verdict distribution (`OPPORTUNITY`, `TRAP`, `UNCERTAIN`, `SKIPPED`).
      4. **Top Multi-Hop Candidates & Score/Profit Quantiles**: `p25`/`p50`/`p75`/`p90` of `actionability_score` and `expected_net_profit_usd` among **actionable** candidates (`TIER_A_TRIAL_EXEC` / `TIER_B_AI_AUDIT_FIRST` / `WATCHLIST`), plus Top 10 ranked routes (actionable tiers first). `QUARANTINED` trap packets are excluded from the quantiles and reported separately (`quarantined_packet_count`); when every non-rejected packet is quarantined, the report withholds tier-gate calibration instead of fitting thresholds to trap spreads.
      5. **Calibration Recommendations & M1 Exit Gate Verdict**: deterministic rules checking M1 Exit Criteria (amended in [2026-11-28 M1 Closure & M2 Core Hardening Design](2026-11-28-arb-monitor-m1-close-and-m2-hardening-design.md) and [2026-11-29 On-Chain Scaling, Tron & Network-Resilient Runtime Design](2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md): `span_hours >= 24.0`, `regular_cycle_p95_s < 120.0`, Binance-first required CEX coverage with stale-mapping rejection, and `error_cycle_ratio <= 0.02`) and suggesting concrete `settings.yaml` adjustments when distributions skew.

---

## 4. What Is Left to the Builder

- Exact Markdown table layout and phrasing inside `render_shadow_report_markdown(report: ShadowRunReport) -> str`, provided all 5 report sections and exact numeric fields are included.
- Exact terminal formatting in `preflight.py` (plain text or `rich`), provided `--json` mode emits valid JSON matching `PreflightReport` and NEVER exposes secret strings.
