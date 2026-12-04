# Arbitrage Monitor — Cost Model Overhaul, 7%+ Threshold Shift, Focused LLM Audit & Graph Hardening (Phase A–D)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Date:** `2026-12-04`  
**Baseline Commit:** `0a82b37` (`fix(decimals): use the live Jupiter token search endpoint for Solana mint decimals`)  
**Evidence Source:** 12h17m live acceptance check on `43.173.122.28` (474 cycles, 72 paper trades, 0 unit-mismatch rows, M3 Exit Gate all-True on `trial`/`optimal`, `graph_s` p95 = `193.8s` / max = `948.5s`, `GRAM`/`XSTRC` = 40/72 trades).  
**Goal:** Decouple 24h sign-off from `regular_cycle_p95`, lift admission thresholds to `>= 7%`, replace zero-cost phantom legs with a full-chain real cost model (trading/protocol fees + on-chain gas/withdraw fees + estimated slippage), refocus Stage 3 LLM analysis on venue/asset risk, automation build complexity, and tradable scale (eliminating system-fact repetition), and add bounded DFS time budgets plus concentration guards.  
**Architecture:** Four incremental, backward-compatible phases (Phase A–D) preserving the strict read-only boundary. All new Pydantic fields default safely so existing Parquet/JSON artifacts deserialize without migration.  
**Tech Stack:** Python 3.11 (`alpha311`), Pydantic v2, asyncio, httpx, DuckDB/Parquet, pytest.

---

## 1. Empirical Baseline & Locked Product Decisions

### 1.1 Confirmed Wins from `0a82b37`
- **Runtime health:** All 3 PM2 processes online (`12h17m`, restarts flat at `13`, RSS `1227 MB`, available `5035 MB`, `429` count `12` negligible).
- **Unit mismatch closed:** 72/72 paper trades have `realized_v_out_usd / capital_usd` in normal bounds (`XSTRC` `1.065–1.183`, `GRAM` `1.148–1.191`).
- **M3 Paper Exit Gate:** Both `trial` (235 trades, `+$11,437.75`, median drift `3.71 bps`) and `optimal` (239 trades, `+$81,076.34`, median drift `2.65 bps`) pass all three gates.
- **KyberSwap skip effective:** `circuit_open` dropped from `1,290` in 2h to `1` across the entire window.

### 1.2 Root Causes Driving This Iteration

| User Input | Codebase Root Cause | Impact |
|---|---|---|
| **1. Accept p95 gate miss** | `src/arb_monitor/diagnostics/report.py:452,485` binds `regular_cycle_p95_ok` into `exit_gate.passed`; `path_graph.py` has no internal DFS time budget (`graph_s` p95 = `193.8s`, max = `948.5s`). | Healthy 24h runs fail `exit_gate_passed` purely due to graph compute tail latency. |
| **2. Per-leg costs are mostly `$0`** | (a) `path_graph.py:711` sets `ONCHAIN_WITHDRAW.estimated_gas_usd=0.0` and `multihop_sim.py:306` omits `fixed_fee_tokens * price_usd` from `fee_usd`; (b) `ONCHAIN_DEPOSIT` / `ONCHAIN_TRANSFER` gas is `$0`; (c) `path_graph.py:502` hardcodes DEX gas (`$0.05` Solana / `$0.25` others), ignoring ETH/Tron real gas; (d) `multihop_sim.py:130` applies slippage only to `min_out_amount` without deducting expected execution slippage from `out_amount`/`net_profit_usd`; (e) `multihop_sim.py:191,229` sets `fee_usd=0.0` on non-USD CEX pairs; (f) `paper/simulator.py:308` hardcodes `fixed_fee_usd=0.0` on CEX exit requotes. | Paper net spread and PnL systematically overstate real profitability. |
| **3. Raise threshold to `>= 7%`** | `multihop_coarse_spread_pct` (`0.010`–`0.020`) and `min_projected_arrival_spread_pct` (`0.05`) remain at low-threshold data-collection levels. | Floods Stage 1/2/3 with 1%–5% low-value candidates and worsens DFS fan-out. |
| **4. Refocus LLM on 3 questions, stop repeating system facts** | `ai/prompts.py` dumps full `ladder_simulations`/`stability`/`security`; `AIDiligenceResult` asks for `stability_assessment` and `evidence_summary`. | Wastes LLM tokens restating spreads, durations, and GoPlus booleans instead of evaluating venue/asset risk, build complexity, and real capacity. |

### 1.3 Global Constraints & Review Focus
- **Read-only boundary:** Zero private keys, zero order/withdrawal/transfer execution calls.
- **Schema backward compatibility:** Every new field on `SpreadSimulation`, `SimulatedLegResult`, `ExecutionLegSpec`, `PaperTradeRecord`, `AIDiligenceResult`, and `M1ExitGateStatus` MUST carry a safe default so historical Parquet/JSON files load cleanly.
- **No double-counting costs:** When an aggregator (`Jupiter`/`LI.FI`/`0x`/`ParaSwap`) already deducts DEX LP fee or bridge protocol fee from `amount_out`, record the implied/explicit fee in `trading_fee_usd` for audit visibility WITHOUT subtracting it a second time from `net_profit_usd`.
- **TDD discipline:** Every task follows RED -> GREEN unit tests, followed by full `pytest` and `arb_monitor.diagnostics.black_swan --json` (9/9 PASS).

---

## 2. Detailed Design Specification (Phase A–D)

### 2.1 Phase A — Advisory p95 Sign-Off & `>= 7%` Threshold Regime
- **`diagnostics/report.py`:**
  - Add `p95_advisory: bool = True` parameter to `generate_m1_report()` and `--p95-advisory / --strict-p95` CLI flag (default `--p95-advisory`).
  - Keep `regular_cycle_p95_ok` computed and displayed in the report table and gate section, plus `observability_warnings: list[str]` on the report model.
  - When `p95_advisory=True`, `exit_gate.passed` evaluates span, error rate, stale cache, and coverage gates without failing on `regular_cycle_p95_ok`, and emits an explicit advisory note (`regular_cycle_p95` downgraded to observability metric).
- **Config threshold lift (`config/settings.yaml`, `config/settings.local.yaml`, `config/profiles/*.yaml`):**
  - `thresholds.multihop_coarse_spread_pct`: `0.06` (6% coarse floor with 1% buffer before full real-cost deduction; optionally `0.07` in strict production).
  - `thresholds.net_spread_pct`: `0.07` (or keep `0.20` for black-swan production profile; validation/active monitoring set to `>= 0.07`).
  - `thresholds.min_handoff_net_spread_pct`: `0.07`
  - `thresholds.min_projected_arrival_spread_pct`: `0.07`
  - Graph search tightening defaults: `max_dynamic_hubs: 10`, `max_transform_hops: 3`, `max_total_legs: 5`.

### 2.2 Phase B — Full-Chain Real Cost Model
- **Cost Decomposition Contract (`models/path.py`, `models/handoff.py`, `models/analysis.py`, `paper/models.py`):**
  - On `SimulatedLegResult` & `ExecutionLegSpec`:
    - `trading_fee_usd: float = 0.0` (CEX taker fee / DEX LP fee / bridge protocol fee)
    - `gas_fee_usd: float = 0.0` (on-chain swap/approve/transfer gas + CEX withdraw fixed fee in USD)
    - `estimated_slippage_usd: float = 0.0` (depth/liquidity/latency execution slippage in USD)
    - `fee_usd: float = 0.0` = `trading_fee_usd + gas_fee_usd + estimated_slippage_usd` (backward-compatible total)
  - On `SpreadSimulation` & `PaperTradeRecord`:
    - `total_trading_fee_usd: float = 0.0`
    - `total_gas_fee_usd: float = 0.0`
    - `total_slippage_usd: float = 0.0`
    - `total_fixed_cost_usd` continues to track explicit fixed USD outflows deducted from `v_out_usd` (gas + un-netted fixed fees + modeled slippage deduction where not already reflected in `v_out_usd`).
- **Dynamic Chain Gas Oracle (`src/arb_monitor/collectors/gas_oracle.py` + `config/chain_registry.yaml`):**
  - Extend `chain_registry.yaml` per chain with fallback defaults:
    - `default_swap_gas_usd` (e.g., ETH `4.50`, BSC `0.15`, Arb `0.08`, Base `0.03`, Sol `0.02`, HyperEVM `0.05`, Tron `1.80`)
    - `default_transfer_gas_usd` (e.g., ETH `1.80`, BSC `0.06`, Arb `0.03`, Base `0.01`, Sol `0.005`, HyperEVM `0.02`, Tron `1.20`)
    - `default_withdraw_fee_usd` (fallback when CEX wallet metadata lacks `withdraw_fee_tokens`, e.g., ETH `5.0`, BSC `0.50`, Arb `0.50`, Base `0.50`, Sol `0.50`, Tron `1.00`)
  - `GasOracle` caches per-chain live gas estimates (TTL `60s`) using public RPC/fee endpoints + native token USD price from Stage 1 CEX quotes (`ETH`, `BNB`, `SOL`, `TRX`, `HYPE`), falling back cleanly to `chain_registry.yaml` defaults on error.
- **Per-Leg Real Cost Rules (`path_graph.py`, `multihop_sim.py`, `paper/simulator.py`):**
  1. **`CEX_SPOT_BUY` / `CEX_SPOT_SELL`**:
     - Compute `trading_fee_usd` for BOTH USD-quoted and non-USD-quoted pairs (convert quote amount using `quote_usd_rate` stored in `ResolvedEdgeData.quote_usd_rates`).
     - Compute `estimated_slippage_usd` = orderbook walk impact vs best bid/ask + thin-book queue buffer (`5–30 bps` scaled by `capital_usd / max(vol_15m_usd, 1.0)`), deducting the extra queue buffer from `out_amount`.
     - In `paper/simulator.py:_requote_exit_leg`, return actual `trading_fee_usd` and record realized exit slippage instead of hardcoded `0.0`.
  2. **`DEX_SWAP`**:
     - Gas: `max(tier.gas_cost_usd, oracle_swap_gas_usd)` when aggregator returns `0.0` (never `$0` on EVM/Tron/Solana).
     - Slippage: anchor `price_impact_pct` against spot/mid reference price (fixing `$100` anchor `impact_pct == 0.0`); add liquidity-ratio execution slippage penalty (`k * capital_usd / pool_liquidity_usd`, plus extra haircut on `is_amm_fallback`) deducted from `out_amount` and logged in `estimated_slippage_usd`.
     - Trading fee: if `quote_includes_dex_fee`, log implied LP fee (`~0.25%–0.30%`) in `trading_fee_usd` for reporting without double-deducting `out_amount`.
  3. **`ONCHAIN_WITHDRAW`**:
     - Convert `fixed_fee_tokens * token_price_usd` into `gas_fee_usd`; if `fixed_fee_tokens == 0` and `not wallet_status_verified`, deduct `default_withdraw_fee_usd` from `total_fixed_cost_usd` and log it in `gas_fee_usd`.
  4. **`ONCHAIN_DEPOSIT` / `ONCHAIN_TRANSFER`**:
     - Populate `gas_fee_usd` from `GasOracle.transfer_gas_usd(chain_id)` (including amortized ERC-20 approve cost on EVM) and add to `total_fixed_cost_usd`.
     - If `effective_transfer_tax > 0`, log USD value in `trading_fee_usd`.
  5. **`CROSSCHAIN_BRIDGE`**:
     - Use explicit `bridge_fee_usd` + `gas_cost_usd`; if `bridge_fee_usd == 0` while `from_amount_usd > to_amount_usd`, derive implied protocol fee `max(0.0, from_amount_usd - to_amount_usd - gas_cost_usd)` for `trading_fee_usd` (no double deduction).

### 2.3 Phase C — Focused Stage 3 LLM Audit (Zero System-Fact Repetition)
- **Trimmed Input Payload (`ai/prompts.py`):**
  - Replace verbose `ladder_simulations` / `price_trajectory` dumps with a compact `system_verified_facts` block (symbol, contract, chain, venues, path summary, post-cost net spread %, optimal capital USD, total cost breakdown, passed deterministic guards).
  - Directive explicitly forbids restating `system_verified_facts` numbers or repeating GoPlus booleans already evaluated by Stage 2.
- **Structured Output Contract (`models/alert.py` -> `AIDiligenceResult` v2):**
  - Keep `verdict`, `risk_score`, `root_cause_category`, `recommended_max_capital_usd`, `red_flags`, `verification_checklist_for_human` (with safe defaults on legacy fields `stability_assessment: str = ""`, `evidence_summary: str = ""` for backward compatibility).
  - Add three mandatory decision modules:
    1. `venue_asset_risk: VenueAssetRiskAssessment` (`risk_level`, `asset_risks`, `venue_risks`, `search_findings`) — focuses on tokenized stocks/RWA depeg & issuer risk, contract upgrade/mint risk, CEX/Hybrid-DEX withdrawal restrictions, maintenance, or delisting notices.
    2. `automation_complexity: AutomationComplexityAssessment` (`complexity_level`: `LOW|MEDIUM|HIGH|PROHIBITIVE`, `estimated_build_effort`, `key_blockers`) — assesses how hard it is to build an automated arb execution bot for this exact path (non-standard Hybrid-DEX signing, withdrawal whitelist/manual review, cross-chain async recovery, MEV protection, inventory pre-funding).
    3. `trade_scale: TradeScaleAssessment` (`estimated_single_trade_usd`, `estimated_daily_capacity_usd`, `scale_tier`: `MICRO_<1K|SMALL_1K_10K|MEDIUM_10K_100K|LARGE_>100K`, `scaling_bottleneck`) — estimates realistic single-clip and daily capacity given depth, withdrawal caps, and spread persistence.
- **Notification Cards (`notifier/webhook.py`):**
  - Upgrade WeCom, Feishu, and Telegram renderers to display the 3 structured LLM conclusions directly (渠道与标的风险 / 自动化搭建复杂度 / 潜在交易规模), alongside the Phase B 3-part cost breakdown (手续费 / Gas / 滑点).

### 2.4 Phase D — Graph Search Time Budget & Concentration Guardrails
- **Bounded DFS Soft Timeout (`engine/path_graph.py`):**
  - Add `max_search_seconds: float = 25.0` to `discover_multihop_paths()` (configurable via `thresholds.max_graph_search_seconds`).
  - Check `time.monotonic() >= deadline` inside the DFS loop (every 256 node expansions to avoid syscall overhead); on timeout, cleanly truncate search, return the best paths found so far, and set a telemetry flag `graph_search_truncated: bool` logged per cycle.
- **Symbol Concentration Guard (`paper/simulator.py`, `pipeline.py`, `config.py`):**
  - Add `max_symbol_trades_per_hour: int = 4` (configurable) to prevent a single tokenized-stock pair (`GRAM` / `XSTRC`) from dominating paper/alert slots.
  - Tag known RWA / tokenized-stock symbols in candidate metadata so risk & concentration reports surface them explicitly.
- **Memory & Swap Telemetry (`ops/health.py`):**
  - Record process RSS MB and system swap-used / swap-rate in periodic health snapshots to catch buffer/cache growth early.

---

## 3. Task-by-Task Implementation Plan

### Phase A: Advisory p95 Sign-Off & `>= 7%` Threshold Regime

#### Task A1: Downgrade `regular_cycle_p95` to Advisory Observability Metric
**Files:**
- Modify: `src/arb_monitor/diagnostics/report.py` (`M1ExitGateStatus`, `M1ValidationReport`, `generate_m1_report`, `render_markdown_report`, CLI parser)
- Test: `tests/unit/test_m1_diagnostics_cli.py`

**Interfaces:**
- Produces: `generate_m1_report(..., p95_advisory: bool = True)`, CLI `--p95-advisory` / `--strict-p95`, `M1ExitGateStatus.p95_advisory: bool = True`, `M1ValidationReport.observability_warnings: list[str]`.

- [x] **Step 1: Write failing tests in `tests/unit/test_m1_diagnostics_cli.py`**
  - `test_m1_report_passes_exit_gate_when_p95_exceeded_in_advisory_mode`
  - `test_m1_report_fails_exit_gate_when_strict_p95_enabled`
- [x] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_m1_diagnostics_cli.py -k "p95" -v -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
  - Expected: FAIL
- [x] **Step 3: Implement `p95_advisory` decoupling and Markdown advisory rendering in `src/arb_monitor/diagnostics/report.py`**
- [x] **Step 4: Run `tests/unit/test_m1_diagnostics_cli.py` and confirm GREEN** (20/20 PASS)
- [x] **Step 5: Commit Task A1** (`90229ee` — `feat(report): downgrade regular_cycle_p95 to advisory metric with --strict-p95 override`)

---

#### Task A2: Lift Thresholds to `>= 7%` and Tighten Graph Search Defaults
**Files:**
- Modify: `config/settings.yaml`
- Modify: `config/settings.local.yaml`
- Modify: `config/profiles/validation.example.yaml`
- Modify: `config/settings.example.yaml`
- Modify: `src/arb_monitor/config.py` (default threshold alignment if needed)
- Test: `tests/unit/test_cycle_stability_and_scoring.py`

**Interfaces:**
- Produces: `multihop_coarse_spread_pct: 0.06`, `min_handoff_net_spread_pct: 0.07`, `min_projected_arrival_spread_pct: 0.07`, `max_dynamic_hubs: 10`, `max_transform_hops: 3`.

- [x] **Step 1: Write failing test verifying candidates with `< 7%` net spread are excluded from handoff/Stage 3 under the updated profile**
- [x] **Step 2: Run targeted test and confirm RED**
- [x] **Step 3: Update YAML configs and defaults**
- [x] **Step 4: Run `tests/unit/test_cycle_stability_and_scoring.py` and `tests/unit/test_m1_diagnostics_cli.py` and confirm GREEN** (32/32 PASS)
- [x] **Step 5: Commit Task A2** (`0be2661` — `chore(config): raise spread thresholds to >=7% and tighten dynamic hub cap`)

---

### Phase B: Full-Chain Real Cost Model

#### Task B1: Extend Cost Breakdown Schema & Per-Chain Fallback Cost Registry
**Files:**
- Modify: `config/chain_registry.yaml` (`default_swap_gas_usd`, `default_transfer_gas_usd`, `default_withdraw_fee_usd`)
- Modify: `src/arb_monitor/mapping/chain_normalizer.py` (`ChainInfo` fields)
- Modify: `src/arb_monitor/models/path.py` (`SimulatedLegResult`)
- Modify: `src/arb_monitor/models/handoff.py` (`ExecutionLegSpec`)
- Modify: `src/arb_monitor/models/analysis.py` (`SpreadSimulation`)
- Modify: `src/arb_monitor/paper/models.py` (`PaperLegRealization`, `PaperTradeRecord`)
- Test: `tests/unit/test_models_and_chain_normalizer.py`

**Interfaces:**
- Produces: Backward-compatible `trading_fee_usd`, `gas_fee_usd`, `estimated_slippage_usd` on leg models and `total_trading_fee_usd`, `total_gas_fee_usd`, `total_slippage_usd` on simulation/paper models; per-chain fallback gas/withdraw defaults in `ChainInfo`.

- [x] **Step 1: Write failing tests in `tests/unit/test_models_and_chain_normalizer.py`**
  - `test_chain_registry_loads_default_gas_and_withdraw_fallbacks`
  - `test_legacy_leg_and_paper_models_deserialize_with_zero_cost_defaults`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement schema and `chain_registry.yaml` updates**
- [x] **Step 4: Run `tests/unit/test_models_and_chain_normalizer.py` and confirm GREEN**
- [x] **Step 5: Commit Task B1** (`d0ae941` — `feat(models): add 3-part cost breakdown fields and per-chain fallback cost defaults`)

---

#### Task B2: Implement Dynamic `GasOracle` Collector
**Files:**
- Create: `src/arb_monitor/collectors/gas_oracle.py`
- Modify: `src/arb_monitor/pipeline.py` (refresh oracle per cycle with TTL `60s`, pass native token prices)
- Test: `tests/unit/test_gas_oracle.py` (new)

**Interfaces:**
- Produces: `GasOracle.get_swap_gas_usd(chain_id: str) -> float`, `GasOracle.get_transfer_gas_usd(chain_id: str) -> float`, `GasOracle.get_withdraw_fallback_usd(chain_id: str) -> float` with non-throwing fallback to `ChainRegistry`.

- [x] **Step 1: Write failing tests in `tests/unit/test_gas_oracle.py`**
  - `test_gas_oracle_computes_evm_swap_and_transfer_usd_from_gwei_and_native_price`
  - `test_gas_oracle_falls_back_to_chain_registry_on_rpc_timeout`
  - `test_gas_oracle_respects_ttl_cache`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement `src/arb_monitor/collectors/gas_oracle.py` and wire into `pipeline.py`**
- [x] **Step 4: Run `tests/unit/test_gas_oracle.py` and confirm GREEN**
- [x] **Step 5: Commit Task B2** (`1c6f167` — `feat(collectors): add TTL-cached per-chain GasOracle with registry fallback`)

---

#### Task B3: Wire Full-Chain Real Costs (Fees + Gas + Slippage) into Stage 1 & Stage 2
**Files:**
- Modify: `src/arb_monitor/engine/path_graph.py` (inject real gas/withdraw fallbacks on DEX, `ONCHAIN_WITHDRAW`, `ONCHAIN_DEPOSIT` edges)
- Modify: `src/arb_monitor/engine/multihop_sim.py` (`ResolvedEdgeData.quote_usd_rates`, `ResolvedEdgeData.token_prices_usd`, 3-part cost accounting + slippage deduction across all 5 leg kinds, no double-counting)
- Modify: `src/arb_monitor/engine/scoring.py` (propagate `trading_fee_usd`, `gas_fee_usd`, `estimated_slippage_usd` into `ExecutionLegSpec`)
- Test: `tests/unit/test_multihop_graph_and_sim.py`
- Test: `tests/unit/test_engine_math.py`

**Interfaces:**
- Produces: Non-zero realistic `trading_fee_usd`, `gas_fee_usd`, `estimated_slippage_usd`, and `fee_usd` on every simulated leg; `net_profit_usd` reflects full execution cost.

- [x] **Step 1: Write failing tests in `tests/unit/test_multihop_graph_and_sim.py`**
  - `test_cex_non_usd_pair_computes_trading_fee_usd_and_queue_slippage`
  - `test_dex_swap_deducts_real_gas_fallback_and_liquidity_slippage_without_double_counting_lp_fee`
  - `test_onchain_withdraw_and_deposit_account_for_fixed_fee_usd_and_transfer_gas`
  - `test_bridge_leg_derives_implied_fee_when_lifi_fee_costs_empty`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement cost calculations in `path_graph.py`, `multihop_sim.py`, `scoring.py`, and wire `quote_usd_rates` / `token_prices_usd` from `pipeline.py`**
- [x] **Step 4: Run `tests/unit/test_multihop_graph_and_sim.py` and `tests/unit/test_engine_math.py` and confirm GREEN**
- [x] **Step 5: Commit Task B3** (`e68a695` — `feat(engine): model trading fees, on-chain gas, and execution slippage across all multihop legs`)

---

#### Task B4: Align Paper Drift Simulator & Paper Report with Real Cost Accounting
**Files:**
- Modify: `src/arb_monitor/paper/simulator.py` (`_requote_exit_leg`, `execute_paper_trade`)
- Modify: `src/arb_monitor/paper/report.py` (surface aggregate fee/gas/slippage breakdown in report)
- Test: `tests/unit/test_paper_drift_simulator.py`

**Interfaces:**
- Produces: Realized CEX/DEX/bridge/transfer costs persisted in `PaperTradeRecord` (`total_trading_fee_usd`, `total_gas_fee_usd`, `total_slippage_usd`) and summarized in `paper report`.

- [x] **Step 1: Write failing tests in `tests/unit/test_paper_drift_simulator.py`**
  - `test_paper_cex_exit_records_nonzero_trading_fee_and_realized_slippage`
  - `test_paper_trade_record_aggregates_three_part_costs_across_all_legs`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement updates in `paper/simulator.py` and `paper/report.py`**
- [x] **Step 4: Run `tests/unit/test_paper_drift_simulator.py` and confirm GREEN**
- [x] **Step 5: Commit Task B4** (`fd03409` — `feat(paper): persist and report realized trading fees, gas, and slippage`)

---

### Phase C: Focused Stage 3 LLM Audit (Zero System-Fact Repetition)

#### Task C1: Refactor `AIDiligenceResult` Schema & Trim Stage 3 Prompt Payload
**Files:**
- Modify: `src/arb_monitor/models/alert.py` (`VenueAssetRiskAssessment`, `AutomationComplexityAssessment`, `TradeScaleAssessment`, `AIDiligenceResult`)
- Modify: `src/arb_monitor/ai/prompts.py` (`SYSTEM_PROMPT_DIRECTIVE`, `build_analyst_user_payload`)
- Modify: `src/arb_monitor/ai/analyst.py` (update tool description for venue/asset/announcement queries; verify strict JSON validation & fallback)
- Test: `tests/unit/test_fsm_ai_and_webhook.py`

**Interfaces:**
- Produces: Lean `build_analyst_user_payload()` with `system_verified_facts` + `cost_breakdown` and `AIDiligenceResult` containing `venue_asset_risk`, `automation_complexity`, and `trade_scale`.

- [x] **Step 1: Write failing tests in `tests/unit/test_fsm_ai_and_webhook.py`**
  - `test_analyst_payload_omits_verbose_ladder_and_includes_cost_breakdown`
  - `test_ai_diligence_result_validates_three_focus_modules_and_legacy_defaults`
  - `test_system_prompt_explicitly_forbids_restating_system_verified_facts`
- [x] **Step 2: Run targeted tests and confirm RED**
- [x] **Step 3: Implement schema & prompt refactor in `models/alert.py`, `ai/prompts.py`, `ai/analyst.py`**
- [x] **Step 4: Run `tests/unit/test_fsm_ai_and_webhook.py` and confirm GREEN**
- [x] **Step 5: Commit Task C1** (`6e99402` — `feat(ai): refocus Stage 3 LLM audit on venue/asset risk, automation complexity, and trade scale`)

---

#### Task C2: Upgrade WeCom / Feishu / Telegram Cards with 3-Part LLM Audit & Cost Breakdown
**Files:**
- Modify: `src/arb_monitor/notifier/webhook.py` (`format_wecom_markdown`, Feishu card builder, Telegram HTML builder)
- Test: `tests/unit/test_m3a_wecom_window_and_replay.py`
- Test: `tests/unit/test_fsm_ai_and_webhook.py`

**Interfaces:**
- Produces: Alert cards displaying (1) 3-part cost breakdown (手续费 / Gas / 滑点) and (2) 3 structured LLM blocks (渠道与标的风险 / 自动化搭建复杂度 / 潜在交易规模), respecting WeCom 4096-byte & zero-backtick rules.

- [x] **Step 1: Write failing tests in `tests/unit/test_m3a_wecom_window_and_replay.py`**
  - `test_wecom_card_renders_cost_breakdown_and_three_llm_focus_sections_within_4096_bytes`
- [x] **Step 2: Run targeted test and confirm RED**
- [x] **Step 3: Update `src/arb_monitor/notifier/webhook.py`**
- [x] **Step 4: Run `tests/unit/test_m3a_wecom_window_and_replay.py` and `tests/unit/test_fsm_ai_and_webhook.py` and confirm GREEN**
- [x] **Step 5: Commit Task C2** (`f556944` — `feat(notifier): render 3-part cost breakdown and focused LLM audit blocks in alert cards`)

---

### Phase D: Graph Search Time Budget, Concentration Guard & Memory Telemetry

#### Task D1: Bounded DFS Soft Timeout in `discover_multihop_paths`
**Files:**
- Modify: `src/arb_monitor/config.py` (`ThresholdsConfig.max_graph_search_seconds: float = 25.0`)
- Modify: `src/arb_monitor/engine/path_graph.py` (`discover_multihop_paths` deadline check & truncation signal)
- Modify: `src/arb_monitor/pipeline.py` (pass `max_graph_search_seconds`, log `graph_search_truncated`)
- Test: `tests/unit/test_multihop_graph_and_sim.py`

**Interfaces:**
- Produces: Deterministic soft-timeout truncation returning best paths found before deadline, eliminating `948s` tail cycles.

- [x] **Step 1: Write failing test in `tests/unit/test_multihop_graph_and_sim.py`**
  - `test_discover_multihop_paths_truncates_cleanly_on_search_timeout_and_returns_partial_best`
- [x] **Step 2: Run targeted test and confirm RED**
- [x] **Step 3: Implement deadline guard in `path_graph.py` and wire config in `pipeline.py`**
- [x] **Step 4: Run `tests/unit/test_multihop_graph_and_sim.py` and confirm GREEN**
- [x] **Step 5: Commit Task D1** (`1b41f88` — `feat(graph): add bounded DFS time budget to eliminate multi-minute tail cycles`)

---

#### Task D2: Per-Symbol Concentration Guardrail & RSS/Swap Health Telemetry
**Files:**
- Modify: `src/arb_monitor/config.py` (`max_symbol_trades_per_hour: int = 4`)
- Modify: `src/arb_monitor/paper/simulator.py` (rolling 1h per-symbol admission cap + decision audit reason `REJECTED_SYMBOL_CONCENTRATION`)
- Modify: `src/arb_monitor/ops/health.py` (record `rss_mb` and `swap_used_mb` in health snapshots)
- Test: `tests/unit/test_m3a_sizing_and_audit.py`

**Interfaces:**
- Produces: Per-symbol hourly cap preventing single-asset dominance (`GRAM`/`XSTRC` 40/72 pattern) plus memory/swap visibility in health telemetry.

- [x] **Step 1: Write failing tests in `tests/unit/test_m3a_sizing_and_audit.py`**
  - `test_paper_simulator_caps_hourly_admissions_per_symbol_with_audit_reason`
  - `test_health_monitor_status_summary_reports_rss_and_swap_telemetry`
- [x] **Step 2: Run targeted test and confirm RED**
- [x] **Step 3: Implement concentration guard and health RSS/swap snapshot**
- [x] **Step 4: Run `tests/unit/test_m3a_sizing_and_audit.py` and confirm GREEN**
- [x] **Step 5: Commit Task D2** (`251113c` — `feat(paper,ops): add per-symbol hourly concentration guard and RSS/swap telemetry`)

---

## 4. Full Verification & Rollout Checklist

- [x] **Full unit & integration test suite:** (**287 passed, 0 failed** in `108.11s`)
  - `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
  - Expected: All existing + new tests PASS (`0` failed).
- [x] **Black-Swan regression gate:** (**9/9 PASS**, `passed=true`)
  - `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m arb_monitor.diagnostics.black_swan --json`
  - Expected: `9/9 PASS`.
- [x] **Preflight gate:** (**EXIT=0**, `observation_only=true`, `webhook_ready=true` on `config/settings.yaml --offline --strict`)
  - `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m arb_monitor.diagnostics.preflight --config config/settings.yaml --offline --strict --json`
  - Expected: `EXIT=0`, `webhook_ready=True`.
- [ ] **Post-deploy shadow verification (2h window on `43.173.122.28`):**
  - Confirm `exit_gate_passed=True` under `--p95-advisory` with p95 logged as advisory warning.
  - Confirm `0` paper trades with `total_trading_fee_usd + total_gas_fee_usd + total_slippage_usd == 0`.
  - Confirm `0` candidates below `7%` net spread entering Stage 3 or paper execution.
  - Confirm WeCom cards render all 3 LLM focus sections cleanly (`<= 4096` bytes, no system-fact repetition).
  - Confirm `graph_s` max stays `<= 30s` under `max_graph_search_seconds=25.0`.
