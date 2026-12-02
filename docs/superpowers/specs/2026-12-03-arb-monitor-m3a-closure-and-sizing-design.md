# Web3 Cross-Venue Arbitrage Monitor — M3-A Paper Sizing, AI Attribution & Decision Audit Design

> **Date**: `2026-12-03`
> **Repository**: `gorgonheart/arb-monitor`
> **Baseline**: Commit `71f4b37` (`docs(m3a): record 2h post-hardening validation window (127 cycles, gate2 delivered)`)
> **Evidence Source**: `reports/m3a_2h_hardening_validation_2026-12-02.md` (2.15h / 127 cycles on `43.173.122.28`)
> **Workflow Stage**: `/superpower:brainstorming` Design Spec (ready for `/superpower:writing-plans` & TDD execution)

---

## 1. Intent, Empirical Findings & Locked Rulings

The 2.15-hour post-hardening validation window (`71f4b37`, 21:51–00:01 CST, 127 cycles) confirmed that the `40ff0a6` / `f278dd6` fixes closed the P0 accounting bug (`0` phantom losses; historical 24h recomputation matches manual audit `+$492.88` trial / `+$1,268.00` optimal), delivered WeCom alerts (`alerts_dispatched=2`, `0` errors), enforced per-canonical deduplication (`3` MEME packets → `1` trade per batch), and brought regular-cycle latency down to `p95 = 44.6s` (`429 = 2`, `call_failed = 0`).

However, the 2h window surfaced **3 remaining M3-A closure gaps** that must be resolved before running the 8–12h clean validation window toward the 30-trade M3 Exit Gate:

1. **Unattributed `TIER_A` AI Status**:
   - All 6 `TIER_A_TRIAL_EXEC` packets in the window carried `ai_verdict = UNCERTAIN` or `SKIPPED`, and 2 of them entered paper normally because `require_ai_verdict_for_tier_b` intentionally gates only `TIER_B_AI_AUDIT_FIRST`.
   - Currently `PaperTradeRecord` does not persist `ai_verdict`, so M3 reports cannot separate AI-confirmed vs. unaudited `TIER_A` performance.
2. **Scale-Backlash in `optimal` Mode (MEME `$500` vs. `$2,500`)**:
   - At `22:26`, the exact same MEME path yielded **`+$0.28`** in `trial` (`$500`) and **`-$45.62`** in `optimal` (`$2,500`), because the Stage 2 capacity ladder overestimated exit depth on a thin 3–4% pool.
   - Today's `precheck_exit_before_entry` only verifies whether the exit quote *succeeds* (`fail_reason is None`), not whether the live exit quote at `$2,500` still clears positive/marginal net spread—allowing unprofitable oversized `optimal` trades to lock `t0`.
3. **Opaque Paper Entry Decision Funnel**:
   - Throughout the 2.15h window, paper process logs emitted only `collector_domain_miss` with zero `paper_entry_*` or `paper_entry_exit_precheck_failed` events, forcing operators to reverse-engineer "9 TIER packets → 2 trades" manually from Parquet tables.

### Locked User Rulings (`2026-12-03`)

- **Ruling #1 (`TIER_A` AI Policy & Attribution)**: Keep current admission semantics—`TIER_B_AI_AUDIT_FIRST` strictly requires `ai_verdict == "OPPORTUNITY"` while `TIER_A_TRIAL_EXEC` remains exempt from AI gating for fast small-ticket trial execution. Persist `ai_verdict` on every `PaperTradeRecord` (nullable for legacy Parquet compatibility) and render a `by_ai_verdict` performance breakdown in `PaperDriftReport` and Markdown output.
- **Ruling #2 (`optimal` Exit-Precheck Dynamic Downsizing)**: Upgrade `precheck_exit_before_entry` for `capital_mode == "optimal"` to perform **live exit-precheck ladder downsizing**. When the target `optimal_capital_usd` fails live exit requote OR yields a live precheck net spread below `min_precheck_net_spread_pct` (defaulting to `settings.thresholds.marginal_capacity_spread_pct`), step down through smaller ladder sizes (`capacity.simulations` / `thresholds.ladder_sizes_usd` / `recommended_trial_capital_usd`) and execute at the **largest capital size that passes live exit feasibility and spread checks**. Reject entry only when even the smallest viable size fails.
- **Ruling #3 (Structured `paper_decisions.jsonl` Audit Stream + Report Funnel)**: Persist every candidate admission/rejection decision in `poll_and_simulate_once` as a structured JSONL event to `<data_dir>/paper_decisions.jsonl` (and log at `INFO` level to stderr/stdout), and aggregate the trailing-window decision funnel (`decision_funnel`, `precheck_rejected_count`, `downsized_count`) directly inside `PaperDriftReport` and its Markdown/JSON views.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
- **G1 (Schema-Safe `ai_verdict` & `downsized_from_usd` Attribution)**: Extend `PaperTradeRecord` and `PAPER_TRADES_ARROW_SCHEMA` with nullable `ai_verdict` (`string`) and `downsized_from_usd` (`float64`), preserving 100% backward compatibility with historical `paper_trades` Parquet partitions via DuckDB `union_by_name`.
- **G2 (Live Exit-Precheck Dynamic Downsizing)**: Prevent `optimal`-mode scale-backlash by checking both exit feasibility and live precheck net spread against `min_precheck_net_spread_pct`, stepping down along feasible capital tiers and proportionally rescaling entry/transit/exit leg amounts before locking `t0`.
- **G3 (Auditable Paper Decision Funnel)**: Write every poll decision (`ADMITTED`, `ADMITTED_DOWNSIZED`, `REJECTED_AI_VERDICT`, `REJECTED_IN_FLIGHT`, `REJECTED_COOLDOWN`, `REJECTED_CANONICAL_DEDUP`, `REJECTED_MAX_CONCURRENT`, `REJECTED_EXIT_PRECHECK`) to `<data_dir>/paper_decisions.jsonl` and expose a dedicated funnel section in `arb-monitor-paper report`.
- **G4 (Zero-Regression Operator Ergonomics)**: Keep all existing CLI commands, M3 Exit Gate formulas (feasible-only aggregation), and strict read-only boundaries intact.

### Non-Goals
- No tightening of `TIER_A_TRIAL_EXEC` AI gating (per Ruling #1).
- No changes to upstream Stage 2 `capacity_calc.py` or `scoring.py` thresholds in this iteration.
- No live order execution, private keys, or wallet signing (strictly read-only).

### Anti-Goals
- **NEVER** break reading legacy `paper_trades/dt=*/part-*.parquet` files that lack `ai_verdict` or `downsized_from_usd`.
- **NEVER** inflate `total_trades` or M3 Exit Gate counts with precheck-rejected candidates (rejected candidates belong strictly in `paper_decisions.jsonl` and `decision_funnel`).
- **NEVER** allow `paper_decisions.jsonl` I/O errors to crash the paper simulation loop (best-effort append with warning fallback).
- **NEVER** violate the read-only AST boundary verified by `test_paper_package_maintains_strict_readonly_boundary`.

---

## 3. Detailed Component Contracts

### 3.1 Paper Models & Schema Evolution (`paper/models.py`, `paper/storage.py`)

#### `src/arb_monitor/paper/models.py`
- Extend `PaperTradeRecord`:
  ```python
  ai_verdict: str | None = None
  downsized_from_usd: float | None = None
  ```
- Add `PaperDecisionEvent(BaseModel)`:
  ```python
  DecisionOutcome = Literal[
      "ADMITTED",
      "ADMITTED_DOWNSIZED",
      "REJECTED_AI_VERDICT",
      "REJECTED_IN_FLIGHT",
      "REJECTED_COOLDOWN",
      "REJECTED_CANONICAL_DEDUP",
      "REJECTED_MAX_CONCURRENT",
      "REJECTED_EXIT_PRECHECK",
  ]

  class PaperDecisionEvent(BaseModel):
      ts: datetime
      candidate_id: str
      path_signature: str
      target_canonical_id: str
      target_symbol: str
      handoff_tier: HandoffTier
      ai_verdict: str
      capital_mode: Literal["trial", "optimal"]
      requested_capital_usd: float
      admitted_capital_usd: float | None = None
      outcome: DecisionOutcome
      reason: str | None = None
      precheck_net_spread_pct: float | None = None
  ```

#### `src/arb_monitor/paper/storage.py`
- Append two **nullable** fields to `PAPER_TRADES_ARROW_SCHEMA`:
  - `pa.field("ai_verdict", pa.string(), nullable=True)`
  - `pa.field("downsized_from_usd", pa.float64(), nullable=True)`
- Update `_record_to_row()` to serialize `ai_verdict` and `downsized_from_usd`.
- Existing `query_paper_trades()` already projects missing columns via `_missing_field_projection()`, so legacy Parquet files automatically yield `None` for both new columns.
- Add lightweight JSONL helpers in `storage.py`:
  - `append_paper_decision(base_dir: Path, event: PaperDecisionEvent) -> None`: appends one compact JSON line to `base_dir / "paper_decisions.jsonl"` (creates parent dir if needed; swallows & warns on OS errors).
  - `query_paper_decisions(base_dir: Path, *, hours: float = 168.0, now_ts: datetime | None = None) -> list[PaperDecisionEvent]`: reads `base_dir / "paper_decisions.jsonl"` if present, filters `ts >= cutoff` (UTC-normalized), and skips malformed lines safely.

---

### 3.2 Dynamic Downsizing & Decision Auditing (`paper/simulator.py`, `paper/cli.py`)

#### `src/arb_monitor/paper/simulator.py`
- Add optional constructor parameters (with safe defaults):
  - `min_precheck_net_spread_pct: float | None = None` — when `None`, resolves to `float(settings.thresholds.marginal_capacity_spread_pct)` (e.g. `0.005` in validation, `0.05` in production).
  - `enable_optimal_downsizing: bool = True` — enables ladder downsizing during `precheck_exit_before_entry` when `capital_mode == "optimal"`.
- Add helper `_resolve_downsize_ladder(self, packet: ExecutionCandidatePacket, requested_capital_usd: float) -> list[float]`:
  1. Start with `[requested_capital_usd]`.
  2. If `self.capital_mode == "optimal"` and `self.enable_optimal_downsizing`:
     - Collect candidate smaller sizes strictly `< requested_capital_usd` and `> 0.0` from:
       - `packet.capacity.simulations` (feasible simulations, descending by `capital_usd`),
       - `self.settings.thresholds.ladder_sizes_usd`,
       - `packet.recommended_trial_capital_usd`.
     - Deduplicate (within `1e-6`) and sort descending.
  3. Return the ordered list of sizes to probe from largest to smallest (e.g. `[2500.0, 1000.0, 500.0, 250.0, 100.0]`).
- Add helper `_scale_legs_for_capital(self, packet: ExecutionCandidatePacket, target_capital_usd: float) -> tuple[list[ExecutionLegSpec], float, float]`:
  - If `target_capital_usd` matches `packet.recommended_trial_capital_usd` (within `1e-6`) and `packet.trial_legs` is non-empty, use `packet.trial_legs` directly (exact Stage 2 simulation).
  - If `target_capital_usd` matches `packet.optimal_capital_usd` (within `1e-6`) and `packet.legs` is non-empty, use `packet.legs` directly.
  - Otherwise, compute `scale = target_capital_usd / base_capital_usd` from `packet.legs` (or `packet.trial_legs`) and scale `in_amount`, `expected_out_amount`, `min_out_amount` on each leg proportionally, while keeping fixed withdrawal/gas `fee_usd` unchanged (conservative, realistic fixed-cost model; CEX percentage fees scale with `in_amount`).
- Upgrade `_precheck_exit_legs(self, packet: ExecutionCandidatePacket, now: datetime)` → `_precheck_and_size_entry(self, packet: ExecutionCandidatePacket, now: datetime) -> tuple[bool, float | None, list[ExecutionLegSpec] | None, float | None, str | None]`:
  - Returns `(ok, admitted_capital_usd, admitted_legs, precheck_net_spread_pct, fail_reason)`.
  - For each `candidate_cap` in `_resolve_downsize_ladder(packet, requested_cap)`:
    1. Build scaled legs and run `_requote_exit_leg` across `exit_legs`.
    2. If any exit leg fails: record `last_reason = fail_reason`, continue to next smaller size (if downsizing enabled).
    3. Compute `live_net_profit = current_amount - candidate_cap - fixed_cost_usd` and `live_net_spread = live_net_profit / candidate_cap`.
    4. If `self.capital_mode == "optimal"` and `self.enable_optimal_downsizing` and `live_net_spread < min_precheck_spread`:
       - Record `last_reason = "precheck_spread_below_marginal"` and continue to next smaller size!
    5. Otherwise return `(True, candidate_cap, scaled_legs, live_net_spread, None)`.
  - If no size passes, return `(False, None, None, last_spread, last_reason)`.
- In `execute_paper_trade(self, packet, *, override_capital_usd=None, override_legs=None, downsized_from_usd=None)`:
  - Preserve full backward compatibility when called with only `(packet)`.
  - When `override_capital_usd` / `override_legs` are provided by `poll_and_simulate_once`, use them to lock `t0` and compute `predicted_net_profit_usd` / `predicted_net_spread_pct` from the admitted legs.
  - Populate `ai_verdict=packet.ai_verdict` and `downsized_from_usd=downsized_from_usd` on `PaperTradeRecord`.
- In `poll_and_simulate_once()`:
  - Emit a `PaperDecisionEvent` via `append_paper_decision(self.sink.base_dir, event)` AND `self._logger.info("paper_entry_decision", ...)` for **every** candidate inspected in the poll:
    - `REJECTED_AI_VERDICT` when `require_ai_verdict_for_tier_b` blocks `TIER_B`.
    - `REJECTED_IN_FLIGHT` when `path_signature` is already in flight.
    - `REJECTED_COOLDOWN` when `min_repeat_interval_s` has not elapsed.
    - `REJECTED_CANONICAL_DEDUP` when `target_canonical_id` is already in flight or reached `max_per_canonical_per_cycle`.
    - `REJECTED_MAX_CONCURRENT` when `max_concurrent_trades` or `max_new_trades` is reached.
    - `REJECTED_EXIT_PRECHECK` when `_precheck_and_size_entry` fails for all ladder sizes.
    - `ADMITTED_DOWNSIZED` when admitted at `< requested_capital_usd` (increment `self.downsized_count`).
    - `ADMITTED` when admitted at full requested size.

#### `src/arb_monitor/paper/cli.py`
- Add optional flags to `arb-monitor-paper run`:
  - `--no-optimal-downsize` (`action="store_true"`, default `False` → passes `enable_optimal_downsizing=not args.no_optimal_downsize`).
  - `--min-precheck-spread-pct` (`type=float`, default `None` → overrides `min_precheck_net_spread_pct`).
- Ensure `route_structlog_to_stderr()` (or default info-level structlog) is active so `paper_entry_decision` info events are visible in `pm2` logs without polluting `--json` stdout.

---

### 3.3 Report Attribution & Decision Funnel (`paper/report.py`)

#### `src/arb_monitor/paper/report.py`
- Extend `PaperDriftReport` with backward-compatible fields:
  ```python
  by_ai_verdict: dict[str, dict[str, float | int]] = Field(default_factory=dict)
  downsized_trades: int = 0
  decision_funnel: dict[str, int] = Field(default_factory=dict)
  ```
- In `generate_paper_drift_report()`:
  - Compute `by_ai_verdict` strictly over `feasible_rows` (bucket key `str(r.get("ai_verdict") or "UNKNOWN")`): `trades`, `wins`, `win_rate`, `mean_realized_profit_usd`, `cumulative_realized_profit_usd`, `mean_drift_bps`.
  - Compute `downsized_trades = sum(1 for r in feasible_rows if r.get("downsized_from_usd") is not None)`.
  - Query `query_paper_decisions(base_dir, hours=hours)` and aggregate `Counter(ev.outcome for ev in decisions)` into `decision_funnel`.
- In `render_paper_report_markdown()`:
  - Add `| Downsized Optimal Trades | {report.downsized_trades} |` to Section 1.
  - Add **Section 2b: Breakdown by AI Verdict** table (`AI Verdict | Trades | Wins | Win Rate | Cumulative Profit (USD) | Mean Drift (bps)`).
  - Add **Section 4: Entry Decision Funnel** table/summary when `report.decision_funnel` is non-empty (showing admitted, downsized, and each rejection reason count).

---

## 4. Verification & M3-A Exit Signoff Plan

### Unit & Regression Tests (TDD)
New test suite `tests/unit/test_m3a_sizing_and_audit.py`:
1. **Ruling #1 (`ai_verdict` attribution)**:
   - `TIER_A` with `ai_verdict="UNCERTAIN"` or `"SKIPPED"` is admitted, persists `ai_verdict` to Parquet, and appears under its exact bucket in `report.by_ai_verdict`.
   - Legacy Parquet rows missing `ai_verdict` and `downsized_from_usd` read back as `None` and group under `"UNKNOWN"` without error.
2. **Ruling #2 (`optimal` dynamic downsizing)**:
   - Mock MEME thin pool: live exit at `$2,500` yields `-1.8%` net spread (`< 0.5%` marginal threshold), while `$500` yields `+1.2%`. Verify `optimal` mode automatically downsizes `$2,500 → $500`, executes at `$500`, records `capital_usd=500.0`, `downsized_from_usd=2500.0`, and emits `ADMITTED_DOWNSIZED`.
   - Mock completely dry pool: all ladder sizes fail precheck → emits `REJECTED_EXIT_PRECHECK`, writes `0` trades, does not sleep.
   - Verify `trial` mode does not downsize below `recommended_trial_capital_usd` unless explicitly failing.
3. **Ruling #3 (`paper_decisions.jsonl` & report funnel)**:
   - Single poll with mixed candidates (`TIER_B SKIPPED`, duplicate canonical, cooldown, dry-pool precheck fail, valid `TIER_A`) writes exact `PaperDecisionEvent` rows to `paper_decisions.jsonl` and aggregates them in `generate_paper_drift_report().decision_funnel` and Markdown.
4. **Read-Only Invariant**:
   - Existing `test_paper_package_maintains_strict_readonly_boundary` and full `pytest -q` pass with 0 failures.

### Live Server Rollout (`43.173.122.28`)
1. Confirm WeCom group received the 2 cards from `22:20` (closes M3-A Gate 2).
2. Deploy this iteration via TDD patch + `pm2 restart arb-paper-trial arb-paper-optimal`.
3. Run an **8–12 hour clean observation window** (filtering by `ts` rather than `cycle_number`) to collect `>= 30` feasible trades, verify `by_ai_verdict`, verify `decision_funnel` precheck interception rate, and evaluate the M3 Exit Gate.
4. Operational note: batch SSH inspection commands over a single SSH session to avoid `MaxStartups` / `fail2ban` rate-limiting.
