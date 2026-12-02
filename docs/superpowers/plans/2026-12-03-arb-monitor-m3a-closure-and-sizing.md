# M3-A Paper Sizing, AI Attribution & Decision Audit Implementation Plan

> **Date**: `2026-12-03`
> **Spec**: [docs/superpowers/specs/2026-12-03-arb-monitor-m3a-closure-and-sizing-design.md](../specs/2026-12-03-arb-monitor-m3a-closure-and-sizing-design.md)
> **Baseline**: `71f4b37` (`docs(m3a): record 2h post-hardening validation window (127 cycles, gate2 delivered)`)
> **Constraint**: Strict Read-Only Invariant (zero private keys, zero order/withdraw/signing calls); 100% backward-compatible Parquet schema evolution.

## Task Breakdown (TDD)

### Task 1: Paper Models & Storage (`paper/models.py`, `paper/storage.py`)
- Add `ai_verdict: str | None = None` and `downsized_from_usd: float | None = None` to `PaperTradeRecord`.
- Add `DecisionOutcome` and `PaperDecisionEvent` Pydantic models.
- Append nullable `ai_verdict` (`string`) and `downsized_from_usd` (`float64`) to `PAPER_TRADES_ARROW_SCHEMA` and `_record_to_row`.
- Add `append_paper_decision` and `query_paper_decisions` JSONL helpers for `<data_dir>/paper_decisions.jsonl`.
- Verify legacy Parquet rows without the two new columns read back as `None`.

### Task 2: Optimal Exit-Precheck Dynamic Downsizing & Decision Auditing (`paper/simulator.py`, `paper/cli.py`)
- Add `min_precheck_net_spread_pct: float | None = None` and `enable_optimal_downsizing: bool = True` to `PaperDriftSimulator`.
- Implement `_resolve_downsize_ladder`, `_scale_legs_for_capital`, and `_precheck_and_size_entry`.
- When `capital_mode == "optimal"` and live exit precheck fails or returns net spread `< min_precheck_net_spread_pct`, step down along the ladder to the largest feasible size passing the threshold, recording `downsized_from_usd`.
- Emit `PaperDecisionEvent` to `paper_decisions.jsonl` and `INFO` logs for every candidate inspected in `poll_and_simulate_once`.
- Wire `--no-optimal-downsize` and `--min-precheck-spread-pct` in `paper/cli.py`.

### Task 3: Report AI Attribution & Decision Funnel (`paper/report.py`)
- Add `by_ai_verdict`, `downsized_trades`, and `decision_funnel` to `PaperDriftReport`.
- Compute `by_ai_verdict` strictly over feasible exits (`None` → `"UNKNOWN"`).
- Aggregate `paper_decisions.jsonl` within the report window into `decision_funnel`.
- Render `Downsized Optimal Trades`, **Breakdown by AI Verdict**, and **Entry Decision Funnel** in Markdown.

### Task 4: Verification & Signoff
- Run `pytest tests/unit/test_m3a_sizing_and_audit.py -v`.
- Run full regression suite `pytest -q` and confirm `test_paper_package_maintains_strict_readonly_boundary` passes.
