# M3-A Window Audit, WeCom Card UX Overhaul & Replay Verification Plan

> **Date**: `2026-12-03`
> **Spec**: [docs/superpowers/specs/2026-12-03-arb-monitor-wecom-ux-and-window-audit-design.md](../specs/2026-12-03-arb-monitor-wecom-ux-and-window-audit-design.md)
> **Baseline**: `7c714bb`

## Tasks (TDD)
1. **Task 1 — `now`-Anchored Window & Supply-Drought Telemetry** (`paper/storage.py`, `paper/report.py`, `paper/cli.py`):
   - Default `query_paper_trades` to `anchor_mode="now"` (`now_ts - hours`) with `--since` and `--anchor-mode {now,latest_trade}` CLI flags.
   - Surface `window_start_ts`, `window_end_ts`, `last_trade_ts`, `idle_since_last_trade_hours`, `active_supply_hours` in `PaperDriftReport` and Markdown.
2. **Task 2 — Native Chinese 3-Color WeCom Alert Cards** (`config.py`, `notifier/webhook.py`, `pipeline.py`, `config/profiles/*.yaml`):
   - Add `WebhookConfig.env_label`.
   - Implement decision-first Chinese 3-color `format_wecom_markdown` & `format_health_wecom_markdown` (zero backticks, <= 4096 UTF-8 bytes).
   - Pass `packet=packet` from `pipeline.py` to `WebhookNotifier.dispatch`.
3. **Task 3 — Paper Idle Heartbeat** (`paper/simulator.py`):
   - Add `idle_heartbeat_minutes: float = 30.0` and emit `paper_idle_heartbeat` in `run_loop` during supply droughts.
4. **Task 4 — Controlled Thin-Pool Oversized Replay & Full Regression** (`tests/unit/test_m3a_wecom_window_and_replay.py`):
   - Verify full `optimal` downsizing replay end-to-end and run full `pytest -q`.
