# Web3 Cross-Venue Arbitrage Monitor — M3-A Window Audit, WeCom Card UX Overhaul & M3-B/OKX Roadmap

> **Date**: `2026-12-03`
> **Repository**: `gorgonheart/arb-monitor`
> **Baseline**: Commit `7c714bb` (`feat(m3a): add optimal exit-precheck downsizing, AI verdict attribution and decision audit funnel`)
> **Evidence Source**: `reports/m3a_10h_validation_2026-12-03.md` (10.14h / 603 cycles on `43.173.122.28`)
> **Related Plan**: [docs/superpowers/plans/2026-12-03-arb-monitor-wecom-ux-and-window-audit.md](../plans/2026-12-03-arb-monitor-wecom-ux-and-window-audit.md)

---

## 1. Empirical Findings & Locked Rulings

The 10.14-hour validation window (`00:46 – 10:54 CST`, 603 cycles, `7c714bb`) verified rock-solid runtime stability (`0` error cycles, `0` call_failed, `0` restarts, `0` infeasible exits, `regular p95 = 53.3s`, `alerts_dispatched = 4`, `78` decision audit events across 5 outcomes), while exposing **4 concrete gaps**:

1. **P0 — `query_paper_trades` Window Anchoring Bug**: `storage.py:175-182` computes `cutoff = MAX(t0_ts) - hours` instead of `now - hours`. After 8 hours of supply silence (`02:59 – 10:54`), `--hours 10.5` silently pulled in 167 historical trades from 18 hours earlier (making 4 real trades appear as 23 feasible + 148 infeasible).
2. **P1 — Unreadable WeCom Notifications**: `webhook.py` converts raw English Feishu debug cards via `card_to_wecom_markdown`, producing dense walls of internal jargon without buy/sell prices, multi-hop path legs, transit time, semantic colors, or actionable Chinese decision cues.
3. **P1 — Invisible Supply Droughts**: Paper processes were idle for `7h 56m` with zero logs, making it impossible to distinguish "healthy idle waiting for TIER supply" from "stalled process" without cross-checking monitor Parquet tables.
4. **P2 — Unverified Optimal Downsizing & Low Supply Rate**: Only 4 trades/10h occurred (all APE at 02:34–02:59), with `ADMITTED_DOWNSIZED = 0` because all 4 APE packets cleared 2.1%–5.9% live precheck spread. Reaching 30 trades at 0.39 trades/h would waste ~76h of wall-clock waiting.

### Locked User Rulings (`2026-12-03`)

- **Ruling #1 (Next-Step Sequencing)**: Land this P0/P1 hardening + UX iteration first (window anchoring, WeCom Chinese 3-color card, idle heartbeat, controlled thin-pool downsizing replay), then immediately advance to **M3-B Black-Swan Replay Suite** and **M3.5 OKX Expansion** to widen real multi-venue supply rather than waiting 76h on a single CEX.
- **Ruling #2 (WeCom Card Format)**: Use WeCom native `markdown` (<= 4096 bytes, no backticks) with 3-color semantic highlights (`<font color="info|warning|comment">`), Chinese decision-first layout, buy/sell prices, multi-hop leg breakdown, transit duration, stability/liquidity/security translation, AI conclusion + numbered checklist, and `[验证环境]`/`[生产环境]` badge.

---

## 2. Detailed Component Contracts

### 2.1 `now`-Anchored Paper Query & Supply-Drought Telemetry (`paper/storage.py`, `paper/report.py`, `paper/cli.py`)
- `query_paper_trades(base_dir, *, hours=None, now_ts=None, since_ts=None, anchor_mode="now")`:
  - When `since_ts` is provided, filter `t0_ts >= since_ts` (and `t0_ts <= now_ts` when `now_ts` is set).
  - When `hours` is provided:
    - `anchor_mode="now"` (default): `anchor = now_ts or datetime.now(timezone.utc)`, `cutoff = anchor - timedelta(hours=hours)`.
    - `anchor_mode="latest_trade"`: legacy behavior (`MAX(t0_ts) - hours`) retained for explicit offline historical inspection.
- `PaperDriftReport` adds:
  - `window_start_ts: datetime | None = None`
  - `window_end_ts: datetime | None = None`
  - `last_trade_ts: datetime | None = None`
  - `idle_since_last_trade_hours: float | None = None`
  - `active_supply_hours: int = 0` (distinct UTC hour buckets containing at least 1 paper trade or decision event)
  - `anchor_mode: Literal["now", "latest_trade"] = "now"`
- `paper/cli.py` `report` subcommand adds `--since` (ISO-8601 UTC/offset timestamp) and `--anchor-mode {now,latest_trade}` (default `now`).

### 2.2 Native Chinese 3-Color WeCom Alert Cards (`config.py`, `notifier/webhook.py`, `pipeline.py`)
- `WebhookConfig` adds `env_label: str | None = None` (e.g. `"验证环境"` in `validation.example.yaml`, `"生产环境"` in `production.example.yaml`).
- `format_wecom_markdown(candidate, ai_verdict, diligence, *, packet=None, env_label=None)`:
  - Zero backticks (WeCom markdown compatibility).
  - Structure:
    1. **Headline**: `### 🟢/🟡/🔴 [环境标签] 结论｜SYMBOL 净价差 +X.XX%`
    2. **Action Quote**: `> **动作建议**：<font color="info|warning">...分档/评分/建议试单规模...</font>`
    3. **一、交易路径与收益**: buy/sell venues + prices, route type, multi-hop path summary & estimated transit seconds (when `packet` provided), trial vs. optimal size & expected net profit USD.
    4. **二、稳定性与安全**: duration minutes + human-readable decay trend (`价差稳定` / `正在收口` / `持续扩大`), 15m bilateral turnover (+ low sell warning), wallet verification (`已验证` / `未验证（需人工核实充提）`), GoPlus tax & risk flags.
    5. **三、AI 尽调与核查清单**: risk score, root cause, evidence summary, numbered human verification checklist.
  - Byte-length guard: safely truncates evidence/checklist if UTF-8 bytes approach WeCom's 4096-byte limit.
- `format_health_wecom_markdown(event, *, env_label=None)`: localized Chinese 3-color system health card.
- `WebhookNotifier.dispatch(..., packet=None)` passes `packet` and `self.config.env_label` to WeCom formatter (including when a WeCom URL is placed in `feishu_webhook_url`). `pipeline.py` passes `packet=packet`.

### 2.3 Paper Idle Heartbeat (`paper/simulator.py`)
- Add `idle_heartbeat_minutes: float = 30.0` to `PaperDriftSimulator`.
- Track `last_activity_at` and `last_heartbeat_at` in `run_loop`; when `idle_heartbeat_minutes > 0` and no candidates are admitted for `>= idle_heartbeat_minutes`, emit `paper_idle_heartbeat` at `INFO` level with `idle_minutes`, `capital_mode`, `total_trades_so_far`, and `precheck_rejected_count`.

### 2.4 Controlled Thin-Pool Oversized Replay Test (`tests/unit/test_m3a_wecom_window_and_replay.py`)
- End-to-end deterministic replay proving `optimal` (`$5,000`) on a thin pool where `$5,000` and `$2,500` suffer negative/sub-marginal slippage while `$1,000` clears marginal spread → downsizes to `$1,000`, writes `ADMITTED_DOWNSIZED` to `paper_decisions.jsonl`, persists `downsized_from_usd=5000.0`, and surfaces `downsized_trades=1` + `decision_funnel["ADMITTED_DOWNSIZED"]=1` in `generate_paper_drift_report`.

---

## 3. Immediate Follow-On Roadmap (Post-Merge)
1. **M3-B Black-Swan Replay Suite**: Deterministic offline replay of S1–S5 scenarios (25%–60% real gap, LUNA death spiral, transfer pause, bridge congestion, split mismatch) under `production.example.yaml` (20% threshold).
2. **M3.5 Tier-1 CEX Expansion (OKX Wave 1)**: Enable read-only `okx` with live wallet verification and `(chain_id, contract_address)` mapping to multiply real multi-venue `CEX_CEX` and `CEX_DEX` supply.
