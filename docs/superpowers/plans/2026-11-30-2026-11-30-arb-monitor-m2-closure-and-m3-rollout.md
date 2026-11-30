Arb-Monitor M2 Closure & M3 Two-Stage Rollout Plan (For agy-b)

Date: 2026-11-30
Base Commit: b24f0be (196 passed)
Target Server: ubuntu@43.173.122.28 (/home/ubuntu/apps/arb-monitor, .venv)
Execution Mode: Strict TDD (RED -> minimal GREEN -> targeted pytest -> full pytest + offline smoke -> commit & push main), followed by Phase A (4% validation) and Phase B (20% production) deployment on Ubuntu.

1. Global Constraints (Non-Negotiable)

Keep 0x Key in .env, Hard-Disable 0x in Code: Do NOT delete ARB_MONITOR__AGGREGATORS__ZEROX_API_KEY or ARB_MONITOR__AGGREGATORS__ZEROX_TAKER_ADDRESS from server .env. Disable 0x strictly via aggregators.enable_zerox: false, guaranteeing 0 HTTP requests to api.0x.org.

Read-Only Invariant: Zero private keys, zero signing, zero create_order / withdraw / swap broadcast calls anywhere in src/arb_monitor/.

Zero Environment Mutation: Never run pip install. Use existing conda alpha311 locally and /home/ubuntu/apps/arb-monitor/.venv on Ubuntu.

Decimal Ratio Semantics: All *_pct thresholds in code and YAML are decimal ratios (0.04 = 4%, 0.20 = 20%, 0.01 = 1%). Never confuse 0.04 with 0.04%.

Zero Secret Leakage: Never log API keys, proxy credentials, or webhook URLs.

2. TDD Implementation Tasks (Local Branch / Worktree → Push main)

Task 1: Hard-Disable 0x via enable_zerox: false (Zero Calls When Key Present)

Files:

Modify: src/arb_monitor/config.py, src/arb_monitor/collectors/dex_quote.py, src/arb_monitor/pipeline.py, config/settings.example.yaml

Modify Test: tests/unit/test_multisource_dex_quotes_and_amm_fallback.py

Contracts:

AggregatorsConfig.enable_zerox: bool = False (config/settings.example.yaml sets enable_zerox: false).

DexQuoteCollector.__init__ accepts enable_zerox: bool = False, wired from MonitorPipeline.from_settings().

In DexQuoteCollector._fetch_single_quote(), gate the 0x branch strictly on if self.enable_zerox and self.zerox_api_key:.

When enable_zerox=False, EVM same-chain quotes go directly to KyberSwap (2.5 rps, x-client-id: arb-monitor) -> LI.FI (2.0 rps, x-lifi-api-key).

TDD Checklist:

[ ] RED: Add/verify tests proving that even when valid zerox_api_key and zerox_taker_address are supplied, enable_zerox=False issues 0 requests to api.0x.org and routes directly to KyberSwap.

[ ] GREEN: Implement/finalize and pass targeted tests.

Task 2: Stage 1 Symbol & Canonical-ID Denylist (Block SNDKB)

Files:

Modify: src/arb_monitor/config.py, src/arb_monitor/engine/sanity_guard.py (or src/arb_monitor/pipeline.py), config/settings.example.yaml

Create/Modify Test: tests/unit/test_stage1_denylist.py (or existing sanity guard test file)

Contracts:

Add to ThresholdsConfig (code defaults remain empty [] so pure unit tests are unaffected):

symbol_denylist: list[str] = Field(default_factory=list)

canonical_id_denylist: list[str] = Field(default_factory=list)

In config/settings.example.yaml, set symbol_denylist: ["SNDKB"].

Enforce filtering inside Stage 1 filter_noisy_stage1_quotes() before discover_multihop_paths(), scan_coarse_candidates(), and max_stage2_candidates_per_cycle truncation:

Case-insensitive match on quote.symbol.strip().upper() against normalized symbol_denylist.

Case-insensitive match on quote.canonical_id.strip().lower() against normalized canonical_id_denylist.

Emit structured count (denylisted_filtered_count) in Stage 1 log / stats.

TDD Checklist:

[ ] RED: Write test feeding SNDKB, sndkb, and a normal token (e.g. SOL) through Stage 1 filtering and pipeline cycle; assert SNDKB produces 0 paths, 0 Stage 2 quote calls, and 0 QUARANTINED packets, while SOL is unaffected.

[ ] GREEN: Implement and pass targeted tests.

Task 3: Always Populate legs & trial_legs on Feasible Simulations + WATCHLIST Routing

Files:

Modify: src/arb_monitor/pipeline.py, src/arb_monitor/engine/scoring.py

Modify Test: tests/unit/test_paper_drift_simulator.py and/or tests/unit/test_scoring_and_handoff.py

Contracts:

In MonitorPipeline, whenever optimal_sim.simulation.feasible is True or trial_sim.simulation.feasible is True, build and attach non-empty legs / trial_legs on ExecutionCandidatePacket regardless of final handoff_tier (TIER_A_TRIAL_EXEC, TIER_B_AI_AUDIT_FIRST, WATCHLIST, or REJECTED).

Only emit empty legs=[] when the simulation itself is infeasible (feasible is False).

In scoring.py, ensure paths that pass all hard safety & feasibility checks (not honeypot/pausable/tax-blocked/infeasible/latency-exceeded) with positive net spread below TIER_B land in WATCHLIST (do not add a new PAPER_OBSERVE enum).

TDD Checklist:

[ ] RED: Write test with a safe, feasible path whose net spread is 0.045 (below 0.20 TIER_A threshold); assert packet.legs and packet.trial_legs are non-empty and PaperDriftSimulator.execute_paper_trade(packet) executes end-to-end without failing on missing legs.

[ ] GREEN: Implement and pass targeted tests.

Task 4: M3 Paper Drift Simulator Enhancements

Files:

Modify: src/arb_monitor/paper/models.py, src/arb_monitor/paper/simulator.py, src/arb_monitor/paper/report.py, src/arb_monitor/paper/cli.py

Modify Test: tests/unit/test_paper_drift_simulator.py, tests/unit/test_paper_cli_and_report.py

Contracts:

Per-Route max_wait_s Caps: In PaperDriftSimulator, support per-route wait ceilings (default: CEX_CEX: 120, CEX_DEX: 200, DEX_CEX: 300, DEX_DEX_CROSSCHAIN: 450, MULTI_HOP: 600, global fallback max_wait_s: 900).

Realized Exit RTT Tracking: Add exit_quote_rtt_ms: float = 0.0 to PaperTradeRecord and PAPER_TRADES_ARROW_SCHEMA (with union_by_name=True compatibility in query_paper_trades()), measuring actual wall-clock latency of t_exit orderbook / DEX requote calls.

Full Skew-Aware Drift Quantiles: In PaperDriftReport and Markdown renderer, report p10_drift_bps, median_drift_bps (p50), mean_drift_bps, and p90_drift_bps side-by-side.

CLI Defaults: Set paper run default --min-repeat-interval-s 90.0 while keeping --capital-mode (trial | optimal) and --tiers configurable.

TDD Checklist:

[ ] RED: Add tests for per-route max_wait_s clamping, non-zero exit_quote_rtt_ms persistence, and p10/p50/mean/p90 report fields.

[ ] GREEN: Implement and pass targeted tests.

Local Verification & Push Gate

Run all checks locally before pushing to main:

# 1. Full pytest suite (0 failed, 0 skipped)
$env:PYTHONPATH="src"
python -m pytest -q -p no:cacheprovider

# 2. Offline preflight
python -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json

# 3. Offline multihop dry-run
python -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --data-dir .tmp-smoke/m2_closure_smoke


Commit message:
feat(m2-m3): hard-disable 0x, add Stage 1 symbol denylist, always emit feasible legs, and enhance M3 paper drift metrics

Push to origin/main and record the commit SHA.

3. Ubuntu Deployment Runbook (43.173.122.28)

Step 1: Sync Build & Verify .env

Deploy latest main to /home/ubuntu/apps/arb-monitor and run full pytest inside ./.venv/bin/python.

Verify /home/ubuntu/apps/arb-monitor/.env:

Keep ARB_MONITOR__AGGREGATORS__ZEROX_API_KEY and ARB_MONITOR__AGGREGATORS__ZEROX_TAKER_ADDRESS untouched.

Verify LF line endings (no \r) and valid LIFI_API_KEY, Binance read-only keys, and CoinGecko key.

Backup existing config/settings.yaml to config/settings.yaml.bak-pre-phase-a (preserve existing Ubuntu proxies auto-route settings: binance -> http://127.0.0.1:7897, others direct).

Step 2: Phase A — 4% (0.04) End-to-End Functional Validation

Apply the following Phase A values in /home/ubuntu/apps/arb-monitor/config/settings.yaml (note: min_projected_arrival_spread_pct and USD profit thresholds are scaled proportionally so 4% spreads are mathematically eligible to trigger):

aggregators:
  enable_zerox: false
  enable_kyberswap: true
  provider_rate_limits:
    kyberswap: 2.5
    lifi: 2.0

scheduler:
  enable_two_stage_dex_probing: true
  two_stage_probe_capital_usd: 500.0
  two_stage_coarse_min_net_spread_pct: -0.01

thresholds:
  symbol_denylist:
    - "SNDKB"
  max_stage2_candidates_per_cycle: 40
  multihop_coarse_spread_pct: 0.02
  coarse_spread_pct: 0.03
  min_handoff_net_spread_pct: 0.03
  net_spread_pct: 0.04
  min_projected_arrival_spread_pct: 0.01
  trial_capital_usd: 500.0
  min_net_profit_usd: 5.0
  tier_a_min_profit_usd: 10.0
  max_transform_hops: 3
  max_total_legs: 5
  max_cycle_gap_s: 300.0


Run a 5-cycle smoke check first, then launch both pm2 processes:

cd ~/apps/arb-monitor

# 5-cycle smoke check
PYTHONPATH=src ./.venv/bin/python -m arb_monitor.main \
  --config config/settings.yaml --data-dir data --max-cycles 5 --print-table

# Start / restart main monitor + M3 paper simulator
pm2 restart arb-monitor || pm2 start ./.venv/bin/python --name arb-monitor --time --max-memory-restart 1800M -- \
  -m arb_monitor.main --config config/settings.yaml --print-table

pm2 delete arb-paper 2>/dev/null || true
pm2 start ./.venv/bin/python --name arb-paper --time --max-memory-restart 800M -- \
  -m arb_monitor.paper run \
  --config config/settings.yaml \
  --handoff-file data/handoff/latest_candidates.json \
  --tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST,WATCHLIST \
  --capital-mode trial \
  --min-repeat-interval-s 90 \
  --data-dir data


Phase A Exit Criteria (All 6 Must Pass Before Switching to Phase B)

Zero 0x Traffic: api.0x.org / zerox_quote request count is strictly 0.

Denylist Active: SNDKB appears 0 times in candidate_packets and latest_candidates.json (no QUARANTINED spam).

Healthy Telemetry & Schema Compatibility: collector_429_count and rate_limited_edge_count are 0 (or bounded by cooldown), regular cycle latency <= 25s, and DuckDB reads mixed old + new dt=2026-11-30 Parquet files with zero errors.

Non-Empty legs: latest_candidates.json emits TIER_A / TIER_B / WATCHLIST candidates with populated legs and trial_legs.

M3 Paper Trades Persisted: data/timeseries/paper_trades/ contains at least 3–5 completed records with real t0 -> transit -> t_exit requotes, drift_bps, and exit_quote_rtt_ms.

Both Reports Render Cleanly:

PYTHONPATH=src ./.venv/bin/python -m arb_monitor.diagnostics.report --data-dir data --hours 2 --output reports/phase_a_smoke_report.md
PYTHONPATH=src ./.venv/bin/python -m arb_monitor.paper report --data-dir data --hours 2 --output reports/phase_a_paper_report.md


Step 3: Phase B — Switch to 20% (0.20) Production Thresholds

Once all 6 Phase A criteria pass, update only the thresholds: block in /home/ubuntu/apps/arb-monitor/config/settings.yaml (keeping enable_zerox: false and symbol_denylist: ["SNDKB"] unchanged):

thresholds:
  symbol_denylist:
    - "SNDKB"
  max_stage2_candidates_per_cycle: 40
  multihop_coarse_spread_pct: 0.12
  coarse_spread_pct: 0.15
  min_handoff_net_spread_pct: 0.15
  net_spread_pct: 0.20
  min_projected_arrival_spread_pct: 0.05
  trial_capital_usd: 500.0
  min_net_profit_usd: 25.0
  tier_a_min_profit_usd: 35.0
  max_transform_hops: 3
  max_total_legs: 5
  max_cycle_gap_s: 300.0


Restart both processes with tightened M3 tiers and persist pm2 state (record the exact UTC restart timestamp so the 24h report cleanly excludes Phase A):

cd ~/apps/arb-monitor
pm2 restart arb-monitor
pm2 delete arb-paper
pm2 start ./.venv/bin/python --name arb-paper --time --max-memory-restart 800M -- \
  -m arb_monitor.paper run \
  --config config/settings.yaml \
  --handoff-file data/handoff/latest_candidates.json \
  --tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST \
  --capital-mode trial \
  --min-repeat-interval-s 90 \
  --data-dir data
pm2 save


After >= 25h of continuous Phase B uptime, generate the formal M1 and M3 sign-off reports:

PYTHONPATH=src ./.venv/bin/python -m arb_monitor.diagnostics.report \
  --data-dir data --hours 24 --max-regular-p95-s 120 \
  --required-cex-venues binance --min-cex-verified-ratio 0.0 \
  --max-error-cycle-ratio 0.02 --output reports/m1_server_24h_report.md

PYTHONPATH=src ./.venv/bin/python -m arb_monitor.paper report \
  --data-dir data --hours 168 --output reports/m3_paper_report.md
