# Phase A (4%) Functional Validation — 43.173.122.28

- Date: 2026-11-30 (Phase A window 13:32Z → 13:56Z, ~24 min)
- Build: `51bb9ea` (main), deployed via `git archive HEAD` + existing `.venv` (**0 pip install**)
- App root: `/home/ubuntu/apps/arb-monitor` · pm2: `arb-monitor` (id 5) + `arb-paper` (id 6)
- Verdict: **6 / 6 Phase A criteria passed**, with two caveats recorded in §5
- Phase B (20%) switched in at **2026-11-30T13:56:49Z**

## 1. Deploy mechanics

| Item | Result |
| --- | --- |
| Server test suite (`.venv`, 3.11.18) | **203 passed** in 63 s |
| `.env` | md5 verified unchanged across extract; `chmod 600` untouched; `ZEROX_API_KEY` still commented out, `ZEROX_TAKER_ADDRESS` still present |
| `config/settings.yaml` | backed up as `.bak-pre-phase-a-20261130-2126` then `.bak-phase-a-final`; `.env.bak-20261130-2126` |
| `run.sh` | server-only file, survives the archive (not tracked) |
| Proxy routes | inherited from the existing config: `binance → http://127.0.0.1:7897`, all others `direct` |
| Restart | `arb-monitor` restarted twice (extract + Phase B), `arb-paper` started fresh; 0 unstable restarts |

## 2. Phase A configuration applied

```
thresholds:  net_spread_pct=0.04  coarse_spread_pct=0.03  multihop_coarse_spread_pct=0.02
             min_handoff_net_spread_pct=0.03  min_projected_arrival_spread_pct=0.01
             trial_capital_usd=500.0  min_net_profit_usd=5.0  tier_a_min_profit_usd=10.0
             max_stage2_candidates_per_cycle=40  symbol_denylist=["SNDKB"]
aggregators: enable_zerox=false  enable_kyberswap=true  provider_rate_limits{kyberswap:2.5, lifi:2.0}
scheduler:   enable_two_stage_dex_probing=true  two_stage_probe_capital_usd=500.0
             two_stage_coarse_min_net_spread_pct=-0.01
```

5-cycle smoke run before pm2 launch: exit 0, WATCHLIST candidates emitted every cycle
(`SKHY.US` 0.14–0.86 % net, `VANA` 0.66–1.61 % net), 0 candidate above 4 %.

## 3. Blocking defect found and fixed during Phase A

`paper/cli.py` treated the return value of `resolve_proxy_routes()` as a `dict`, but it returns a
`ProxyRoutingPlan` whose per-site map lives in `.routes`. `"binance" in plan` was always false, so
every site fell through to `resolve_static("auto") → None` and **arb-paper talked to Binance
directly** — `HTTP 451 restricted location` on `sapi/v1/capital/config/getall`, binance breaker
tripped, and 4 of the first 7 paper exits were falsely `insufficient_sell_liquidity` with a
−100 % realized-spread sentinel.

Evidence before the fix: monitor log 0 × 451 after the restart, paper log 6 × 451.
After the fix (`51bb9ea`, commit `fix(paper): resolve per-site CEX proxy from routing plan routes map`)
and a restart at 13:46Z: **0 × 451 / 0 × 429 / 0 × collector_call_failed** in either process, and
every paper exit requoted successfully. Regression test added:
`test_paper_collectors_use_resolved_route_map_proxy`.

Pre-fix paper trades (`dt=2026-11-30`, 7 records) were quarantined to
`data/_backup/paper_trades_preproxy_2132/` so they do not pollute the M3 drift statistics.

## 4. Acceptance criteria

| # | Criterion | Measurement | Result |
| --- | --- | --- | --- |
| 1 | Zero 0x traffic | `zerox` / `0x.org` occurrences in either pm2 log after 13:32Z: **0**; `enable_zerox=false` confirmed by config load | **PASS** |
| 2 | Denylist active | `stage1_denylist_filtered denylisted_filtered_count=2` every cycle; `SNDKB` in `candidate_packets` since 13:32Z: **0 of 287**; `latest_candidates.json`: 0; no QUARANTINED SNDKB spam | **PASS** |
| 3 | Telemetry & schema | post-fix regular cycles (13:46:30Z→): n=6, p50 **12.3 s**, p95 **15.9 s**, max 16.0 s (`collector_error_count`, `collector_429_count`, `rate_limited_edge_count` all **0**); mixed old+new `dt=2026-11-30` Parquet read with `union_by_name=true`: coarse_quotes 1.19 M rows, candidate_packets 9 562, verified_anomalies 9 562, cycle_telemetry 551, paper_trades 11 — **0 errors** | **PASS** |
| 4 | Non-empty legs | post-fix `candidate_packets`: 81 (47 REJECTED / 30 WATCHLIST / 4 QUARANTINED); handoff snapshot 11/11 packets with non-empty `legs` **and** `trial_legs`; `PaperDriftSimulator` consumed them end-to-end | **PASS** |
| 5 | M3 paper trades | 23 records in `data/timeseries/paper_trades/dt=2026-11-30/`, 23 feasible exits, real t0 → transit → t_exit requotes, `drift_bps` and `exit_quote_rtt_ms` populated (p50 RTT **498 ms**, range 44–2 873 ms) | **PASS** |
| 6 | Reports render | `reports/phase_a_smoke_report.md` (120 cycles) and `reports/phase_a_paper_report.md` (23 trades) written and readable, p10/p50/mean/p90 drift fields present | **PASS** |

Paper drift summary over the Phase A window: win rate 86.96 %, mean predicted +$1.79, mean realized
−$2.50, mean drift −102.9 bps, p10 −621 bps / p90 +5.6 bps. The M3 exit gate reports
`min_trades_ok=False`, `positive_expectancy_ok=False` — expected for a 24-minute window and a
negative-expectancy sample, **not** a functional failure.

## 5. Caveats

1. **No TIER_A / TIER_B packet was ever produced, even at 4 %.** The evaluated universe tops out at
   ~0.9 % net spread (the best single observation in the window was `VANA` 1.61 % net on DEX_CEX).
   Phase A therefore validated the **WATCHLIST → paper-trade** path, which is the path M3 depends on;
   the `TIER_A_TRIAL_EXEC` / `TIER_B_AI_AUDIT_FIRST` branches remain exercised only by unit tests.
2. Two regular cycles before the proxy fix took 31.7 s and 25.2 s (> 25 s); both were caused by the
   binance breaker retry storm inside the broken paper process competing for the same proxy. After the
   fix the regular p95 is 15.9 s.

## 6. Phase B (20 %) switch

Applied at **2026-11-30T13:56:49Z** (config `settings.yaml`, backup `.bak-phase-a-final`):

```
net_spread_pct=0.20  coarse_spread_pct=0.15  multihop_coarse_spread_pct=0.12
min_handoff_net_spread_pct=0.15  min_projected_arrival_spread_pct=0.05
trial_capital_usd=500.0  min_net_profit_usd=25.0  tier_a_min_profit_usd=35.0
max_stage2_candidates_per_cycle=40  symbol_denylist=["SNDKB"]  enable_zerox=false
```

`arb-paper` re-launched with `--tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST` (WATCHLIST removed),
`pm2 save` persisted. First Phase B cycles: `total_candidates=0`, `health_status=healthy`, 0 errors,
0 0x traffic — i.e. the production regime is quiet by construction, as predicted by the M3 readiness
analysis (§12 of `deploy_preflight_43.173.122.28.md`): nothing in the current universe clears 15 %
coarse / 20 % net, so the 24 h M1/M3 sign-off window starts from this timestamp with a clean funnel.
