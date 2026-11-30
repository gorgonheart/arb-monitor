# Server Deployment & Preflight Report — 43.173.122.28

- Date: 2026-11-30
- Target: `ubuntu@43.173.122.28` (Tencent Cloud, Ubuntu 24.04.4 LTS, x86_64, 4 vCPU / 7.5 GB)
- SSH key: `env/visibility-deploy.pem`
- App root: `/home/ubuntu/apps/arb-monitor`
- Result: **preflight PASS** (exit 0), full test suite **172 passed**

## 1. What was deployed

Bundle built from `git archive HEAD` (tracked files only) plus the git-ignored live config, so no secrets or local artifacts leaked into the archive:

| Item | Source | Note |
| --- | --- | --- |
| `src/`, `tests/`, `docs/`, `pyproject.toml`, `README.md` | git HEAD (`9dd3571`) | 145 entries, 356 KB |
| `config/settings.yaml` | local live config (git-ignored) | Binance enabled, 7 chains |
| `config/chain_registry.yaml` | git HEAD | chain registry |
| `.env` (Binance keys + CoinGecko key) | local `.env` | uploaded separately, `chmod 600` |

Runtime: dedicated venv `/home/ubuntu/apps/arb-monitor/.venv` (Python 3.11.18, cloned from the server's existing `alpha311` interpreter) — **the shared `alpha311` conda env was not modified**, so the co-located `realtime_data` / `alphatrade-dryrun` pm2 jobs are unaffected.

## 2. Two deployment blockers found and fixed

### 2.1 Binance geo-blocked from the server (HTTP 451)

Direct egress is rejected by Binance terms-of-service filtering:

```
https://api.binance.com/api/v3/ping   direct -> 451   via 127.0.0.1:7897 -> 200
```

The server already runs a local `mihomo` proxy on `127.0.0.1:7897` (shared with the other tenants). The deployed `config/settings.yaml` was switched from the legacy flat `proxies:` dict (`default: null`, no discovery) to the three-state per-site schema:

```yaml
proxies:
  auto_discover: true
  discover_ports: [7897]
  prefer_direct_margin_ms: 300.0
  default: "auto"
  routes: {binance: "auto", hyperliquid: "auto", ...}
```

Resolved routes after probing: `binance -> http://127.0.0.1:7897`, every other site `direct`. Original file kept as `config/settings.yaml.bak-local`.

### 2.2 `ccxt` minor-version drift broke the collector

The fresh install pulled `ccxt 4.5.94`, where the legacy `gateio` alias is gone:

```
AttributeError: module 'ccxt.async_support' has no attribute 'gateio'
tests/unit/test_final_review_regressions.py::test_ccxt_load_markets_ignores_swap_symbols...
```

The dev env runs `ccxt 4.5.53`. Pinned the server to the same version (`pip install ccxt==4.5.53`); the suite then passed. `pyproject.toml` only declares `ccxt>=4.0`, so a fresh install anywhere will hit this again — an upper bound (e.g. `<4.6`) or a `ccxt_id` migration for `gateio` is the durable fix.

Also missing from `pyproject.toml` dependencies but required at runtime: `rich` (preflight table), `fastapi` / `uvicorn[standard]` (Web Console), `python-dotenv` (`.env` loading). Installed manually; they should be declared.

## 3. Preflight results (live, `--required-venues binance`)

| Venue | Class | Enabled | Key | Route | Live currencies | Status |
| --- | --- | --- | --- | --- | --- | --- |
| binance | CEX | yes | set | proxy 7897 | 832 | ok |
| okx / gate / mexc | CEX | no | - | - | - | ok (disabled) |
| hyperliquid | HYBRID_DEX | yes | n/a | direct | 202 | ok |
| aster | HYBRID_DEX | yes | n/a | direct | 13 | ok |
| backpack | HYBRID_DEX | yes | n/a | direct | 6504 | ok |

`observation_only=True`, exit code `0`. Remaining warnings are config gaps, not defects: no LLM API key (although `llm.enabled: true`), no Telegram/Feishu webhook.

## 4. Pipeline smoke test (offline fixture replay)

`--once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json` produced the ranked candidate table plus `handoff/latest_candidates.json` and Hive-partitioned `candidate_packets` / `coarse_quotes` / `verified_anomalies` / `cycle_telemetry` parquet under `.tmp-dryrun` — pipeline wiring is intact on the target.

## 5. Operation

```bash
cd ~/apps/arb-monitor
./run.sh preflight          # live preflight (table)
./run.sh preflight-json     # machine-readable
./run.sh preflight-offline  # no network
./run.sh dryrun             # fixture replay
./run.sh live               # live read-only monitor loop
./run.sh ui                 # read-only Web Console on 127.0.0.1:8790
```

Console port was moved `8787 -> 8790`: `8787` and `8788` are already occupied by the co-located `opengeo` / `farseer` cloudflared tunnels.

## 6. Live loop (started 12:35, pm2 `arb-monitor`)

```bash
cd ~/apps/arb-monitor
pm2 start ./.venv/bin/python --name arb-monitor --time --max-memory-restart 1800M -- \
  -m arb_monitor.main --config config/settings.yaml --print-table
pm2 save            # survives reboot (pm2 startup already configured)
```

Observed after the first four cycles:

| cycle | dur | stage1 | stage2 prefetch | hubs | candidates |
| --- | --- | --- | --- | --- | --- |
| 1 (discovery) | 33.0s | - | - | - | 13 rejected |
| 3 | ~9s | 1.23s | 6.96s | 200 | 20 (17 REJECTED, 3 QUARANTINED) |
| 4 | 8.7s | 1.23s | 7.16s | 200 | 20 |

- `stage0_s = 0.0` after the initial build (mapping TTL 24h); cycle cadence 60s, CPU ~7%, RSS ~560 MB, `arb-monitor-error.log` empty, 0 restarts.
- `stage2_prefetch_s ≈ 7s` dominates the cycle — this is the LI.FI / DEX quote fan-out, not compute.

### Collector HTTP 429s under steady state (superseded by §7)

Cycles 1–2 logged ~70 `collector_call_failed` / `collector_circuit_open` for `kyberswap:eip155:1`:
``HTTP 429 Forbidden .../ethereum/api/v1/routes?...``. At the time this looked like a startup-burst
artefact that had self-cleared. The 2-hour audit in §7 shows it did **not** clear: LI.FI and KyberSwap both
return 429 continuously, and LI.FI's message is an explicit IP-level ban (`retry in 1 hour`).

### Co-located pm2 jobs

`realtime_data` and `alphatrade-dryrun` were found **stopped** (8 / 7 restarts) before the arb-monitor launch and were left untouched; the box is now at ~2% CPU / 9% RAM, not the ~97% seen earlier.

## 7. Health & intermediate-data audit (14:50, 2h15m uptime)

### 7.1 Process

| Metric | Value |
| --- | --- |
| pm2 status | `online`, 0 restarts, 0 unstable restarts |
| Uptime / CPU / RSS / threads | 2h17m / 3.2% / 649 MB / 29 |
| `arb-monitor-error.log` | 0 bytes |
| Host load / RAM / disk | 0.16 / 1.2 GB of 7.5 GB used / 68% |
| ConnectivityGuard events | none — no network pause or backoff cycle |

RSS grew 560 → 649 MB over 2h (+~90 MB), consistent with the 509 → 778 MB slope seen over 8.8h locally; not a leak cliff.

### 7.2 Cycle performance (135 cycles, 60 s cadence, no gaps)

| Metric | Value | Gate |
| --- | ---: | --- |
| Regular p50 / p95 | 9.40 s / 20.93 s | p95 < 120 s → **pass** |
| Discovery max | 42.09 s | — |
| Error cycles (`collector_error_count > 0`) | 0 / 135 (0.0%) | ≤ 2% → **pass** |
| Stage2EdgeCache hit rate | 76.9% | — |
| Coarse quotes / cycle | 2,069–2,337 (avg 2,139) | — |
| Stage1 paths / cycle | p50 16, p95 25 | — |
| Stage1 noise pools filtered | 304 | — |
| Wallet coverage (binance) | 96.84% executability (612/632 quoted) | M1 gate → **pass** |

`diagnostics.report` verdict: `exit_gate_passed=False`, solely because **observed span 2.23 h < 24 h**;
all other criteria pass. Report on server: `reports/m1_server_2h_report.md`.

### 7.3 Intermediate data

| Dataset | Files | Rows | Size | Notes |
| --- | ---: | ---: | ---: | --- |
| `coarse_quotes` | 47 | 290,896 | 9.1 MB | 210,800 NULL-chain (CEX) + 23,057 BSC + 21,443 ETH + 17,699 SOL + … |
| `candidate_packets` | 47 | 2,224 | 1.8 MB | 1,884 REJECTED + 340 QUARANTINED, **0 actionable** |
| `verified_anomalies` | 47 | 2,271 | 0.3 MB | 44 assets, 22 routes |
| `cycle_telemetry` | 47 | 135 | 0.3 MB | matches the 135 logged cycles |
| `asset_mapping.parquet` | 1 | 29,622 | 1.5 MB | `mapping_freshness.json`: `stale_venues: []` |

Total `data/` = 13 MB, single `dt=2026-11-30` partition; 47 files per dataset ≈ one flush per 5 min
(`BufferedParquetSink.flush_interval_s = 300`), so telemetry lags live by up to 5 min.

Quote coverage by venue: binance 175,032 · uniswap 29,001 · hyperliquid 20,672 · pancakeswap 17,875 ·
raydium 9,443 · orca 4,682 · aerodrome 2,950 · meteora 2,863 · curve 1,798.

### 7.4 Why nothing is actionable

- **All 340 QUARANTINED packets are the same symbol: `SNDKB`** (tokenized stock), flags
  `CORP_ACTION_SPLIT_SUSPECT` + `TOKENIZED_STOCK_UNIT_MISMATCH`, showing a fake +687% spread at score 84.9–96.8.
  The sanity guard catches it every cycle — correct behaviour, but it dominates the funnel and would look like
  the best opportunity in the board if the quarantine drawer were ignored.
- **1,884 REJECTED, median net spread −0.003% / max +0.04%** — no real dislocation after fees.
- Hard-reject reasons: `insufficient_liquidity` 1,221 · `insufficient_dex_liquidity` 475 · `no_bridge_route` 107 ·
  `insufficient_buy_liquidity` 87 · `insufficient_sell_liquidity` 14 · `TRANSFER_PAUSABLE` 13 ·
  `bridge_latency_exceeded` 1.
- AI verdict: 2,211 `SKIPPED` / 13 `TRAP`, `ai_calls_count = 0` — `llm.enabled: true` but no API key, so Stage 3
  never actually calls a model. The 13 TRAP verdicts come from the deterministic security flags.

### 7.5 Real defect: LI.FI is IP-banned, KyberSwap is burst-limited

2h of logs: 912 `collector_call_failed` (all `HTTP 429`) and 2,908 `collector_circuit_open` warnings.

| op | failed calls | partitions |
| --- | ---: | --- |
| `lifi_samechain_quote` | 309 | `lifi:eip155:1`, `lifi:eip155:56` |
| `kyberswap_quote` | 303 | `kyberswap:eip155:1`, `:56` |
| `fetch_bridge_quote` | 300 | LI.FI bridge |

Controlled probe (concurrency 5 × 20 requests):

```
kyberswap direct        {200: 20}
kyberswap via 7897      {200: 20}
lifi same-chain direct  {429: 20}      <-- every request
lifi same-chain via 7897{400: 20}      <-- reaches API (400 = missing fromAddress in probe)
```

LI.FI body: `{"message":"Rate limit exceeded, retry in 1 hour","code":1005}` — an IP-level quota ban, not a burst
artefact and not geo-blocking (`/v1/chains` still returns 200). Consequences:

1. Every LI.FI same-chain quote and bridge quote fails → EVM DEX legs (`eip155:1`, `eip155:56`) lose their primary
   fallback; only KyberSwap serves them, and only between bursts.
2. `insufficient_dex_liquidity` (475) is emitted by `multihop_sim.py:200-210` whenever the DEX ladder is missing —
   which includes quote-fetch failure, so part of that bucket is blindness, not real illiquidity.
3. `collector_error_count` stays 0 because it does not count `collector_call_failed` — telemetry says "healthy"
   while 21% of candidates die at the DEX leg.

Fix options (not applied —需要你确认):

- Pin `routes.lifi: "http://127.0.0.1:7897"` + `routes.kyberswap: "http://127.0.0.1:7897"` in the server config and
  restart. Probe shows both work through the proxy. Trade-off: ~400 ms extra latency per quote and load on the
  shared mihomo instance.
- Or lower `rate_limit_rps` / concurrency for these two partitions so the burst stays under the free quota.
- Or obtain a LI.FI API key (free tier raises the per-IP ceiling) and stop sharing the ban with the datacenter IP.

## 8. Aggregator keys + provider-scoped rate limiting (15:50–16:10)

### 8.1 What the keys actually do (verified, not assumed)

| Provider | Probe result | Verdict |
| --- | --- | --- |
| LI.FI with `x-lifi-api-key` | `200` on ETH / BSC / Arbitrum same-chain quotes | key works, ban lifted |
| 0x v2 with `0x-api-key` | **`400 INPUT_INVALID` on every chain** | key inert — see below |
| 0x v2 with a real address as `taker` | `200`, `buyAmount` returned | key valid, parameter invalid |

0x v2 rejects the code's default taker: `Invalid ethereum user address. User address must be
greater than 0x…ffff` — the default `0x…dEaD` (0xdEaD < 0xFFFF) fails validation, and omitting `taker`
returns `Required`. So enabling `zerox_api_key` with the shipped default produced **100% EVM quote
failure**, and because the 0x branch returned `None` instead of falling through, KyberSwap and LI.FI
were never reached — a silent blackout of every EVM leg. Confirmed by 174 `HTTP 400` in 3 cycles.

### 8.2 Code changes deployed (all covered by tests)

| File | Change | Why |
| --- | --- | --- |
| `collectors/dex_quote.py` | 0x / 1inch branches now fall through on failure instead of `return None`; KyberSwap sends `x-client-id: arb-monitor`; new `zerox_taker_address` override | a provider that cannot answer must not black out the chain |
| `collectors/base.py` | limiter is now **shared per provider** (process-wide, keyed by loop+provider) while breakers stay per `provider:chain`; `provider_rate_limits` override; long-window 429 → `CircuitBreaker.trip(cooldown)` without instant retries; new `rate_limit_cooldown_s()` parses `retry in N minutes/hours` | upstream quotas are per provider: 4 chains × 5 rps = 20 rps blew the 3 rps Kyber / 5 rps 0x budgets |
| `collectors/bridge_lifi.py` | bridge quotes join the shared `lifi` budget via `partition_key="lifi:bridge"` | same-chain and bridge were consuming one quota from two independent limiters |
| `config.py`, `pipeline.py`, `config/settings*.yaml` | `aggregators.provider_rate_limits` + `zerox_taker_address` wired through | budget is configurable per deployment |
| tests | `test_provider_rate_limits_and_429_cooldown.py` (4) + 2 fall-through regression tests in `test_multisource_dex_quotes_and_amm_fallback.py` | 178 passed locally and on the server |

Defaults shipped: `kyberswap: 2.5`, `lifi: 2.0`, `zerox: 4.0` rps, all chains sharing one budget each.

### 8.3 Verification (8 cycles after the final restart)

| Metric | Before (12:35–15:49, 194 cycles) | After (16:03–16:10, 8 cycles) |
| --- | ---: | ---: |
| `collector_call_failed` / `circuit_open` warnings | 1,446 / 2,908 | **0 / 0** |
| `insufficient_dex_liquidity` rejects | 475 | **0** |
| `no_bridge_route` rejects | 107 | **0** |
| Cycle duration | 9–16 s | 23–30 s |
| Coarse quotes / cycle | 2,074 | 2,079 |
| RSS / CPU / threads | 649 MB / 3.2% | 586 MB / 4.8% / 30 |

The two "blindness" reject buckets disappeared entirely, which is the direct proof that EVM DEX legs
now receive exact quotes. The longer cycles are the intended trade-off: quote requests are now
serialised against real provider budgets instead of being fired at 20 rps and 429'd.

### 8.4 Follow-ups

1. **0x needs a real taker address** to activate: `ARB_MONITOR__AGGREGATORS__ZEROX_TAKER_ADDRESS=<wallet>`.
   Until then every EVM leg pays one wasted 0x round-trip (400) before falling through to KyberSwap.
2. `cycle_number` restarts at 1 on every process restart and collides inside the same `dt=` partition —
   the calibration report must sort by `ts`, not `cycle_number`.
3. Still open from the 5-point list: two-stage anchor probing (request $500 first, fan out to
   $100/$5000 only if the mid tier is live) and splitting `quote_rate_limited` from
   `insufficient_dex_liquidity` in telemetry.

## 9. 0x activation with a real taker address (17:12 restart)

### 9.1 Pre-flight probe (server side, before restart)

`.env` now carries `ZEROX_TAKER_ADDRESS=0x2B94…3441` (42 chars, `int > 0xFFFF` → passes 0x's
`must be greater than 0x…ffff` rule). Probed with the exact headers the collector sends:

| Endpoint | Result |
| --- | --- |
| `0x /swap/allowance-holder/quote` eip155:1 | `200` buyAmount 60389552401806434 |
| … eip155:56 | `200` |
| … eip155:42161 | `200` |
| … eip155:8453 | `200` |
| `li.quest /quote` same-chain ETH | `200` tool=sushiswap |
| `li.quest /quote` ETH→BSC bridge | `200` tool=squid |

### 9.2 One config defect found and fixed during rollout

The `.env` shipped with **CRLF** line endings. `python-dotenv` tolerates it, but any shell that
sources the file (`run.sh`) gets a trailing `\r` inside the value — the HTTP client then raises
`LocalProtocolError: Illegal header value b'…\r'`. The deployed `.env` was normalised to LF
(backup kept as `.env.bak-<HHMM>`); values verified quote-free and `\r`-free after load.

### 9.3 Verification (12 cycles, 17:12–17:24)

| Metric | Before taker (§8 run) | After taker |
| --- | ---: | ---: |
| `collector_call_failed` / `circuit_open` / HTTP 4xx-5xx in log | 0 / 0 / 174×400 (earlier run) | **0 / 0 / 0** |
| Cycle duration | 23–30 s | **13.7–14.0 s** |
| `stage2_prefetch_s` | ~18 s | **10–11 s** |
| Coarse quotes / cycle | 2,079 | **2,439** |
| `collector_error_count` | 0 | 0 |
| pm2 restarts / unstable | — | 3 (manual) / 0 |
| CPU / RSS / threads | 4.8% / 586 MB / 30 | 4.0% / 606 MB / 30 |

Zero `HTTP 400` over 12 cycles is the direct proof that 0x now answers on the first hop: before the
taker fix the same configuration produced 174 rejections in 3 cycles. Cycle time dropped back because
EVM legs no longer burn a doomed 0x round-trip before reaching KyberSwap / LI.FI, and the shared
provider budgets are no longer saturated by retries.

EVM ladder depth is steady per minute after the restart: `uniswap 169`, `pancakeswap 126–127`,
`curve 12`, `aerodrome 20` — no minute-level dropout, which is what the earlier 429 storms looked like.

### 9.4 State of the 5-point hardening list

| # | Item | Status |
| --- | --- | --- |
| 1 | Limiter scoped per provider, breaker per chain | done (§8.2) |
| 2 | KyberSwap `x-client-id` | done (§8.2) |
| 3 | Respect long-window 429, no instant retry | done (§8.2) |
| 4 | Two-stage anchor probing ($500 first) | **not started** |
| 5 | Split `quote_rate_limited` / `circuit_open` from real illiquidity in telemetry | **not started** |

## 10. Status check at 19:50 (2h37m after the taker restart)

| Item | Value |
| --- | --- |
| pm2 | online, 2h37m uptime, 3 manual restarts, 0 unstable |
| CPU / RSS / threads | 3.3% / 618 MB / 30 |
| Host | load 0.00, 1.29 GB of 7.7 GB used, disk 68% |
| Cycles | 180 in the 3h report window, no gap > 90 s |
| regular p50 / p95 | 14.81 s / 33.42 s (gate 120 s) |
| discovery max | 72.44 s |
| `collector_call_failed` / `circuit_open` / HTTP 4xx | **0 / 0 / 3** (1×400, 2×404, debug-level `domain_miss`) |
| error.log | only the `KeyboardInterrupt` from the 17:12 pm2 restart |
| Edge cache hit rate | 77.75% |
| Data | 38 MB, 147–148 files/dataset, coarse_quotes 923,602 rows, candidate_packets 7,686 |

`diagnostics.report` → `reports/m1_server_3h_report.md`: only failing gate is **span 2.98 h < 24 h**;
p95, binance coverage (96.84%) and error budget all pass.

Funnel over the window: 540 QUARANTINED (all SNDKB) + 2,632 REJECTED, **0 actionable**. Hard rejects:
`insufficient_liquidity` 2,166 · `insufficient_buy_liquidity` 245 · `insufficient_sell_liquidity` 119 ·
`bridge_latency_exceeded` 101 · `TRANSFER_PAUSABLE` 19 · `no_bridge_route` 1 ·
**`insufficient_dex_liquidity` 0** — the last one is the proof that EVM ladder fetching is healthy now.
Rejected net spread p50 −0.0042%, p90 +0.0184%, max +0.0383%: the market simply has no dislocation.

Two things worth flagging:

1. **`aster` executability is 0%** (57 quoted, 0 verified) — not an M1 gate (only binance is required) but
   any path using aster legs is unexecutable in practice.
2. SSH from the workstation twice returned `Connection closed by 43.173.122.28 port 22` under rapid
   successive connections, then recovered — sshd `MaxStartups`/rate limiting, not a service fault.

## 11. 0x quote-only notice — mitigation (19:49–20:00)

### 11.1 Why 0x flagged us

The collector calls `0x /swap/allowance-holder/price` once per ladder anchor, and the ladder carries
**4 anchors** (`100 / 500 / 5000` + `max_ladder×1.10 = 5500`). Every EVM edge therefore costs 4 0x
requests per cycle, on `eip155:1/56/42161/8453`, and the shadow run **never submits a trade** — which is
exactly the pattern 0x meters ("quotes without trades"). Estimates at 60 s cadence: ~60–90 0x requests
per cycle, i.e. 3.6k–5.4k per hour, ~0.1 M per day, with a 100% quote-to-trade ratio of zero.

### 11.2 Immediate action (done, 19:51)

| Step | Result |
| --- | --- |
| Comment out `ARB_MONITOR__AGGREGATORS__ZEROX_API_KEY` in the deployed `.env` (backup `.env.bak-1951`) | key no longer active |
| `pm2 restart arb-monitor` | pid 916486, online |
| `/proc/<pid>/environ` check | **0 occurrences** of `ZEROX_API_KEY` — 0x traffic is now zero |
| Log 19:51→20:00 | 0 `collector_call_failed`, 0 `circuit_open`, 2× `HTTP 404` (lifi_bridge no-route, debug) |

Cost of dropping 0x on the **old build**: `stage2_prefetch_s` 9.9 s → **22.4 s** (cycle ~26 s), because all
EVM ladders now queue on KyberSwap's shared 2.5 rps budget instead of being spread over 0x's 4 rps first.
No 429 appeared, but 2.5 rps is 83 % of Kyber's 3 rps ceiling — sustained for 24 h that is an avoidable risk.

### 11.3 Code: kill switch + verified new build

`aggregators.enable_zerox` (default `true`) now gates the 0x branch, wired through `pipeline.py`, with a
regression test (`test_zerox_disabled_never_calls_provider_even_with_a_key`). Local suite **197 passed**.

`HEAD` (`b24f0be`, by the other session) already contains the two hardening items that were open:

- `f2cde27` two-stage DEX anchor probing (`enable_two_stage_dex_probing`, probe at $500, expand only when
  the coarse spread clears `two_stage_coarse_min_net_spread_pct`) + a full-ladder golden test;
- `2a79adf` stateless quote failure reasons (`FetchFailureReason`) + 429 telemetry + `union_by_name`
  Parquet evolution, i.e. the §5 blindness fix.

That build was verified on the server in an isolated copy (`/tmp/arb-new`, existing venv, `PYTHONPATH`
override): **196 passed**, 1 failure only because the temp copy lacks `.gitignore`.

### 11.4 Recommendation

Deploy `HEAD` with `enable_zerox: false`:

1. requests per DEX edge drop **4 → 1** (two-stage), so Kyber load falls ~70 % to ~0.7 rps — the 0x removal
   stops being a throughput penalty and `stage2_prefetch` should return to ~7–8 s;
2. `collector_429_count` / failure reasons finally show up in telemetry, so the next quota problem is
   visible instead of silent;
3. 0x stays off for the whole shadow run — re-enable (`enable_zerox: true`) only when the loop actually
   submits trades, which is what their terms price the free key against.

Deploying changes collector behaviour, so the M1 24 h window should be counted from the deploy timestamp
(the 12:35→19:44 and 19:51→deploy segments are different regimes anyway).

---

## 12. M3 Data Readiness (20:16) — deploy gate

Full analysis: [`m3_data_readiness_2026-11-30.md`](./m3_data_readiness_2026-11-30.md). Query window
12:35→20:10 (7h35m, 4 regimes), DuckDB over the live `timeseries/`.

**Blocking finding**: `TIER_A_TRIAL_EXEC = TIER_B = WATCHLIST = 0` for the entire window. All 8,172 packets
are REJECTED (6,864) or QUARANTINED (1,270, all SNDKB fake +6.94 % spreads). Max **crypto** net spread ever
observed is **4.55 bps** (GRAM, 857 rows), against `min_handoff_net_spread_pct=0.15 %` and
`net_spread_pct=0.20 %`. `min_net_profit_usd=25` at `trial_capital_usd=100` would require a 25 % spread —
the threshold set is internally inconsistent, so no tier can ever be produced by this market.

**Second blocker**: `packet_json.legs` / `trial_legs` are empty arrays for every REJECTED packet (hard reject
runs before leg specs are built), while `PaperDriftSimulator` locks t0/t_exit via exactly those legs.
Relaxing the tier gate alone will not produce paper trades.

**Data that *is* usable for M3 tuning**: `estimated_total_duration_s` (CEX_DEX 68 s, DEX_DEX_XCHAIN 140 s,
MULTI_HOP p50 160 s / max 499 s, DEX_CEX 317 s), `consecutive_duration_min` (p90 60 min, only GRAM is
persistent), path-signature recurrence (p50 gap 1.0 min, no same-minute duplicates), and the raw→net cost
drag in `verified_anomalies` (0.055 pp MULTI_HOP, 0.428 pp DEX_CEX).

**Gate decision**: deploy `b24f0be` with `enable_zerox: false` and **do not start** `arb_monitor.paper run`
(Route A). M1 24 h window restarts at deploy time. M3 thresholds stay frozen until the evaluated universe is
widened (Bybit/Bitget/Ethereum + larger `max_stage2_candidates_per_cycle`), otherwise a "positive expectancy"
would only be noise or tokenized-stock artefacts.
