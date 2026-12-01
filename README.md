# arb-monitor

Read-only cross-venue multi-hop Web3 **abnormal-event arbitrage radar**, latency-gated flow simulator, actionability scorer, and standardized `ExecutionCandidatePacket` handoff console (**Phase 3 — Milestone 1 Signed Off `2026-12-01`**).

## Strategic Positioning & Current Status

- **Event-Driven Black-Swan Radar (Not Routine Thin-Spread Farming)**: This system monitors major exchanges and liquid chains to capture **rare, large-scale abnormal dislocations** (e.g., LUNA/UST-scale depegs, bridge imbalances, localized panic shocks) with **>= 15%–20% net spreads**. Seeing **zero** `TIER_A`/`TIER_B` candidates in calm 24h markets under production thresholds is **expected and healthy** (quiet vigilance without alert fatigue).
- **M1 Signed Off (`2026-12-01`)**: 25h continuous production-threshold shadow run on `43.173.122.28` (`2b2abc2`) passed **4/4 M1 Engineering Exit Criteria** (`24.99h` span, regular cycle p95 `26.21s < 120s`, Binance `96.85%` quoted-asset executability, `0 / 1,500` error cycles, `0` 0x requests). See [M1 Formal Sign-Off Report](reports/m1_signoff_2026-12-01.md).
- **Dual-Track Validation vs. Production Model**:
  - **Validation Profile (`validation`)**: Uses *common/routine small spreads* (`1%–4%`) in an isolated `data/validation/` directory to functionally test `TIER_A`/`TIER_B` promotion, `AIAnalyst`, Webhooks, and `trial`/`optimal` paper drift, yielding calibrated route-level drift envelopes.
  - **Production Profile (`production`)**: Runs 7×24 quiet watch at `15%–20%` thresholds for real high-margin abnormal events, backed by a deterministic Black-Swan Replay Suite.
- **Scaling Strategy ("Major Platforms' Small-Cap Coins")**: Future coverage expansion targets **small/mid-cap coins on tier-1 / major exchanges** (`Binance` baseline → `OKX` → `Bybit` / `Bitget` → selective `Gate`) with strict `(chain_id, contract_address)` mapping and higher DEX liquidity floors (`$30k–$50k`), rather than micro-liquidity pools or obscure tail venues.

> **Authoritative Post-M1 Roadmap & Next Sprint Plan**:
> - Master Roadmap & Phase Gates: [docs/ROADMAP.md](docs/ROADMAP.md)
> - Next Implementation & Validation Plan (D1–D7, M3-A/M3-B, Wave 1 Expansion): [2026-12-01 Post-M1 Hardening & Dual-Track Plan](docs/superpowers/plans/2026-12-01-arb-monitor-post-m1-hardening-and-dual-track-validation.md)

## Architecture (Multi-Hop Read-Only Pipeline)

1. **Stage 0 — L1–L3 Dynamic Asset & Per-Chain Wallet Alignment (`src/arb_monitor/mapping/`)**
   - Normalizes vendor network aliases to CAIP-2 chain IDs across **7 active chains** (`eip155:1` Ethereum, `solana:mainnet` Solana, `eip155:56` BSC, `tron:mainnet` Tron with Base58Check/`0x41` hex normalization, `eip155:42161` Arbitrum, `eip155:8453` Base, `eip155:999` HyperEVM), with expanded Core Hubs (`USDT`, `USDC`, `FDUSD`, `DAI`, `ETH`, `WETH`, `WBTC`, `cbBTC`, `SOL`, `WSOL`, `BNB`, `WBNB`, `TRX`, `WTRX`, `ARB`, `CAKE`, `AERO`, `JitoSOL`) and per-chain settlement latency & public-mempool metadata.
   - Joins CEX wallet networks (including strict native gas coin mapping via `ChainInfo.native_gas_symbol`), CoinGecko platforms/tickers (`max_pages=10`, optional `ARB_MONITOR__AGGREGATORS__COINGECKO_API_KEY` Demo key), and LI.FI tokens strictly by `(chain_id, contract_address)`, preserves previously healthy CEX venues across transient rebuild failures via stale-while-revalidate merge (recording preserved venues in `data/mapping/mapping_freshness.json`), backfills contract-less CEX network fees/flags onto verified contracts, and runs 5-minute incremental wallet-status overlays + new-listing diffs (with persistent `_known_cex_spot_bases` memory preventing whitelist thrash).
   - Quarantines corporate-action / stock-split anomalies (`CORP_ACTION_SPLIT_SUSPECT`) and flags static MEV exposure (`engine/sanity_guard.py`).
2. **Stage 1 — Hub-Constrained Multi-Hop Path Graph (`src/arb_monitor/engine/path_graph.py`)**
   - Concurrently polls **Binance** (`CEX`, with `okx`/`gate`/`mexc` disabled by default) + 3 keyless `HYBRID_DEX` venues (`hyperliquid`, `aster`, `backpack`) via async CCXT, and polls DEX pools via per-chain partitioned limiters/circuit breakers and staggered discovery (`max_discovery_chains_per_cycle = 3`) on DexScreener, with liquidity- and wallet-weighted anti-starvation ranking (`<= 3` paths per target token).
   - Builds an `O(1)`-indexed, USD-anchored directed execution graph with branch-and-bound DFS pruning and `asyncio.to_thread` offload (`>= 500` quotes) across Core Hubs + dynamically promoted high-liquidity hubs (`hub_min_volume_24h_usd = $5M`, `hub_min_dex_liquidity_usd = $500k`), supporting **2–4 transform hops** (up to 6 atomic legs including `ONCHAIN_WITHDRAW`, `ONCHAIN_DEPOSIT`, `CROSSCHAIN_BRIDGE`, and cross-chain `ONCHAIN_DEPOSIT(chain_a) -> ONCHAIN_WITHDRAW(chain_b)` pass-through across both traditional CEXs and Hybrid CLOB DEXs when `chain_a != chain_b`).
3. **Stage 2 — Multi-Source Edge-Cached Flow Simulation, Hard Latency Gates & 0–100 Actionability Scoring (`src/arb_monitor/engine/multihop_sim.py`, `scoring.py`, `edge_cache.py`)**
   - Shares concurrent L2 USD & raw cross-pair orderbooks + 15m turnover (`CEXCollector`), multi-source DEX pair ladders (**Jupiter v6** on Solana, **KyberSwap Aggregator** primary + **LI.FI** fallback on EVM, **TronGrid SunSwap V2** `getAmountsOut` + `TIER_B`-capped conservative `AMM_RESERVE_ESTIMATE` fallback on `tron:mainnet`), LI.FI cross-chain bridge quotes, and case-safe GoPlus reports via a per-cycle `Stage2EdgeCache` backed by a cross-cycle `GoPlusTTLCache` (`3600s` TTL) and single-pass batched DuckDB stability (`query_route_stability_batch`).
   - Hard-rejects slow bridges (`> 600s`) and slow total paths (`> 900s`), enforces decay-vs-latency arrival checks (`min_projected_arrival_spread_pct = 5%`), computes cycle-aware stability (`max_cycle_gap_s = 300s`), propagates granular `infeasible_reason` codes (`no_bridge_route`, `insufficient_dex_liquidity`, etc.), separates deterministic hard-rejects (`HONEYPOT`, `TRANSFER_PAUSABLE`, `HIGH_COMBINED_TAX`) from soft audit flags (`MINTABLE`, `BLACKLIST_ENABLED`, `OWNERSHIP_RECLAIMABLE`), caps `AMM_RESERVE_ESTIMATE` routes at `TIER_B_AI_AUDIT_FIRST`, and ranks candidates into `TIER_A_TRIAL_EXEC`, `TIER_B_AI_AUDIT_FIRST`, `WATCHLIST`, `QUARANTINED`, and `REJECTED`.
4. **Stage 3, Network-Resilient Ops & Dual-Channel Handoff (`src/arb_monitor/storage/`, `src/arb_monitor/ops/`, `src/arb_monitor/ui/`)**
   - Runs `AnomalyFSM` + `AIAnalyst` on Top-K `TIER_A`/`TIER_B` candidates with full multi-hop `legs` and `risk_profile`, `HealthMonitor` for DEX outage / per-partition breaker / required-CEX webhook alerts (`dispatch_system_alert`), and `ConnectivityGuard` (`src/arb_monitor/ops/connectivity.py`) for automatic network-disconnect pause, exponential-backoff probe recovery, and breaker reset without polluting error-cycle telemetry.
   - Atomically writes `data/handoff/latest_candidates.json` and Hive-partitioned `data/timeseries/candidate_packets/`, `coarse_quotes`, `verified_anomalies`, and `cycle_telemetry` (with `dt=` partition pruning in `DuckDBRepository` and daily compaction via `arb_monitor.storage.compaction`), and serves a zero-CDN read-only `FastAPI` Web Console + REST API.

## Environment Setup

Use the pre-configured conda environment (`alpha311`):

```powershell
C:\Users\Administrator\miniconda3\envs\alpha311\python.exe --version
```

## Configuration

Copy or customize [`config/settings.example.yaml`](config/settings.example.yaml) (or git-ignored `config/settings.local.yaml`). Any setting can be overridden via environment variables prefixed with `ARB_MONITOR__` and nested with `__` (for example `ARB_MONITOR__LLM__API_KEY`, `ARB_MONITOR__WEBHOOK__TELEGRAM_BOT_TOKEN`).

For per-CEX read-only metadata credentials (`fetch_currencies` wallet verification without modifying YAML), set:

- `ARB_MONITOR_CEX_{VENUE}_API_KEY` (e.g. `ARB_MONITOR_CEX_BINANCE_API_KEY`)
- `ARB_MONITOR_CEX_{VENUE}_API_SECRET`
- `ARB_MONITOR_CEX_{VENUE}_PASSWORD` (for passphrased venues such as `OKX`)

For optional CoinGecko Demo API rate-limit relief during Stage 0 rebuilds, set `ARB_MONITOR__AGGREGATORS__COINGECKO_API_KEY`, and for optional higher TronGrid throughput on SunSwap V2 quotes, set `ARB_MONITOR__AGGREGATORS__TRONGRID_API_KEY`. Stage 0 also writes a runtime freshness sidecar `data/mapping/mapping_freshness.json` under git-ignored `data/` (`{"stale_venues": [...], "ts": "..."}`); it is safe to delete (a missing file assumes all mappings are fresh), and `diagnostics/report.py` rejects any required venue listed there until a clean Stage 0 rebuild clears it.

### Per-Site Proxy Routing & Auto-Discovery (`proxies:`)

`config/settings.example.yaml` supports three-state per-site egress policies (`"auto"`, `"direct"`, or an explicit proxy URL such as `"http://127.0.0.1:7897"`):

- `"auto"`: At live startup (`main.py` and online `preflight`), `arb_monitor.ops.resolve_proxy_routes` discovers live local proxy ports (`discover_ports`, `candidates`, and proxy env vars) and concurrently probes each site over `direct` vs discovered proxies, selecting `direct` unless a proxy beats it by more than `prefer_direct_margin_ms` (default `300.0ms`) or `direct` fails/geo-blocks (e.g., Binance `HTTP 451`).
- `"direct"`: Forces direct egress with strict `trust_env=False` (and CCXT `aiohttp_trust_env=False`) so shell `HTTP_PROXY`/`HTTPS_PROXY` env vars never hijack direct requests.
- `"<proxy_url>"`: Pins that site to the specified proxy URL. Legacy flat `proxies: {default: null, binance: "..."}` dicts remain supported and deserialize with `auto_discover: false`. Offline `--dry-run` and `--offline` modes never perform live proxy probing.

See the authoritative post-M1 roadmap in [docs/ROADMAP.md](docs/ROADMAP.md) and the latest sign-off report in [reports/m1_signoff_2026-12-01.md](reports/m1_signoff_2026-12-01.md). Historical design specs remain archived under `docs/superpowers/specs/` (including [Phase 3 Roadmap & M1 Design](docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md), [M1 Closure & M2 Core Hardening Design](docs/superpowers/specs/2026-11-28-arb-monitor-m1-close-and-m2-hardening-design.md), [On-Chain Scaling, Tron & Network-Resilient Runtime Design](docs/superpowers/specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md), and [Hybrid Orderbook DEX Design](docs/superpowers/specs/2026-11-27-arb-monitor-hybrid-dex-crosschain-design.md)).

### Hybrid Orderbook DEXs (`HYBRID_DEX`) & Cross-Chain Hubs

`config/settings.example.yaml` enables **Binance** (`binance`) as the active traditional `CEX` (`okx`, `gate`, and `mexc` are retained with `enabled: false` for optional re-activation) alongside three built-in **keyless, read-only** `venue_class: "HYBRID_DEX"` venues (`requires_auth: false`, `coingecko_exchange_id: null`) across **7 active chains** (`eip155:1`, `solana:mainnet`, `eip155:56`, `tron:mainnet`, `eip155:42161`, `eip155:8453`, `eip155:999`):

- **Hyperliquid** (`hyperliquid`): Public CCXT spot markets + `fetch_ohlcv("15m")` Stage 2 turnover fallback; enriches `spotMeta` into `eip155:999` (**HyperEVM**, ~5s L1↔EVM transfer), `eip155:42161` (**Arbitrum** `USDC` bridge), and contract-verified Unit Protocol bridge assets (`USOL`, `UETH`, `UFART`, `UPUMP`).
- **Aster** (`aster`): Public CCXT Spot V3 (`params={"type": "spot"}`) with contract-verified `baseAssetAddress` and multi-chain hub enrichment across BSC (`eip155:56`), Arbitrum (`eip155:42161`), Ethereum (`eip155:1`), and Solana (`solana:mainnet`). Because Aster's public CCXT endpoints do not expose live deposit/withdraw switches, its synthesized records conservatively carry `wallet_status_verified=False` (preventing auto-promotion to `TIER_A_TRIAL_EXEC`) and enforce `hourly_withdraw_cap_usd: 100000.0` as a hard cap on optimal/max-viable capital.
- **Backpack** (`backpack`): Public CCXT spot markets and native `/api/v1/assets` per-chain `networks` with `wallet_status_verified=True`.

Cross-chain pass-through (`ONCHAIN_DEPOSIT(chain_a) -> ONCHAIN_WITHDRAW(chain_b)` for `chain_a != chain_b`) is enabled across both `HYBRID_DEX` and `CEX` venues, while M1 Exit Gate wallet coverage (Binance-first default `binance`, overridable via `--required-cex-venues` and `--min-cex-verified-ratio`) continues to be evaluated strictly over traditional `CEX` venues (`HYBRID_DEX` venues never satisfy the CEX gate).

## Running the Monitor

### Offline Multi-Hop Dry-Run with Rich Table Output

Replays `tests/fixtures/recorded_multihop_bundle.json` with zero live network calls, writes `handoff/latest_candidates.json` + Hive Parquet datasets, and prints a Rich ranked table:

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --print-table --data-dir .tmp-pytest/phase2_dryrun
```

### Live Read-Only Mode & Web Console

Run monitor + read-only FastAPI console together (`http://127.0.0.1:8787`):

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --config config/settings.example.yaml --serve --print-table
```

Or serve only the read-only Web Console over existing artifacts:

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --ui-only --data-dir data --host 127.0.0.1 --port 8787
```

CLI options:
- `--config`: path to YAML config (default `config/settings.example.yaml`)
- `--once`: run one live cycle (or all recorded frames in `--dry-run`) and exit
- `--dry-run`: execute against offline recorded fixture bundle
- `--fixture-bundle`: custom recorded market bundle JSON path
- `--max-cycles`: cap polling iterations before graceful flush & exit
- `--max-duration-s`: cap total wall-clock run duration in seconds before graceful flush & exit
- `--data-dir`: override `storage.data_dir`
- `--serve`: serve the read-only FastAPI Web Console alongside the monitor pipeline
- `--ui-only`: serve only the read-only Web Console over `data_dir`
- `--host` / `--port`: bind address for the Web Console (default `127.0.0.1:8787`)
- `--print-table`: render a Rich summary table of ranked candidates each cycle

## Read-Only Console & Downstream REST API Endpoints

- `GET /` — 4-tab self-contained Web Console (Top-K Ranked Board + Quarantined Drawer, Multi-Hop Step Visualizer with `$100` Trial / Optimal toggle, JSON Handoff Inspector, L1–L3 Mapping & Wallet Matrix)
- `GET /api/v1/status` — latest cycle timestamp, duration, active hubs, tier counts, `is_discovery_cycle`, `stage1_noise_pools_filtered`, `edge_cache_hit_rate`, `collector_error_count`, `wallet_verified_by_venue`, `stage_timings_s`, and `health_status`
- `GET /api/v1/candidates/top?tiers=TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST&min_score=0&limit=10` — ranked `ExecutionCandidatePacket` handoff list
- `GET /api/v1/candidates/all` — full cycle candidate list (including `QUARANTINED` and `REJECTED`)
- `GET /api/v1/anomalies/recent?limit=100` — DuckDB query over recent `verified_anomalies`
- `GET /api/v1/mappings/summary` — L1–L3 asset mapping and per-venue/chain wallet verification stats

## Phase 3 M1 Diagnostics, Calibration & Storage CLIs

### Per-Site Proxy Probe CLI

Discover local proxies, probe per-site direct vs proxy reachability, and optionally export `--json` or `--export-yaml` (with embedded credentials redacted):

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.proxy_probe --config config/settings.example.yaml --export-yaml
```

### Read-Only Preflight Checker

Validate read-only CEX credential presence, proxy routing, LLM/search/webhook readiness, and (when online) `fetch_currencies_guarded()` without printing any secrets (`--required-venues binance` scopes `--strict` checks):

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json --required-venues binance
```

### Automated 24–72h Shadow-Run Calibration Report

Analyze `cycle_telemetry`, `candidate_packets`, `verified_anomalies`, and `asset_mapping.parquet` via DuckDB + Polars (with schema-safe `union_by_name=True` evolution for `collector_429_count` / `collector_cooldown_count` / `rate_limited_edge_count` and restart-safe `ts ASC` ordering) and evaluate M1 Exit Criteria (`>= 24h`, `regular_cycle_p95_s < 120s`, Binance-first CEX wallet verification with stale-mapping rejection, and `<= 2%` error-cycle budget). Note: defect **D1** (the `max(ts) - hours` truncation that made `--hours 24` report `23.99h`) is **fixed** in `diagnostics/report.py` — the window span now borrows a continuous pre-boundary anchor sample (gap `<= 300s`) via `boundary_padding_s`, so the standard sign-off command uses `--hours 24`. Keep `--hours 25` only when reporting over data collected by an older build:

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir data --hours 24 --max-regular-p95-s 120 --required-cex-venues binance --min-cex-verified-ratio 0.0 --max-error-cycle-ratio 0.02 --output reports/m1_shadow_report.md
```

### Stage 2 Two-Stage DEX Anchor Probing (`scheduler:`)

`config/settings.example.yaml` enables `enable_two_stage_dex_probing: true` (`two_stage_probe_capital_usd: 500.0`, `two_stage_coarse_min_net_spread_pct: -0.02`): Wave A probes each non-promoted DEX edge at `$500` (while routes with `ONCHAIN_WITHDRAW.min_amount_tokens * ref_price > $500` are promoted directly to the full ladder), and Wave B expands the full anchor ladder only for paths passing the coarse probe gate.

## Phase 3 M3 Read-Only Paper-Execution Drift Simulator

Run the standalone read-only `PaperDriftSimulator` against `GET /api/v1/candidates/top` or `data/handoff/latest_candidates.json` (zero private keys, zero order/withdraw calls). In **Validation Profile** (routine `1%–4%` spreads, isolated `data/validation/`), exercise both `--capital-mode trial` and `--capital-mode optimal` to calibrate per-route drift envelopes; in **Production Profile** (`15%–20%`), subscribe strictly to `TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST` (0 trades in calm markets is expected; see [docs/ROADMAP.md](docs/ROADMAP.md)):

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.paper run --config config/settings.example.yaml --handoff-file data/handoff/latest_candidates.json --tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST --capital-mode trial --min-repeat-interval-s 90 --data-dir data --poll-interval-s 10
```

Evaluate empirical exit drift (`p10`/`p50`/`mean`/`p90` bps, `exit_quote_rtt_ms`, per-route breakdown) and M3 gate metrics:

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.paper report --data-dir data --hours 168 --min-trades 30 --output reports/m3_paper_report.md
```

### Daily Parquet Compaction CLI

Atomically merge multi-part Parquet files in completed past `dt=YYYY-MM-DD` partitions (never mutating today's active partition):

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.storage.compaction --data-dir data --dry-run --json
```

## Documentation Map

- **Authoritative Roadmap & Post-M1 Strategy**: [docs/ROADMAP.md](docs/ROADMAP.md)
- **Next Execution & Validation Plan**: [2026-12-01 Post-M1 Hardening & Dual-Track Plan](docs/superpowers/plans/2026-12-01-arb-monitor-post-m1-hardening-and-dual-track-validation.md)
- **M1 Formal Sign-Off & Server Evidence**: [reports/m1_signoff_2026-12-01.md](reports/m1_signoff_2026-12-01.md) ([25h Shadow Report](reports/m1_server_25h_signoff.md), [M3 Paper Report](reports/m3_paper_signoff.md), [Phase A Verification](reports/phase_a_verification_2026-11-30.md))
- **Historical Baseline Specs**: [docs/SPEC.md](docs/SPEC.md) and `docs/superpowers/specs/`

## Running Tests

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
