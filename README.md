# arb-monitor

Read-only cross-venue multi-hop Web3 arbitrage intelligence, latency-gated flow simulator, actionability scorer, and standardized `ExecutionCandidatePacket` handoff console (Phase 2).

## Architecture (Phase 2 Multi-Hop Pipeline)

1. **Stage 0 — L1–L3 Dynamic Asset & Per-Chain Wallet Alignment (`src/arb_monitor/mapping/`)**
   - Normalizes vendor network aliases to CAIP-2 chain IDs (`config/chain_registry.yaml`), with expanded Core Hubs (`USDT`, `USDC`, `FDUSD`, `DAI`, `ETH`, `WETH`, `WBTC`, `cbBTC`, `SOL`, `WSOL`, `BNB`, `WBNB`, `ARB`, `CAKE`, `AERO`, `JitoSOL`) and per-chain settlement latency & public-mempool metadata.
   - Joins CEX wallet networks, CoinGecko platforms/tickers (`max_pages=10`), and LI.FI tokens strictly by `(chain_id, contract_address)`, backfills contract-less CEX network fees/flags onto verified contracts, and runs 5-minute incremental wallet-status overlays + new-listing diffs.
   - Quarantines corporate-action / stock-split anomalies (`CORP_ACTION_SPLIT_SUSPECT`) and flags static MEV exposure (`engine/sanity_guard.py`).
2. **Stage 1 — Hub-Constrained Multi-Hop Path Graph (`src/arb_monitor/engine/path_graph.py`)**
   - Concurrently polls enabled CEX venues via async CCXT and DEX pools via two-tier adaptive whitelisting on DexScreener.
   - Builds a USD-anchored directed execution graph across Core Hubs + dynamically promoted high-liquidity hubs (`hub_min_volume_24h_usd = $5M`, `hub_min_dex_liquidity_usd = $500k`), supporting **2–4 transform hops** (up to 6 atomic legs including `ONCHAIN_WITHDRAW`, `ONCHAIN_DEPOSIT`, and `CROSSCHAIN_BRIDGE`).
3. **Stage 2 — Edge-Cached Flow Simulation, Hard Latency Gates & 0–100 Actionability Scoring (`src/arb_monitor/engine/multihop_sim.py`, `scoring.py`)**
   - Shares L2 USD & raw cross-pair orderbooks, generalized DEX pair ladders, LI.FI bridge quotes, and GoPlus reports via a per-cycle `Stage2EdgeCache`.
   - Hard-rejects slow bridges (`> 600s`) and slow total paths (`> 900s`), enforces decay-vs-latency arrival checks (`min_projected_arrival_spread_pct = 5%`), computes cycle-aware stability (`max_cycle_gap_s = 180s`), separates deterministic hard-rejects (`HONEYPOT`, `TRANSFER_PAUSABLE`, `HIGH_COMBINED_TAX`) from soft audit flags (`MINTABLE`, `BLACKLIST_ENABLED`, `OWNERSHIP_RECLAIMABLE`), and ranks candidates into `TIER_A_TRIAL_EXEC`, `TIER_B_AI_AUDIT_FIRST`, `WATCHLIST`, `QUARANTINED`, and `REJECTED`.
4. **Stage 3 & Dual-Channel Handoff (`src/arb_monitor/storage/`, `src/arb_monitor/ui/`)**
   - Runs `AnomalyFSM` + `AIAnalyst` on Top-K `TIER_A`/`TIER_B` candidates with full multi-hop `legs` and `risk_profile`.
   - Atomically writes `data/handoff/latest_candidates.json` and Hive-partitioned `data/timeseries/candidate_packets/`, preserving `coarse_quotes` and `verified_anomalies`, and serves a zero-CDN read-only `FastAPI` Web Console + REST API.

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

See the Phase 3 M1–M4 roadmap and Milestone 1 design in [Phase 3 Roadmap & M1 Design](docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md).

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
- `--data-dir`: override `storage.data_dir`
- `--serve`: serve the read-only FastAPI Web Console alongside the monitor pipeline
- `--ui-only`: serve only the read-only Web Console over `data_dir`
- `--host` / `--port`: bind address for the Web Console (default `127.0.0.1:8787`)
- `--print-table`: render a Rich summary table of ranked candidates each cycle

## Read-Only Console & Downstream REST API Endpoints

- `GET /` — 4-tab self-contained Web Console (Top-K Ranked Board + Quarantined Drawer, Multi-Hop Step Visualizer with `$100` Trial / Optimal toggle, JSON Handoff Inspector, L1–L3 Mapping & Wallet Matrix)
- `GET /api/v1/status` — latest cycle timestamp, duration, active hubs, tier counts, `is_discovery_cycle`, `stage1_noise_pools_filtered`, `edge_cache_hit_rate`, `collector_error_count`, and `wallet_verified_by_venue`
- `GET /api/v1/candidates/top?tiers=TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST&min_score=0&limit=10` — ranked `ExecutionCandidatePacket` handoff list
- `GET /api/v1/candidates/all` — full cycle candidate list (including `QUARANTINED` and `REJECTED`)
- `GET /api/v1/anomalies/recent?limit=100` — DuckDB query over recent `verified_anomalies`
- `GET /api/v1/mappings/summary` — L1–L3 asset mapping and per-venue/chain wallet verification stats

## Phase 3 M1 Diagnostics & Calibration CLIs

### Read-Only Preflight Checker

Validate read-only CEX credential presence, proxy routing, LLM/search/webhook readiness, and (when online) `fetch_currencies_guarded()` without printing any secrets:

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json
```

### Automated 24–72h Shadow-Run Calibration Report

Analyze `cycle_telemetry`, `candidate_packets`, `verified_anomalies`, and `asset_mapping.parquet` via DuckDB + Polars and evaluate M1 Exit Criteria:

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir data --hours 72 --output reports/m1_shadow_report.md
```

## Running Tests

```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
