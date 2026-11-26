# arb-monitor

Read-only cross-venue Web3 arbitrage monitor, net execution simulator, and Stage 3 AI anomaly auditor.

## Architecture (4-Stage Pipeline)

1. **Stage 0 — Anti-Scam Asset & Chain Normalization (`src/arb_monitor/mapping/`)**
   - Normalizes vendor network aliases to CAIP-2 chain IDs (`config/chain_registry.yaml`).
   - Joins CEX wallet networks, CoinGecko platforms/tickers, and LI.FI tokens strictly by `(chain_id, contract_address)` — never by ticker symbol alone — and persists `data/mappings/asset_mapping.parquet`.
2. **Stage 1 — Concurrent Coarse Scanner (`src/arb_monitor/collectors/`, `src/arb_monitor/engine/coarse_scanner.py`)**
   - Concurrently polls enabled CEX venues via async CCXT and DEX pools via batched DexScreener `/tokens/v1` requests.
   - Enqueues `coarse_quotes` into Hive-partitioned Parquet and pre-filters routes by minimum liquidity, 24h volume, wallet deposit/withdraw availability, and raw spread threshold.
3. **Stage 2 — Flow-Based Net Simulation, Security & Stability (`src/arb_monitor/engine/`, `src/arb_monitor/storage/`)**
   - Fetches live L2 CEX orderbooks + 15m trade turnover, DEX aggregator multi-tier ladders (Jupiter / 0x / 1inch / LI.FI), cross-chain bridge ladders (LI.FI), and GoPlus token security reports.
   - Runs ladder capital simulation (`$100` to `$5,000`), capacity profiling, and DuckDB rolling-window stability metrics (60m consecutive duration, 10m OLS decay slope, 15m bilateral turnover).
   - Audits **every** Stage 2 evaluation to Hive-partitioned `verified_anomalies` (`TRAP`, `SKIPPED`, `OPPORTUNITY`, `UNCERTAIN`).
4. **Stage 3 — Anomaly FSM, AI Due Diligence & Alerts (`src/arb_monitor/state/`, `src/arb_monitor/ai/`, `src/arb_monitor/notifier/`)**
   - Enforces per-route lifecycle cooldowns (`AnomalyFSM`) with spread-jump override.
   - Invokes structured LLM risk auditing (`AIAnalyst`) with optional Tavily web search and dispatches Markdown/interactive cards to Telegram and Feishu webhooks.

## Environment Setup

Use the pre-configured conda environment (`alpha311`):

```powershell
C:\Users\Administrator\miniconda3\envs\alpha311\python.exe --version
```

## Configuration

Copy or customize [`config/settings.example.yaml`](config/settings.example.yaml). Any setting can be overridden via environment variables prefixed with `ARB_MONITOR__` and nested with `__` (for example `ARB_MONITOR__LLM__API_KEY`, `ARB_MONITOR__WEBHOOK__TELEGRAM_BOT_TOKEN`).

## Running the Monitor

### Offline Dry-Run (Recorded Stage 0–3 Bundle)

Replays the multi-minute fixture bundle in `tests/fixtures/recorded_market_bundle.json` with zero live network calls, flushes Parquet artifacts, and prints rendered alert cards:

```powershell
$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --config config/settings.example.yaml --data-dir .tmp-pytest/dryrun
```

### Live Read-Only Mode

Single cycle or continuous polling (strictly read-only, no order placement or private keys):

```powershell
$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --config config/settings.example.yaml
```

CLI options:
- `--config`: path to YAML config (default `config/settings.example.yaml`)
- `--once`: run one live cycle (or all recorded frames in `--dry-run`) and exit
- `--dry-run`: execute against offline recorded fixture bundle
- `--fixture-bundle`: custom recorded market bundle JSON path
- `--max-cycles`: cap polling iterations before graceful flush & exit
- `--data-dir`: override `storage.data_dir`

## Inspecting Parquet Artifacts with DuckDB

```python
import duckdb

conn = duckdb.connect(":memory:")
print(
    conn.sql(
        "SELECT ts, canonical_id, buy_venue, sell_venue, raw_spread_pct, "
        "net_spread_500_pct, ai_verdict, goplus_risk_flags "
        "FROM read_parquet('.tmp-pytest/dryrun/timeseries/verified_anomalies/**/*.parquet', hive_partitioning=true) "
        "ORDER BY ts DESC"
    ).df()
)
```

## Running Tests

```powershell
$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest
```
