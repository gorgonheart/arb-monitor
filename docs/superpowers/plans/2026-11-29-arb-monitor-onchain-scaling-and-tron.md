# Phase 3 On-Chain Scaling, Tron Integration & Network-Resilient Runtime Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executed Tasks 1–7 via strict TDD in `conda alpha311` (completed through `24415ce`); live 5-cycle probes surfaced 5 live runtime blockers queued as **Task 8** for strict TDD implementation, 5-cycle re-probe verification, and push to `main` before the 26h shadow run.

**Goal:** Pivot traditional CEX polling to `binance`-only while retaining all 3 `HYBRID_DEX` orderbook venues and expanding active chains to 7 (`ETH`, `SOL`, `BSC`, `TRON`, `Arbitrum`, `Base`, `HyperEVM`), eliminating super-linear graph/collector/DuckDB bottlenecks (`< 0.5s` graph CPU, `120s` regular-cycle p95 gate with `15+` node headroom) and adding automatic network-disconnect pause/recovery.

**Architecture:** Preserves the single-process `asyncio` pipeline, read-only boundary, and all Hive Parquet/REST schemas. Adds `O(1)` mapping indexes and USD-normalized branch-and-bound DFS pruning in `path_graph.py`, `(provider, chain_id)` partitioned rate-limiters/breakers with 4xx false-trip immunity and explicit HTTP pool limits in `collectors/`, keyless Jupiter Swap v1 + KyberSwap EVM + TronGrid SunSwap V2 + `TIER_B`-capped AMM fallback quoting, per-chain Stage 0 LI.FI fetching with realistic timeouts, single-pass `query_route_stability_batch_list()` in DuckDB, and `ConnectivityGuard` auto-pause on global transport/proxy outages.

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `pydantic 2.11`, `pydantic-settings`, `polars 1.36`, `pyarrow 17.0`, `duckdb`, `ccxt`, `httpx`, `fastapi`, `rich`, `structlog`, `pytest`, `pytest-asyncio`, `respx` (pre-installed in `alpha311` — zero `pip install`).

**Spec:** [docs/superpowers/specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md](../specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md)

## Global Constraints

- **Read-Only Invariant**: Zero private keys, zero signing, zero order/withdrawal write calls (`triggerconstantcontract` on TronGrid is strictly read-only simulation).
- **Zero Environment Mutation**: Always run `C:\Users\Administrator\miniconda3\envs\alpha311\python.exe`; NEVER run `pip install` or modify `conda alpha311`. Tron Base58Check and ABI encoding MUST use Python stdlib (`hashlib`, `int.to_bytes`).
- **Zero Secret Leakage**: API keys, secrets, passwords, webhook URLs, and proxy credentials MUST NEVER appear in logs, CLI output, JSON snapshots, Parquet files, or `/api/v1/*`.
- **Zero Schema or Offline Replay Regression**: Keep all Hive Parquet schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`, `asset_mapping`) unchanged, and preserve deterministic `--dry-run` replay on `tests/fixtures/recorded_market_bundle.json` and `recorded_multihop_bundle.json`.
- **Canonical Values**:
  - `MAX_REGULAR_CYCLE_P95_S = 120.0` in `src/arb_monitor/diagnostics/report.py`.
  - Enabled traditional `CEX` in `config/settings.example.yaml`: `["binance"]` (`okx`, `gate`, `mexc` kept with `enabled: false`); enabled `HYBRID_DEX`: `["hyperliquid", "aster", "backpack"]` (`hyperliquid.timeout_s = 50.0`).
  - Enabled chains in `config/settings.example.yaml`: `["eip155:1", "solana:mainnet", "eip155:56", "tron:mainnet", "eip155:42161", "eip155:8453", "eip155:999"]`.
  - `DEFAULT_JUPITER_BASE_URL = "https://lite-api.jup.ag/swap/v1"`.
  - `tron:mainnet`: `lifi_chain_id = 728126428`, `dexscreener_id = "tron"`, `geckoterminal_id = "tron"`, `goplus_chain_id = "tron"`, `native_gas_symbol = "TRX"`, `quote_token = USDT (TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t, 6)`, `WTRX = TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR (6)`, `SUNSWAP_V2_ROUTER = TKzxdSv2FZKQrEqkKVgp5DcwEXBEKMg2Ax`.
  - Standard pytest command from `E:/arbitrage`:
    ```powershell
    $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
    ```

## Review Focus

1. **Corrupted Tron Checksum or Hex41 Input** — Invalid Base58Check strings (`TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6X`) MUST return `None` from `tron_base58_to_evm_hex()` without raising, while `41a614f803b6fd780986a42c78ec9c7f77e6ded13c` MUST normalize to `TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t` so CCXT hex and CoinGecko Base58 contracts join identically (pinned in Task 1).
2. **Non-Native CEX Currency Missing Contract Must Still Reject** — Resolving `TRX`/`ETH`/`SOL`/`BNB`/`HYPE` via `ChainInfo.native_gas_symbol` MUST NEVER allow a contract-less non-gas currency (`PEPE` or `USDC` with `contract_address=None`) to join by symbol (pinned in Task 1).
3. **KyberSwap Outage Across Concurrent Ladder Tiers Must Not Block LI.FI Fallback** — When 3 concurrent anchor requests hit HTTP `429`/`503` on KyberSwap, only `dex_quote:kyberswap:{chain_id}` may trip while the immediate fallback to `lifi:{chain_id}` in the same call MUST still succeed; and HTTP `400`/`404` (`"no route"`) MUST NOT trip either breaker (pinned in Tasks 2 & 3).
4. **AMM Reserve Fallback Must Never Leak Into `TIER_A_TRIAL_EXEC`** — High-score, verified-wallet, persistent paths using `is_amm_fallback=True` ladders MUST receive `AMM_RESERVE_ESTIMATE` in `risk_profile.execution_risk_flags` and cap at `TIER_B_AI_AUDIT_FIRST` (never `TIER_A_TRIAL_EXEC`), and tiers draining `>= 50%` of one-sided pool reserve MUST be rejected (pinned in Task 3).
5. **Single-Collector Outage vs. Global Network Disconnect** — When `dexscreener` returns `0` quotes due to transport failure while `binance` returns valid quotes (`total_quotes > 0`), `ConnectivityGuard` MUST NOT pause the pipeline (normal `DEX_COVERAGE_OUTAGE` alerting applies); only `total_quotes == 0` with `>= 2` transport-failing sources enters silent offline pause without incrementing `error_cycles` (pinned in Task 6).
6. **Same-Route Multi-Path Stability Key Isolation & Proxy Disconnect Resilience** — Two candidate paths sharing `(canonical_id, buy_venue, sell_venue)` with different `optimal_size_usd` MUST NOT overwrite each other's `low_sell_turnover_warning`; concurrent collector calls MUST NOT wipe out a cycle's transport-failure signal; proxy `502`/`504` disconnects MUST trigger `ConnectivityGuard`; and `wait_until_online()` deadline expiry MUST exit cleanly without falsely logging `network_connectivity_restored` (pinned in Task 7).
7. **Live-Probe Resilience & Zero Offline Fixture Regression (Added After 5-Cycle Live Probes)** — Switching Jupiter default to `https://lite-api.jup.ag/swap/v1` MUST keep `FixturePipelineFactory` and unit tests 100% green; `fetch_lifi_tokens(..., per_chain=True)` MUST isolate a failing/slow chain without dropping the other 6 chains while keeping `per_chain=False` default backward-compatible; `DexQuoteCollector` HTTP client MUST configure `max_connections=200`, `max_keepalive_connections=40`, and `pool >= 30.0s`; and failed `CEXCollector._maybe_refresh_wallet_status()` MUST stamp cooldown so slow venues do not burn `3 × timeout_s` on every 60s cycle (pinned in Task 8).

---

## File Structure

- **Modify**: `src/arb_monitor/models/asset.py`, `src/arb_monitor/models/market.py`
- **Modify**: `.gitignore`, `config/chain_registry.yaml`, `config/settings.example.yaml`, `src/arb_monitor/config.py`
- **Modify**: `src/arb_monitor/mapping/chain_normalizer.py`, `src/arb_monitor/mapping/builder.py`, `src/arb_monitor/mapping/sources.py`
- **Modify**: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_screener.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/collectors/cex_ccxt.py`, `src/arb_monitor/collectors/security_goplus.py`, `src/arb_monitor/collectors/bridge_lifi.py`
- **Modify**: `src/arb_monitor/engine/edge_cache.py`, `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/engine/multihop_sim.py`, `src/arb_monitor/engine/scoring.py`, `src/arb_monitor/engine/__init__.py`
- **Modify**: `src/arb_monitor/storage/repository.py`
- **Create**: `src/arb_monitor/ops/connectivity.py`
- **Modify**: `src/arb_monitor/ops/__init__.py`, `src/arb_monitor/ops/health.py`
- **Modify**: `src/arb_monitor/pipeline.py`, `src/arb_monitor/diagnostics/report.py`
- **Modify**: `README.md`, `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`
- **Modify Existing Tests**: `tests/unit/test_hybrid_dex_config_and_networks.py`, `tests/unit/test_m1_diagnostics_cli.py`, `tests/unit/test_duckdb_batch_stability.py`, `tests/unit/test_connectivity_guard_and_pause.py`, `tests/unit/test_collector_partitions_and_whitelist_stability.py`, `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`, `tests/unit/test_multihop_graph_and_sim.py`, `tests/unit/test_mapping_builder.py`, `tests/unit/test_m1_credentials_and_noise_filter.py`
- **Create New Tests**:
  - `tests/unit/test_tron_and_native_gas_mapping.py`
  - `tests/unit/test_collector_partitions_and_whitelist_stability.py`
  - `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`
  - `tests/unit/test_path_graph_scaling_and_equivalence.py`
  - `tests/unit/test_duckdb_batch_stability.py`
  - `tests/unit/test_connectivity_guard_and_pause.py`

---

### Task 1: 7-Chain & Binance-Only Topology, Tron Normalization & Native Gas Hub Mapping *(Completed in `2da3981`)*

- [x] **Steps 1–5 completed and merged (`2da3981`).**

---

### Task 2: Collector 4xx Breaker Immunity, Per-Partition Guards, Whitelist Anti-Thrash & Staggered Discovery *(Completed in `af52206`, `1f5ced0`)*

- [x] **Steps 1–5 completed and merged (`af52206`, `1f5ced0`).**

---

### Task 3: Multi-Source Stage 2 Quoting (KyberSwap EVM, TronGrid SunSwap V2, `TIER_B`-Capped AMM Fallback & Concurrent CEX Depth) *(Completed in `3bb7688`)*

- [x] **Steps 1–5 completed and merged (`3bb7688`).**

---

### Task 4: `O(1)` Indexed & Branch-and-Bound Multi-Hop Path Graph + Thread Offload *(Completed in `f1b4738`, `205b055`)*

- [x] **Steps 1–5 completed and merged (`f1b4738`, `205b055`).**

---

### Task 5: Single-Pass Batched DuckDB Route Stability (`query_route_stability_batch`) *(Completed in `9ea0c97`)*

- [x] **Steps 1–5 completed and merged (`9ea0c97`).**

---

### Task 6: Network Connectivity Guard Auto-Pause, `120s` Latency Gate & Documentation Sync *(Completed in `be16b1e`, `471ad44`)*

- [x] **Steps 1–5 completed and merged (`be16b1e`, `471ad44`).**

---

### Task 7: Pre-24h Review Closure Fixes (P1/P2 Hardening Before Live Shadow Run) *(Completed in `24415ce`)*

- [x] **Steps 1–5 completed and merged (`24415ce`; `156 passed, 0 failed`).**

---

### Task 8: Live-Probe Runtime Blocker Fixes (Jupiter Swap v1, Stage 0 Per-Chain LI.FI & Timeouts, HTTP Pool Limits, Hyperliquid 5m Timeout Storm & `.gitignore`)

> **Spec Reference:** Section 8 (`8.1`–`8.5`) of [2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md](../specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md).

**Files:**
- Modify: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/collectors/cex_ccxt.py`
- Modify: `src/arb_monitor/mapping/sources.py`
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`, `.gitignore`
- Modify: `src/arb_monitor/pipeline.py`
- Modify Tests:
  - `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`
  - `tests/unit/test_multihop_graph_and_sim.py`
  - `tests/unit/test_mapping_builder.py`
  - `tests/unit/test_m1_credentials_and_noise_filter.py`

**Interfaces:**
- Produces in `collectors/dex_quote.py`:
  - `DEFAULT_JUPITER_BASE_URL = "https://lite-api.jup.ag/swap/v1"`
  - `DexQuoteCollector.__init__(..., jupiter_base_url: str = DEFAULT_JUPITER_BASE_URL, max_connections: int = 200, max_keepalive_connections: int = 40)`
- Produces in `collectors/base.py`:
  - `AbstractBaseCollector.__init__(..., max_connections: int = 100, max_keepalive_connections: int = 20)`
  - `create_httpx_client()` configures `httpx.Limits(max_connections=self.max_connections, max_keepalive_connections=self.max_keepalive_connections, keepalive_expiry=30.0)` and `httpx.Timeout(self.timeout_s, pool=max(30.0, self.timeout_s * 3.0))`.
- Produces in `mapping/sources.py`:
  - `fetch_lifi_tokens(client, chain_registry, enabled_chains, base_url="https://li.quest/v1", *, per_chain: bool = False, per_chain_timeout_s: float | None = None) -> list[RawLifiToken]`
- Produces in `config.py` & `config/settings.example.yaml`:
  - `AggregatorsConfig.jupiter_base_url: str = "https://lite-api.jup.ag/swap/v1"`
  - `SchedulerConfig.stage0_lifi_timeout_s: float = 180.0`
  - `SchedulerConfig.stage0_coingecko_timeout_s: float = 90.0`
  - `hyperliquid.timeout_s: 50.0` in `config/settings.example.yaml`
- Produces in `collectors/cex_ccxt.py`:
  - `CEXCollector._maybe_refresh_wallet_status()` updates `self._wallet_cache_ts = time.monotonic()` on failed/timed-out `fetch_currencies()` calls so subsequent 60s cycles do not re-trigger `3 × timeout_s` retries until `wallet_refresh_s` elapses.
- Produces in `.gitignore`:
  - Ignore `config/settings.yaml` alongside `config/settings.local.yaml`.

- [ ] **Step 1: Write failing tests covering all 5 live-probe blockers & `.gitignore`**

```python
# 1) tests/unit/test_multisource_dex_quotes_and_amm_fallback.py:
def test_dex_quote_collector_defaults_to_jupiter_swap_v1_and_high_pool_limits() -> None:
    collector = DexQuoteCollector()
    assert collector.jupiter_base_url == "https://lite-api.jup.ag/swap/v1"
    assert collector.max_connections == 200
    assert collector.max_keepalive_connections == 40
    client = collector.create_httpx_client()
    try:
        # Verify pool limits & pool timeout >= 30s are wired into the httpx transport/client
        pool_limits = client._transport._pool  # or inspect client._limits / timeout
        assert client.timeout.pool >= 30.0
    finally:
        asyncio.run(client.aclose())

@pytest.mark.asyncio
async def test_cex_wallet_refresh_failure_backs_off_instead_of_retrying_every_cycle() -> None:
    # Exchange whose fetch_currencies raises asyncio.TimeoutError;
    # call _maybe_refresh_wallet_status() twice with wallet_refresh_s=300.0, max_retries=0:
    # assert fetch_currencies called ONLY once (2nd call skips due to cooldown stamp)!

# 2) tests/unit/test_mapping_builder.py:
@pytest.mark.asyncio
async def test_fetch_lifi_tokens_per_chain_parallel_isolates_failing_chain(chain_registry: ChainRegistry) -> None:
    # Mock /v1/tokens?chains=1 -> 200 with ETH token, /v1/tokens?chains=728126428 -> 503 failure
    # Call fetch_lifi_tokens(..., enabled_chains=["eip155:1", "tron:mainnet"], per_chain=True)
    # Assert ETH token is returned despite Tron 503 (partial chain fault isolation!)

# 3) tests/unit/test_multihop_graph_and_sim.py:
# Update test_dex_quote_collector_fetch_pair_ladder mock URL to https://lite-api.jup.ag/swap/v1/quote

# 4) tests/unit/test_m1_credentials_and_noise_filter.py:
# In test_gitignore_protects_local_settings_and_env: assert "config/settings.yaml" in gi
# Also assert settings.scheduler.stage0_lifi_timeout_s == 180.0, stage0_coingecko_timeout_s == 90.0,
# settings.aggregators.jupiter_base_url == "https://lite-api.jup.ag/swap/v1", and hyperliquid.timeout_s == 50.0
```

- [ ] **Step 2: Run pytest on the 4 test files to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_multisource_dex_quotes_and_amm_fallback.py tests/unit/test_multihop_graph_and_sim.py tests/unit/test_mapping_builder.py tests/unit/test_m1_credentials_and_noise_filter.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`quote-api.jup.ag/v6 != lite-api.jup.ag/swap/v1`, missing `max_connections`, missing `per_chain` arg, missing `stage0_lifi_timeout_s`, wallet retry called twice).

- [ ] **Step 3: Implement all 5 live-probe blocker fixes + `.gitignore`**

1. **`src/arb_monitor/collectors/base.py`**:
   - Add `max_connections: int = 100` and `max_keepalive_connections: int = 20` to `AbstractBaseCollector.__init__`.
   - In `create_httpx_client()`, configure `limits=httpx.Limits(max_connections=self.max_connections, max_keepalive_connections=self.max_keepalive_connections, keepalive_expiry=30.0)` and `timeout=httpx.Timeout(self.timeout_s, pool=max(30.0, self.timeout_s * 3.0))`.
2. **`src/arb_monitor/collectors/dex_quote.py` & `src/arb_monitor/pipeline.py`**:
   - Define `DEFAULT_JUPITER_BASE_URL = "https://lite-api.jup.ag/swap/v1"`; set as default for `jupiter_base_url` in `DexQuoteCollector.__init__`; default `max_connections: int = 200`, `max_keepalive_connections: int = 40` and pass through to `super().__init__`.
   - Pass `jupiter_base_url=settings.aggregators.jupiter_base_url` in `MonitorPipeline.from_settings()`.
   - Update `FixturePipelineFactory._dex_quote_handler` to accept `request.url.host in {"lite-api.jup.ag", "quote-api.jup.ag"}`.
3. **`src/arb_monitor/mapping/sources.py`, `src/arb_monitor/config.py`, `config/settings.example.yaml`, `src/arb_monitor/pipeline.py`**:
   - Add `stage0_lifi_timeout_s: float = 180.0`, `stage0_coingecko_timeout_s: float = 90.0` to `SchedulerConfig`, and `jupiter_base_url: str = "https://lite-api.jup.ag/swap/v1"` to `AggregatorsConfig`; mirror in `config/settings.example.yaml`.
   - Update `fetch_lifi_tokens(..., per_chain: bool = False, per_chain_timeout_s: float | None = None)` so `per_chain=True` fetches chains concurrently with per-chain fault isolation (merging all healthy chains; raising only if all chains fail).
   - In `MonitorPipeline._fetch_live_mappings()`, use `httpx.Timeout(connect=15.0, read=budget, write=30.0, pool=30.0)` and matching `asyncio.wait_for` budgets (`stage0_coingecko_timeout_s` / `stage0_lifi_timeout_s`), and call `fetch_lifi_tokens(..., per_chain=True, per_chain_timeout_s=lifi_timeout)`.
4. **`config/settings.example.yaml` & `src/arb_monitor/collectors/cex_ccxt.py`**:
   - Raise `hyperliquid.timeout_s` from `20.0` to `50.0` in `config/settings.example.yaml`.
   - In `CEXCollector._maybe_refresh_wallet_status()`, stamp `self._wallet_cache_ts = time.monotonic()` when `fetch_currencies()` returns `None` / non-dict after retries so failing/slow venues back off cleanly for `wallet_refresh_s`.
5. **`.gitignore`**:
   - Add `config/settings.yaml` right next to `config/settings.local.yaml`.

- [ ] **Step 4: Run full pytest suite, offline smoke checks, and 5-cycle live re-probe**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
$env:PYTHONPATH="E:/arbitrage/src"; $env:ARB_MONITOR_CEX_BINANCE_API_KEY="ro_smoke_key"; $env:ARB_MONITOR_CEX_BINANCE_API_SECRET="ro_smoke_secret"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json --strict --required-venues binance
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --data-dir .tmp-pytest/task8_smoke
```
Expected: Full pytest suite passes with `0 failed, 0 skipped`; preflight exits `0`; offline multihop dry-run exits `0`.

- [ ] **Step 5: Commit & Push to `main`**

```bash
git add .gitignore config/settings.example.yaml src/arb_monitor/config.py src/arb_monitor/collectors/base.py src/arb_monitor/collectors/dex_quote.py src/arb_monitor/collectors/cex_ccxt.py src/arb_monitor/mapping/sources.py src/arb_monitor/pipeline.py tests/unit/test_multisource_dex_quotes_and_amm_fallback.py tests/unit/test_multihop_graph_and_sim.py tests/unit/test_mapping_builder.py tests/unit/test_m1_credentials_and_noise_filter.py
git commit -m "fix(live-probe): migrate Jupiter to swap/v1, parallelize Stage 0 LI.FI with raised timeouts, expand HTTP pool limits, and fix Hyperliquid 5m timeout storm"
git push origin main
```

---

## Post-Task-8 Live Verification Runbook (Operator / Re-Probe -> 26h Shadow Run)

After Task 8 is merged and pushed (confirming no stale `HTTP_PROXY`/`HTTPS_PROXY` Clash fake-ip env vars in the shell):

1. **Sync local git-ignored `config/settings.yaml`** with `config/settings.example.yaml`:
   - Apply `hyperliquid.timeout_s: 50.0`, `scheduler.stage0_lifi_timeout_s: 180.0`, `scheduler.stage0_coingecko_timeout_s: 90.0`, `aggregators.jupiter_base_url: "https://lite-api.jup.ag/swap/v1"`.
   - For calibrated shadow-run candidate yield, override locally: `multihop_coarse_spread_pct: 0.02`, `max_transform_hops: 3`, `max_total_legs: 5`, and **keep `max_cycle_gap_s: 300.0`** (do NOT regress to `180.0`).
2. **Online Strict Preflight** (verify Binance OK and Hyperliquid `load_markets` succeeds within `50s`):
   ```powershell
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.yaml --json --strict --required-venues binance
   ```
3. **5-Cycle Re-Probe** (verify: zero `stage0_lifi_tokens_failed`, zero `stage0_coingecko_coins_failed`, zero `PoolTimeout`, live Solana Jupiter quotes > 0, live KyberSwap hits > 0, regular cycle p95 well under `120s`, no 90s 5-minute spikes):
   ```powershell
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --config config/settings.yaml --data-dir data/m1_7chain_probe_v2 --max-cycles 5
   ```
4. **Clean 26h M1 Shadow Run & Calibration Report**:
   ```powershell
   # NOTE: the CLI flag is `--max-duration-s` (seconds). There is no `--max-duration-hours`;
   # passing it aborts with `unrecognized arguments` and exit code 2 before any cycle runs.
   # Proxy env vars must ALL be cleared including lower-case ones (httpx resolves them via
   # urllib.request.getproxies(), which lower-cases key names) — a bare name in Remove-Item
   # is treated as a file path and silently skipped.
   Remove-Item Env:HTTP_PROXY,Env:HTTPS_PROXY,Env:ALL_PROXY,Env:http_proxy,Env:https_proxy,Env:all_proxy -ErrorAction SilentlyContinue
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --config config/settings.yaml --data-dir data/m1_24h_v3 --max-duration-s 93600
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir data/m1_24h_v3 --hours 27 --max-regular-p95-s 120 --required-cex-venues binance --min-cex-verified-ratio 0.0 --max-error-cycle-ratio 0.02 --output reports/m1_shadow_report.md
   ```
