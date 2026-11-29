# Phase 3 On-Chain Scaling, Tron Integration & Network-Resilient Runtime Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executed Tasks 1–6 via strict TDD in `conda alpha311` (completed through `471ad44`); independent review verified Tasks 1–6 and queued **Task 7** (Pre-24h Review Closure Fixes) for `agy-b` execution before live 5-cycle probe & 24h shadow run.

**Goal:** Pivot traditional CEX polling to `binance`-only while retaining all 3 `HYBRID_DEX` orderbook venues and expanding active chains to 7 (`ETH`, `SOL`, `BSC`, `TRON`, `Arbitrum`, `Base`, `HyperEVM`), eliminating super-linear graph/collector/DuckDB bottlenecks (`< 0.5s` graph CPU, `120s` regular-cycle p95 gate with `15+` node headroom) and adding automatic network-disconnect pause/recovery.

**Architecture:** Preserves the single-process `asyncio` pipeline, read-only boundary, and all Hive Parquet/REST schemas. Adds `O(1)` mapping indexes and USD-normalized branch-and-bound DFS pruning in `path_graph.py`, `(provider, chain_id)` partitioned rate-limiters/breakers with 4xx false-trip immunity in `collectors/`, keyless KyberSwap EVM + TronGrid SunSwap V2 + `TIER_B`-capped AMM fallback quoting, single-pass `query_route_stability_batch_list()` in DuckDB, and `ConnectivityGuard` auto-pause on global transport/proxy outages.

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `pydantic 2.11`, `pydantic-settings`, `polars 1.36`, `pyarrow 17.0`, `duckdb`, `ccxt`, `httpx`, `fastapi`, `rich`, `structlog`, `pytest`, `pytest-asyncio`, `respx` (pre-installed in `alpha311` — zero `pip install`).

**Spec:** [docs/superpowers/specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md](../specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md)

## Global Constraints

- **Read-Only Invariant**: Zero private keys, zero signing, zero order/withdrawal write calls (`triggerconstantcontract` on TronGrid is strictly read-only simulation).
- **Zero Environment Mutation**: Always run `C:\Users\Administrator\miniconda3\envs\alpha311\python.exe`; NEVER run `pip install` or modify `conda alpha311`. Tron Base58Check and ABI encoding MUST use Python stdlib (`hashlib`, `int.to_bytes`).
- **Zero Secret Leakage**: API keys, secrets, passwords, webhook URLs, and proxy credentials MUST NEVER appear in logs, CLI output, JSON snapshots, Parquet files, or `/api/v1/*`.
- **Zero Schema or Offline Replay Regression**: Keep all Hive Parquet schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`, `asset_mapping`) unchanged, and preserve deterministic `--dry-run` replay on `tests/fixtures/recorded_market_bundle.json` and `recorded_multihop_bundle.json`.
- **Canonical Values**:
  - `MAX_REGULAR_CYCLE_P95_S = 120.0` in `src/arb_monitor/diagnostics/report.py`.
  - Enabled traditional `CEX` in `config/settings.example.yaml`: `["binance"]` (`okx`, `gate`, `mexc` kept with `enabled: false`); enabled `HYBRID_DEX`: `["hyperliquid", "aster", "backpack"]`.
  - Enabled chains in `config/settings.example.yaml`: `["eip155:1", "solana:mainnet", "eip155:56", "tron:mainnet", "eip155:42161", "eip155:8453", "eip155:999"]`.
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
6. **Same-Route Multi-Path Stability Key Isolation & Proxy Disconnect Resilience (Added in Independent Review)** — Two candidate paths sharing `(canonical_id, buy_venue, sell_venue)` with different `optimal_size_usd` (e.g. `$5,000` vs `$0.0`) MUST NOT overwrite each other's `low_sell_turnover_warning`; concurrent collector calls MUST NOT wipe out a cycle's transport-failure signal; proxy `502`/`504` disconnects MUST trigger `ConnectivityGuard`; and `wait_until_online()` deadline expiry MUST exit cleanly without falsely logging `network_connectivity_restored` (pinned in Task 7).

---

## File Structure

- **Modify**: `src/arb_monitor/models/asset.py`, `src/arb_monitor/models/market.py`
- **Modify**: `config/chain_registry.yaml`, `config/settings.example.yaml`, `src/arb_monitor/config.py`
- **Modify**: `src/arb_monitor/mapping/chain_normalizer.py`, `src/arb_monitor/mapping/builder.py`
- **Modify**: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_screener.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/collectors/cex_ccxt.py`, `src/arb_monitor/collectors/security_goplus.py`, `src/arb_monitor/collectors/bridge_lifi.py`
- **Modify**: `src/arb_monitor/engine/edge_cache.py`, `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/engine/multihop_sim.py`, `src/arb_monitor/engine/scoring.py`, `src/arb_monitor/engine/__init__.py`
- **Modify**: `src/arb_monitor/storage/repository.py`
- **Create**: `src/arb_monitor/ops/connectivity.py`
- **Modify**: `src/arb_monitor/ops/__init__.py`, `src/arb_monitor/ops/health.py`
- **Modify**: `src/arb_monitor/pipeline.py`, `src/arb_monitor/diagnostics/report.py`
- **Modify**: `README.md`, `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`
- **Modify Existing Tests**: `tests/unit/test_hybrid_dex_config_and_networks.py`, `tests/unit/test_m1_diagnostics_cli.py`, `tests/unit/test_duckdb_batch_stability.py`, `tests/unit/test_connectivity_guard_and_pause.py`, `tests/unit/test_collector_partitions_and_whitelist_stability.py`, `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`
- **Create New Tests**:
  - `tests/unit/test_tron_and_native_gas_mapping.py`
  - `tests/unit/test_collector_partitions_and_whitelist_stability.py`
  - `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`
  - `tests/unit/test_path_graph_scaling_and_equivalence.py`
  - `tests/unit/test_duckdb_batch_stability.py`
  - `tests/unit/test_connectivity_guard_and_pause.py`

---

### Task 1: 7-Chain & Binance-Only Topology, Tron Normalization & Native Gas Hub Mapping *(Completed in `2da3981`)*

**Files:**
- Modify: `src/arb_monitor/models/asset.py`, `config/chain_registry.yaml`, `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/mapping/chain_normalizer.py`, `src/arb_monitor/mapping/builder.py`
- Modify: `src/arb_monitor/collectors/security_goplus.py`, `src/arb_monitor/collectors/bridge_lifi.py`, `src/arb_monitor/pipeline.py`
- Modify Test: `tests/unit/test_hybrid_dex_config_and_networks.py`
- Create Test: `tests/unit/test_tron_and_native_gas_mapping.py`

- [x] **Step 1: Write failing tests in `tests/unit/test_hybrid_dex_config_and_networks.py` and `tests/unit/test_tron_and_native_gas_mapping.py`**
- [x] **Step 2: Run pytest to verify RED failure**
- [x] **Step 3: Implement Tron registry, config fields, Base58Check/hex41 normalizers, Stage 0 native-gas hub binding, GoPlus/LI.FI Tron address handling, and `FixturePipelineFactory` bundle venue preservation**
- [x] **Step 4: Run pytest on mapping, config, and integration replay tests to verify GREEN**
- [x] **Step 5: Commit (`2da3981`)**

---

### Task 2: Collector 4xx Breaker Immunity, Per-Partition Guards, Whitelist Anti-Thrash & Staggered Discovery *(Completed in `af52206`, `1f5ced0`)*

**Files:**
- Modify: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_screener.py`, `src/arb_monitor/ops/health.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_collector_partitions_and_whitelist_stability.py`

- [x] **Step 1: Write failing tests in `tests/unit/test_collector_partitions_and_whitelist_stability.py`**
- [x] **Step 2: Run pytest to verify RED failure**
- [x] **Step 3: Implement 4xx breaker filter, partitioned limiters/breakers, `_post_json`, `HealthMonitor` `dexscreener:*` criticality, `_known_cex_spot_bases` memory, and per-chain staggered discovery in `pipeline.py`**
- [x] **Step 4: Run pytest to verify GREEN**
- [x] **Step 5: Commit (`af52206`, plus failing-chain whitelist preservation in `1f5ced0`)**

---

### Task 3: Multi-Source Stage 2 Quoting (KyberSwap EVM, TronGrid SunSwap V2, `TIER_B`-Capped AMM Fallback & Concurrent CEX Depth) *(Completed in `3bb7688`)*

**Files:**
- Modify: `src/arb_monitor/models/market.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/collectors/cex_ccxt.py`
- Modify: `src/arb_monitor/engine/edge_cache.py`, `src/arb_monitor/engine/multihop_sim.py`, `src/arb_monitor/engine/scoring.py`, `src/arb_monitor/engine/__init__.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`

- [x] **Step 1: Write failing tests in `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`**
- [x] **Step 2: Run pytest to verify RED failure**
- [x] **Step 3: Implement multi-source `DexQuoteCollector`, SunSwap V2 ABI codec, `build_amm_reserve_fallback_ladder`, `AMM_RESERVE_ESTIMATE` tier cap, and concurrent `CEXCollector.fetch_raw_orderbook_and_vol15m`**
- [x] **Step 4: Run pytest to verify GREEN**
- [x] **Step 5: Commit (`3bb7688`)**

---

### Task 4: `O(1)` Indexed & Branch-and-Bound Multi-Hop Path Graph + Thread Offload *(Completed in `f1b4738`, `205b055`)*

**Files:**
- Modify: `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_path_graph_scaling_and_equivalence.py`

- [x] **Step 1: Write failing benchmark & equivalence tests in `tests/unit/test_path_graph_scaling_and_equivalence.py`**
- [x] **Step 2: Run pytest to verify RED failure**
- [x] **Step 3: Implement `O(1)` mapping indexes, best-pool per-DEX deduplication, `< 2` channel leaf pre-pruning, branch-and-bound DFS, and `asyncio.to_thread` offload**
- [x] **Step 4: Run pytest to verify GREEN**
- [x] **Step 5: Commit (`f1b4738`, plus cached address normalization & per-token suffix gain bound in `205b055`)**

---

### Task 5: Single-Pass Batched DuckDB Route Stability (`query_route_stability_batch`) *(Completed in `9ea0c97`)*

**Files:**
- Modify: `src/arb_monitor/storage/repository.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_duckdb_batch_stability.py`

- [x] **Step 1: Write failing tests in `tests/unit/test_duckdb_batch_stability.py`**
- [x] **Step 2: Run pytest to verify RED failure**
- [x] **Step 3: Implement `query_route_stability_batch` in `storage/repository.py` and wire into `MonitorPipeline.run_cycle()`**
- [x] **Step 4: Run pytest to verify GREEN**
- [x] **Step 5: Commit (`9ea0c97`)**

---

### Task 6: Network Connectivity Guard Auto-Pause, `120s` Latency Gate & Documentation Sync *(Completed in `be16b1e`, `471ad44`)*

**Files:**
- Create: `src/arb_monitor/ops/connectivity.py`
- Modify: `src/arb_monitor/ops/__init__.py`, `src/arb_monitor/pipeline.py`, `src/arb_monitor/diagnostics/report.py`
- Modify: `README.md`, `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`
- Modify Test: `tests/unit/test_m1_diagnostics_cli.py`, `tests/unit/test_cli_runtime_windows.py`
- Create Test: `tests/unit/test_connectivity_guard_and_pause.py`

- [x] **Step 1: Write failing tests in `tests/unit/test_m1_diagnostics_cli.py` and `tests/unit/test_connectivity_guard_and_pause.py`**
- [x] **Step 2: Run pytest to verify RED failure**
- [x] **Step 3: Implement `ConnectivityGuard`, wire offline pause/resume into `MonitorPipeline`, update `MAX_REGULAR_CYCLE_P95_S = 120.0`, and sync `README.md` + roadmap docs**
- [x] **Step 4: Run full test suite & CLI smoke checks to verify 100% GREEN**
- [x] **Step 5: Commit (`be16b1e`, plus strict keyless preflight test `.env` isolation in `471ad44`)**

---

### Task 7: Pre-24h Review Closure Fixes (P1/P2 Hardening Before Live Shadow Run)

> **Spec Reference:** Section 7 (`7.1`–`7.6`) of [2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md](../specs/2026-11-29-arb-monitor-onchain-scaling-and-tron-design.md).

**Files:**
- Modify: `src/arb_monitor/storage/repository.py`
- Modify: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_quote.py`
- Modify: `src/arb_monitor/ops/connectivity.py`
- Modify: `src/arb_monitor/engine/multihop_sim.py`
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/pipeline.py`
- Modify: `README.md`
- Modify Tests:
  - `tests/unit/test_duckdb_batch_stability.py`
  - `tests/unit/test_connectivity_guard_and_pause.py`
  - `tests/unit/test_collector_partitions_and_whitelist_stability.py`
  - `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`

**Interfaces:**
- Produces in `storage/repository.py`:
  - `DuckDBRepository.query_route_stability_batch_list(self, routes: Sequence[tuple[str, str, str, float]], now_ts: datetime, *, coarse_threshold_pct: float = 0.15, max_cycle_gap_s: float = 300.0) -> list[StabilityMetrics]` (exact positional correspondence with `routes`; opens **1** DuckDB connection; `query_route_stability_batch` delegates to it).
- Produces in `collectors/base.py`:
  - `_is_connectivity_transport_error(exc: BaseException, *, has_proxy: bool = False) -> bool` (`True` for `TimeoutError`, `httpx.TransportError`, `ccxt.NetworkError`, `OSError`, or when `has_proxy` is `True` and HTTP status is `502`/`504`).
  - `AbstractBaseCollector.had_transport_error_since_reset: bool` (sticky within a cycle; NOT cleared by a trailing 4xx/500/success call; cleared only by `reset_transport_error_flag()` and `reset_breakers()`).
  - `AbstractBaseCollector.reset_transport_error_flag(self) -> None`.
- Produces in `ops/connectivity.py`:
  - `ConnectivityGuard.last_wait_recovered: bool` (set `True` when a probe URL succeeds; `False` when `wait_until_online()` exits due to `stop_deadline_mono` or empty URLs).
- Produces in `engine/multihop_sim.py` & `pipeline.py`:
  - `"USDD"` included in `multihop_sim.py:_USD_STABLE_SYMBOLS` and `pipeline.py:_USD_STABLES`.
- Produces in `config.py` & `config/settings.example.yaml`:
  - `AggregatorsConfig.trongrid_api_key: str | None = None` (wired to `DexQuoteCollector(..., trongrid_api_key=...)` -> `TRON-PRO-API-KEY` header when set).
  - `SchedulerConfig.failed_discovery_retry_minutes: float = 10.0` (cooldown before re-attempting discovery on a failing chain).

- [ ] **Step 1: Write failing tests covering all P1 & P2 closure contracts**

```python
# 1) tests/unit/test_duckdb_batch_stability.py (P1-1: same route key, distinct optimal_size_usd)
@pytest.mark.asyncio
async def test_query_route_stability_batch_list_preserves_distinct_optimal_sizes_for_same_route(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Seed 15m sell turnover = $1,000 for ("tok-dup", "binance", "raydium:solana:mainnet")
    # Pass two entries for the SAME (cid, buy_v, sell_v): opt_usd=5000.0 followed by opt_usd=0.0
    # Assert open_calls == 1, len(res) == 2
    # Assert res[0].low_sell_turnover_warning is True (NOT overwritten by res[1]!)
    # Assert res[1].low_sell_turnover_warning is False

# 2) tests/unit/test_connectivity_guard_and_pause.py (P1-2 & P2-2b: sticky flag, proxy 502/504, deadline exit)
@pytest.mark.asyncio
async def test_sticky_transport_flag_survives_trailing_404_and_proxy_502_triggers_transport_flag() -> None:
    # Collector with proxy="http://127.0.0.1:7890":
    # (a) Call 1 raises httpx.ConnectError -> had_transport_error_since_reset is True
    #     Call 2 returns HTTP 404 -> last_error_was_transport is False, BUT had_transport_error_since_reset REMAINS True!
    #     reset_transport_error_flag() clears had_transport_error_since_reset to False
    # (b) Call 3 returns HTTP 502 with proxy set -> had_transport_error_since_reset is True
    # (c) Collector with proxy=None returning HTTP 502 -> had_transport_error_since_reset is False

@pytest.mark.asyncio
async def test_connectivity_guard_deadline_expiry_sets_last_wait_recovered_false_and_breaks_run_loop(
    tmp_path: Path,
) -> None:
    # wait_until_online(stop_deadline_mono=already_expired) -> guard.last_wait_recovered is False
    # run_loop(max_duration_s=0.01) when offline -> exits cleanly without extra cycle or false restore

# 3) tests/unit/test_multisource_dex_quotes_and_amm_fallback.py (P1-3 & P2-1: USDD stable + TronGrid API key)
@pytest.mark.asyncio
async def test_trongrid_sunswap_sends_api_key_header_when_configured_and_omits_when_none() -> None:
    # Verify TRON-PRO-API-KEY header sent iff trongrid_api_key is set

def test_multihop_sim_treats_usdd_as_usd_stable_for_cex_book_and_tax_exemption() -> None:
    # Simulate CEX_SPOT_BUY on TOK/USDD using cex_books_usd (NOT cex_books_raw) and DEX_SWAP USDD->TOK
    # Assert feasible is True, fee_usd > 0, and USDD is not taxed as non-stablecoin

# 4) tests/unit/test_collector_partitions_and_whitelist_stability.py (P2-2a: failed discovery cooldown)
@pytest.mark.asyncio
async def test_failed_chain_discovery_enters_cooldown_without_forcing_every_cycle_discovery(
    tmp_path: Path,
) -> None:
    # Configure failed_discovery_retry_minutes=10.0, dex_whitelist_refresh_minutes=30.0
    # Cold start at t0 succeeds for ETH & BSC; at t0+31m BSC returns 503 while ETH succeeds
    # At t0+32m (1m later, inside 10m cooldown): _select_stage1_dex_mappings returns is_discovery is False!
    # At t0+42m (11m later, past 10m cooldown): BSC becomes due again (is_discovery is True) and refreshes cleanly
```

- [ ] **Step 2: Run pytest on the 4 test files to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_duckdb_batch_stability.py tests/unit/test_connectivity_guard_and_pause.py tests/unit/test_multisource_dex_quotes_and_amm_fallback.py tests/unit/test_collector_partitions_and_whitelist_stability.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`AttributeError: 'DuckDBRepository' object has no attribute 'query_route_stability_batch_list'`, missing `had_transport_error_since_reset`, missing `trongrid_api_key`, `USDD` simulation failure, cooldown failure).

- [ ] **Step 3: Implement all P1 & P2 closure fixes and sync `README.md`**

1. **`src/arb_monitor/storage/repository.py` & `src/arb_monitor/pipeline.py` (P1-1)**:
   - Implement `query_route_stability_batch_list()` in `DuckDBRepository` returning `list[StabilityMetrics]` in exact input order using a single `_open_table_connection("coarse_quotes", ...)`.
   - Have `query_route_stability_batch()` delegate to `query_route_stability_batch_list()` and build the `dict[tuple[str, str, str], StabilityMetrics]`.
   - In `MonitorPipeline.run_cycle()`, prefer `query_route_stability_batch_list()` and index by loop position `idx`, preserving fallback to `query_route_stability_batch()` / `query_route_stability()` for custom test doubles.
2. **`src/arb_monitor/collectors/base.py`, `src/arb_monitor/ops/connectivity.py`, `src/arb_monitor/pipeline.py` (P1-2 & P2-2b)**:
   - Add `_is_connectivity_transport_error(exc, has_proxy=...)`, `had_transport_error_since_reset`, and `reset_transport_error_flag()` on `AbstractBaseCollector`; clear `had_transport_error_since_reset` in `reset_breakers()`.
   - In `MonitorPipeline._collect_stage1_quotes()`, call `reset_transport_error_flag()` on all CEX collectors and `dex_screener` before polling, catch `ccxt.NetworkError` in the `gather` exception branch, and check `had_transport_error_since_reset or last_error_was_transport`.
   - Add `self.last_wait_recovered: bool = False` on `ConnectivityGuard`; set `True` only when a probe returns `True`, `False` on deadline expiry or empty probe URLs. In `run_loop()`, break with `network_offline_pause_deadline_reached` when `not getattr(self.connectivity_guard, "last_wait_recovered", True)`.
3. **`src/arb_monitor/engine/multihop_sim.py` & `src/arb_monitor/pipeline.py` (P1-3)**:
   - Add `"USDD"` to `_USD_STABLE_SYMBOLS` in `multihop_sim.py` and `_USD_STABLES` in `pipeline.py`.
4. **`src/arb_monitor/config.py`, `config/settings.example.yaml`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/pipeline.py` (P2-1)**:
   - Add `AggregatorsConfig.trongrid_api_key: str | None = None` and `trongrid_api_key: null` in `config/settings.example.yaml`.
   - Add `trongrid_api_key: str | None = None` to `DexQuoteCollector.__init__()`, pass from `MonitorPipeline.from_settings()`, and inject `headers={"TRON-PRO-API-KEY": self.trongrid_api_key}` in `_query_sunswap_v2_path()` only when non-empty.
5. **`src/arb_monitor/config.py`, `config/settings.example.yaml`, `src/arb_monitor/pipeline.py` (P2-2a)**:
   - Add `SchedulerConfig.failed_discovery_retry_minutes: float = 10.0` (and in `config/settings.example.yaml`).
   - Add `self._dex_discovery_retry_after_by_chain: dict[str, datetime] = {}` on `MonitorPipeline` (cleared on mapping signature reset); set cooldown for failed chains in `_update_dex_active_whitelist()`, clear on successful refresh, and respect cooldown in `_select_stage1_dex_mappings()`.
6. **`README.md` (P2-3)**:
   - Remove the stale sentence claiming `eip155:999` (`HyperEVM`) requires manual addition to `enabled_chains`, and document optional `ARB_MONITOR__AGGREGATORS__TRONGRID_API_KEY`.

- [ ] **Step 4: Run full test suite & offline CLI smoke checks to verify 100% GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
$env:PYTHONPATH="E:/arbitrage/src"; $env:ARB_MONITOR_CEX_BINANCE_API_KEY="ro_smoke_key"; $env:ARB_MONITOR_CEX_BINANCE_API_SECRET="ro_smoke_secret"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json --strict --required-venues binance
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --data-dir .tmp-pytest/review_closure_smoke
```
Expected: Full pytest suite passes with `0 failed, 0 skipped`; preflight exits `0`; offline multihop dry-run exits `0`.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/storage/repository.py src/arb_monitor/collectors/base.py src/arb_monitor/collectors/dex_quote.py src/arb_monitor/ops/connectivity.py src/arb_monitor/engine/multihop_sim.py src/arb_monitor/config.py config/settings.example.yaml src/arb_monitor/pipeline.py README.md tests/unit/test_duckdb_batch_stability.py tests/unit/test_connectivity_guard_and_pause.py tests/unit/test_multisource_dex_quotes_and_amm_fallback.py tests/unit/test_collector_partitions_and_whitelist_stability.py
git commit -m "fix(review): close P1/P2 audit findings for batch stability, proxy offline guard, USDD, and TronGrid key"
```

---

## Post-Task-7 Live Verification Runbook (Operator / Live Probe)

After Task 7 is committed and pushed, execute the following live checks (do **not** commit runtime `data/` artifacts or `.env`):

1. **Sync local `config/settings.yaml`** with `config/settings.example.yaml` (`okx`/`gate`/`mexc` disabled, 7 `enabled_chains`, `TRX`/`WTRX` core hubs, `enable_kyberswap: true`, `ops.network_probe_urls`, `failed_discovery_retry_minutes: 10.0`).
2. **Online Strict Preflight**:
   ```powershell
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.yaml --json --strict --required-venues binance
   ```
3. **5-Cycle 7-Chain Live Probe** (verify LI.FI 7-chain `/v1/tokens`, Binance native gas hub mappings, graph CPU `< 0.5s`, regular cycle `~15–35s`, KyberSwap & TronGrid hit rates):
   ```powershell
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --config config/settings.yaml --data-dir data/m1_7chain_probe --max-cycles 5
   ```
4. **Clean 24h+ M1 Shadow Run & Calibration Report**:
   ```powershell
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --config config/settings.yaml --data-dir data/m1_24h_v3 --max-duration-hours 26
   $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir data/m1_24h_v3 --hours 36 --max-regular-p95-s 120 --required-cex-venues binance --min-cex-verified-ratio 0.0 --max-error-cycle-ratio 0.02 --output reports/m1_shadow_report.md
   ```
