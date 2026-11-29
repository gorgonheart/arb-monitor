# Phase 3 On-Chain Scaling, Tron Integration & Network-Resilient Runtime Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes Tasks 1–6 via strict TDD in `conda alpha311`; an independent review session performs code review and final verification.

**Goal:** Pivot traditional CEX polling to `binance`-only while retaining all 3 `HYBRID_DEX` orderbook venues and expanding active chains to 7 (`ETH`, `SOL`, `BSC`, `TRON`, `Arbitrum`, `Base`, `HyperEVM`), eliminating super-linear graph/collector/DuckDB bottlenecks (`< 0.5s` graph CPU, `120s` regular-cycle p95 gate with `15+` node headroom) and adding automatic network-disconnect pause/recovery.

**Architecture:** Preserves the single-process `asyncio` pipeline, read-only boundary, and all Hive Parquet/REST schemas. Adds `O(1)` mapping indexes and USD-normalized branch-and-bound DFS pruning in `path_graph.py`, `(provider, chain_id)` partitioned rate-limiters/breakers with 4xx false-trip immunity in `collectors/`, keyless KyberSwap EVM + TronGrid SunSwap V2 + `TIER_B`-capped AMM fallback quoting, single-pass `query_route_stability_batch()` in DuckDB, and `ConnectivityGuard` auto-pause on global transport outages.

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
- **Modify Existing Tests**: `tests/unit/test_hybrid_dex_config_and_networks.py`, `tests/unit/test_m1_diagnostics_cli.py`
- **Create New Tests**:
  - `tests/unit/test_tron_and_native_gas_mapping.py`
  - `tests/unit/test_collector_partitions_and_whitelist_stability.py`
  - `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`
  - `tests/unit/test_path_graph_scaling_and_equivalence.py`
  - `tests/unit/test_duckdb_batch_stability.py`
  - `tests/unit/test_connectivity_guard_and_pause.py`

---

### Task 1: 7-Chain & Binance-Only Topology, Tron Normalization & Native Gas Hub Mapping

**Files:**
- Modify: `src/arb_monitor/models/asset.py`, `config/chain_registry.yaml`, `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/mapping/chain_normalizer.py`, `src/arb_monitor/mapping/builder.py`
- Modify: `src/arb_monitor/collectors/security_goplus.py`, `src/arb_monitor/collectors/bridge_lifi.py`, `src/arb_monitor/pipeline.py`
- Modify Test: `tests/unit/test_hybrid_dex_config_and_networks.py`
- Create Test: `tests/unit/test_tron_and_native_gas_mapping.py`

**Interfaces:**
- Consumes: Existing `ChainInfo`, `AppSettings`, `ChainRegistry`, `AssetMappingBuilder`, `GoPlusSecurityCollector`, `LifiBridgeCollector`, and `FixturePipelineFactory`.
- Produces in `models/asset.py`: `ChainInfo.native_gas_symbol: str | None = None`
- Produces in `config.py`:
  - `AggregatorsConfig.enable_kyberswap: bool = True`
  - `ThresholdsConfig.amm_fallback_chains: list[str] = Field(default_factory=lambda: ["tron:mainnet"])`
  - `ThresholdsConfig.amm_fallback_haircut_bps: int = 50`
  - `ThresholdsConfig.core_hub_symbols` includes `"TRX"` and `"WTRX"`
  - `SchedulerConfig.max_discovery_chains_per_cycle: int = 3`
  - `SchedulerConfig.graph_thread_offload_min_quotes: int = 500`
  - `OpsHealthConfig.network_probe_urls: list[str]`, `offline_backoff_initial_s: float = 5.0`, `offline_backoff_max_s: float = 30.0`, `offline_min_failing_sources: int = 2`
- Produces in `mapping/chain_normalizer.py`:
  - `tron_base58_to_evm_hex(address: str) -> str | None`
  - `tron_hex41_to_base58(address: str) -> str | None`
  - `normalize_contract_address(chain_id: str, address: str) -> str`

- [ ] **Step 1: Write failing tests in `tests/unit/test_hybrid_dex_config_and_networks.py` and `tests/unit/test_tron_and_native_gas_mapping.py`**

```python
# In tests/unit/test_hybrid_dex_config_and_networks.py: update test_settings_example_loads_cex_and_hybrid_dex_venues
assert [c.id for c in traditional_cex] == ["binance"]
disabled_cex = [c.id for c in settings.cexs if not c.enabled and c.venue_class == "CEX"]
assert disabled_cex == ["okx", "gate", "mexc"]
assert settings.enabled_chains == [
    "eip155:1", "solana:mainnet", "eip155:56", "tron:mainnet",
    "eip155:42161", "eip155:8453", "eip155:999",
]

# In tests/unit/test_tron_and_native_gas_mapping.py:
def test_tron_registry_base58_hex41_roundtrip_and_invalid_checksum():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    assert reg.normalize_chain("TRC20") == "tron:mainnet"
    assert reg.normalize_chain("TRX") == "tron:mainnet"
    assert reg.get_chain("tron:mainnet").lifi_chain_id == 728126428
    assert reg.get_chain("tron:mainnet").native_gas_symbol == "TRX"
    usdt_b58 = "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"
    usdt_hex20 = "a614f803b6fd780986a42c78ec9c7f77e6ded13c"
    assert tron_base58_to_evm_hex(usdt_b58) == usdt_hex20
    assert tron_base58_to_evm_hex("TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6X") is None
    assert tron_hex41_to_base58(f"41{usdt_hex20}") == usdt_b58
    assert normalize_contract_address("tron:mainnet", f"0x41{usdt_hex20.upper()}") == usdt_b58
    assert normalize_contract_address("tron:mainnet", f" {usdt_b58} ") == usdt_b58

def test_native_gas_symbol_resolves_to_wrapped_hub_while_contractless_erc20_rejects():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    builder = AssetMappingBuilder(reg, enabled_chains=["tron:mainnet", "eip155:1", "solana:mainnet"])
    mappings = builder.build_mappings(
        cex_networks=[
            RawCEXCurrencyNetwork(venue_name="binance", currency_code="TRX", raw_network="TRC20", chain_id="tron:mainnet", contract_address=None, withdraw_fee=1.0, min_withdraw=15.0),
            RawCEXCurrencyNetwork(venue_name="binance", currency_code="ETH", raw_network="ERC20", chain_id="eip155:1", contract_address="0x0000000000000000000000000000000000000000", withdraw_fee=0.001, min_withdraw=0.01),
            RawCEXCurrencyNetwork(venue_name="backpack", currency_code="SOL", raw_network="SOL", chain_id="solana:mainnet", contract_address="So1", withdraw_fee=0.005, min_withdraw=0.05),
            RawCEXCurrencyNetwork(venue_name="binance", currency_code="PEPE", raw_network="TRC20", chain_id="tron:mainnet", contract_address=None),
        ],
        cg_coins=[], lifi_tokens=[],
    )
    cex_rows = {(m.venue_name, m.venue_symbol, m.chain_id): m for m in mappings if m.venue_type == "CEX"}
    assert cex_rows[("binance", "TRX", "tron:mainnet")].contract_address == "TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR"
    assert cex_rows[("binance", "TRX", "tron:mainnet")].decimals == 6
    assert cex_rows[("binance", "ETH", "eip155:1")].contract_address == "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
    assert cex_rows[("backpack", "SOL", "solana:mainnet")].contract_address == "So11111111111111111111111111111111111111112"
    assert ("binance", "PEPE", "tron:mainnet") not in cex_rows

@pytest.mark.asyncio
async def test_goplus_and_lifi_bridge_preserve_tron_base58_addresses():
    # Assert GoPlus calls /api/v1/token_security/tron?contract_addresses=TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t (exact case)
    # Assert LifiBridgeCollector uses fromAddress/toAddress == "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb" when chain is tron:mainnet (728126428)
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_config_and_networks.py tests/unit/test_tron_and_native_gas_mapping.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`ImportError: cannot import name 'tron_base58_to_evm_hex'` and config venue/chain list mismatch).

- [ ] **Step 3: Implement Tron registry, config fields, Base58Check/hex41 normalizers, Stage 0 native-gas hub binding, GoPlus/LI.FI Tron address handling, and `FixturePipelineFactory` bundle venue preservation**

- In `mapping/builder.py`, treat `None`, `""`, `"0x0"`, `"0x0000000000000000000000000000000000000000"`, `"0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"`, `"so1"`, `"bnb"`, `"trx"` (case-insensitive) as native sentinels; resolve strictly when `chain_info.native_gas_symbol` matches `net.currency_code.strip().upper()`.
- In `pipeline.py:FixturePipelineFactory.build`, construct `cex_collectors` for `cex_cfg` where `cex_cfg.enabled or cex_cfg.id in bundle.get("stage0", {}).get("cex_currencies", {})` (with `cex_cfg.model_copy(update={"enabled": True})`, and pass an adjusted `settings` copy with those bundle CEXs enabled into `MonitorPipeline`) so `--dry-run` integration tests continue replaying `okx`/`gate`/`mexc` fixtures seamlessly.

- [ ] **Step 4: Run pytest on mapping, config, and integration replay tests to verify GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_config_and_networks.py tests/unit/test_tron_and_native_gas_mapping.py tests/unit/test_mapping_builder.py tests/unit/test_models_and_chain_normalizer.py tests/integration/test_end_to_end_pipeline.py tests/integration/test_phase2_multihop_pipeline.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/models/asset.py config/chain_registry.yaml src/arb_monitor/config.py config/settings.example.yaml src/arb_monitor/mapping/chain_normalizer.py src/arb_monitor/mapping/builder.py src/arb_monitor/collectors/security_goplus.py src/arb_monitor/collectors/bridge_lifi.py src/arb_monitor/pipeline.py tests/unit/test_hybrid_dex_config_and_networks.py tests/unit/test_tron_and_native_gas_mapping.py
git commit -m "feat(chains): add Tron support, native gas hub mapping, and Binance-only live CEX topology"
```

---

### Task 2: Collector 4xx Breaker Immunity, Per-Partition Guards, Whitelist Anti-Thrash & Staggered Discovery

**Files:**
- Modify: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_screener.py`, `src/arb_monitor/ops/health.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_collector_partitions_and_whitelist_stability.py`

**Interfaces:**
- Consumes from Task 1: `SchedulerConfig.max_discovery_chains_per_cycle: int`
- Produces in `collectors/base.py`:
  - `CircuitBreaker.reset(self) -> None`
  - `_should_record_breaker_failure(exc: BaseException) -> bool` (`False` for HTTP `400 <= status_code < 500` when `status_code != 429`; `True` otherwise)
  - `AbstractBaseCollector.last_error_was_transport: bool`
  - `AbstractBaseCollector._call_with_partition_guards(self, partition_key: str | None, op_name: str, coro_factory: Callable[[], Awaitable[T]]) -> T | None`
  - `AbstractBaseCollector._get_json(..., partition_key: str | None = None)` and `AbstractBaseCollector._post_json(self, op_name: str, url: str, *, json_body: dict[str, Any], headers: dict[str, str] | None = None, partition_key: str | None = None) -> Any | None`
  - `AbstractBaseCollector.get_open_partitions(self) -> list[str]`
  - `AbstractBaseCollector.reset_breakers(self) -> None` (resets `self.circuit_breaker` and all `_partition_breakers`)

- [ ] **Step 1: Write failing tests in `tests/unit/test_collector_partitions_and_whitelist_stability.py`**

```python
@pytest.mark.asyncio
async def test_http_400_and_404_do_not_trip_circuit_breaker_while_429_and_503_do():
    # 10 consecutive 404s and 400s return None with circuit_breaker.is_open is False
    # 3 consecutive 503s open circuit_breaker; reset_breakers() closes it immediately

@pytest.mark.asyncio
async def test_dexscreener_per_chain_breaker_isolates_failing_chain():
    # Chain eip155:56 returns 503 x3 -> get_open_partitions() == ["dexscreener:eip155:56"]
    # Subsequent call on solana:mainnet still succeeds and returns CoarseQuotes
    # HealthMonitor marks COLLECTOR_CIRCUIT_OPEN:dexscreener:eip155:56 as CRITICAL

@pytest.mark.asyncio
async def test_incremental_sync_remembers_unmapped_cex_bases_without_wiping_whitelist():
    # Seed active _dex_active_whitelist; CEX load_markets returns unmapped UNMAPPED1/USDT across three 5m passes
    # First pass records UNMAPPED1; passes 2 and 3 MUST keep _dex_active_whitelist intact (not None)
    # Introducing genuinely unseen BRANDNEW2/USDT on pass 4 DOES reset _dex_active_whitelist to None once

@pytest.mark.asyncio
async def test_staggered_discovery_rotates_at_most_max_discovery_chains_after_cold_start():
    # Enable 5 chains with max_discovery_chains_per_cycle=2, dex_whitelist_refresh_minutes=30
    # Cold start (t0) discovers all 5 chains; at t0+31m only 2 oldest chains run full reachable discovery while 3 chains poll active whitelist; by t0+33m all 5 chains have refreshed
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_collector_partitions_and_whitelist_stability.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`AttributeError: 'DexScreenerCollector' object has no attribute 'get_open_partitions'`).

- [ ] **Step 3: Implement 4xx breaker filter, partitioned limiters/breakers, `_post_json`, `HealthMonitor` `dexscreener:*` criticality, `_known_cex_spot_bases` memory, and per-chain staggered discovery in `pipeline.py`**

- In `base.py`, set `self.last_error_was_transport = isinstance(exc, (asyncio.TimeoutError, httpx.TransportError, ccxt.NetworkError))` on failure and `False` on success (or HTTP response received).
- In `ops/health.py:119`, treat `name.lower() == "dexscreener" or name.lower().startswith("dexscreener:") or name.lower() in required_lower` as `CRITICAL`.
- In `pipeline.py`, collect `col.get_open_partitions()` (falling back to `[name]` if `cb.is_open` on mocks without `get_open_partitions`) when building `open_breakers`.

- [ ] **Step 4: Run pytest to verify GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_collector_partitions_and_whitelist_stability.py tests/unit/test_collectors_and_storage.py tests/unit/test_whitelist_and_runtime_fixes.py tests/unit/test_ops_health_alerts.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/collectors/base.py src/arb_monitor/collectors/dex_screener.py src/arb_monitor/ops/health.py src/arb_monitor/pipeline.py tests/unit/test_collector_partitions_and_whitelist_stability.py
git commit -m "fix(collectors): isolate per-chain breakers, ignore 4xx domain misses, and stop 5m whitelist thrash"
```

---

### Task 3: Multi-Source Stage 2 Quoting (KyberSwap EVM, TronGrid SunSwap V2, `TIER_B`-Capped AMM Fallback & Concurrent CEX Depth)

**Files:**
- Modify: `src/arb_monitor/models/market.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/collectors/cex_ccxt.py`
- Modify: `src/arb_monitor/engine/edge_cache.py`, `src/arb_monitor/engine/multihop_sim.py`, `src/arb_monitor/engine/scoring.py`, `src/arb_monitor/engine/__init__.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`

**Interfaces:**
- Consumes from Task 1: `tron_base58_to_evm_hex(address: str) -> str | None`, `AggregatorsConfig.enable_kyberswap: bool`, `ThresholdsConfig.amm_fallback_chains: list[str]`, `ThresholdsConfig.amm_fallback_haircut_bps: int`
- Consumes from Task 2: `AbstractBaseCollector._get_json(..., partition_key: str | None = None)`, `AbstractBaseCollector._post_json(op_name: str, url: str, *, json_body: dict[str, Any], headers: dict[str, str] | None = None, partition_key: str | None = None) -> Any | None`, `AbstractBaseCollector.get_open_partitions() -> list[str]`
- Produces in `models/market.py`: `DexQuoteLadder.is_amm_fallback: bool = False`
- Produces in `collectors/dex_quote.py`:
  - `KYBERSWAP_SLUGS = {"eip155:1": "ethereum", "eip155:56": "bsc", "eip155:42161": "arbitrum", "eip155:8453": "base"}`
  - `SUNSWAP_V2_ROUTER = "TKzxdSv2FZKQrEqkKVgp5DcwEXBEKMg2Ax"`, `TRON_WTRX = "TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR"`
  - `DexQuoteCollector.__init__(..., kyberswap_base_url: str = "https://aggregator-api.kyberswap.com", trongrid_base_url: str = "https://api.trongrid.io", enable_kyberswap: bool = False)`
- Produces in `engine/edge_cache.py` (re-exported in `engine/__init__.py`):
  - `build_amm_reserve_fallback_ladder(*, chain_id: str, token_address: str, side: Literal["BUY", "SELL"], anchor_inputs: Sequence[float], spot_rate_out_per_in: float, in_token_usd: float, pool_liquidity_usd: float, estimated_gas_usd: float, haircut_bps: int = 50) -> DexQuoteLadder | None`
- Produces in `engine/scoring.py`:
  - `score_and_classify_candidate(..., used_amm_fallback: bool = False)`

- [ ] **Step 1: Write failing tests in `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`**

```python
@pytest.mark.asyncio
async def test_kyberswap_primary_and_isolated_breaker_fallback_to_lifi():
    # With enable_kyberswap=True on eip155:1, 3 concurrent tiers hit 503 on KyberSwap:
    # get_open_partitions() == ["dex_quote:kyberswap:eip155:1"], AND all 3 tiers still succeed via li.quest fallback!

@pytest.mark.asyncio
async def test_trongrid_sunswap_v2_direct_and_wtrx_two_hop_quote():
    # Mock https://api.trongrid.io/wallet/triggerconstantcontract:
    # Direct [USDT, TOK] reverts/empty, 2-hop [USDT, WTRX, TOK] returns ABI dynamic uint256[] with final out=250_000_000
    # Assert ladder tiers decode exact token amount and gas_cost_usd == pytest.approx(0.50)

def test_amm_reserve_fallback_drains_guard_and_blocks_tier_a_promotion():
    # Pool liquidity $20,000 ($10,000 per side): $100 and $500 tiers succeed with slippage + 50bps haircut;
    # $5,000 tier (50% of $10k reserve) is excluded by >=50% drain guard;
    # Candidate with score > 85, verified wallet, duration=5m, profit > $100 using is_amm_fallback=True
    # MUST get "AMM_RESERVE_ESTIMATE" in risk_profile.execution_risk_flags and classify as "TIER_B_AI_AUDIT_FIRST" (NOT TIER_A)

@pytest.mark.asyncio
async def test_cex_orderbook_and_vol15m_run_concurrently():
    # Both fetch_order_book and fetch_trades sleep 0.15s; total elapsed wall-clock < 0.25s
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_multisource_dex_quotes_and_amm_fallback.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`TypeError: DexQuoteCollector.__init__() got an unexpected keyword argument 'enable_kyberswap'`).

- [ ] **Step 3: Implement multi-source `DexQuoteCollector`, SunSwap V2 ABI codec, `build_amm_reserve_fallback_ladder`, `AMM_RESERVE_ESTIMATE` tier cap, and concurrent `CEXCollector.fetch_raw_orderbook_and_vol15m`**

- ABI encoding for `getAmountsOut(uint256,address[])`:
  - `parameter = f"{from_amount_raw:064x}{64:064x}{len(path_hex):064x}" + "".join(h.rjust(64, "0") for h in path_hex)` where each `h` is the 40-char output of `tron_base58_to_evm_hex(addr)`.
  - Decode `constant_result[0]`: require `result.result is True` and `len(hex_res) >= 128`; `arr_len = int(hex_res[64:128], 16)`; require `arr_len >= 2` and `len(hex_res) >= (2 + arr_len) * 64`; `out_raw = int(hex_res[(1 + arr_len) * 64 : (2 + arr_len) * 64], 16)`.
- Constant-product fallback formula in `build_amm_reserve_fallback_ladder`:
  - `reserve_in_usd = 0.5 * pool_liquidity_usd`; for `amt_in > 0`, `dx_usd = amt_in * in_token_usd`; skip tier if `dx_usd >= 0.5 * reserve_in_usd`; `impact = reserve_in_usd / (reserve_in_usd + dx_usd)`; `out = amt_in * spot_rate_out_per_in * impact * (1.0 - haircut_bps / 10_000.0)`.
- Wire `enable_kyberswap=settings.aggregators.enable_kyberswap` in `MonitorPipeline.from_settings()`, synthesize fallback ladders in `MonitorPipeline._prefetch_edge_cache()` when `res is None and leg.chain_id in set(thresholds.amm_fallback_chains) and (leg.pool_liquidity_usd or 0.0) >= thresholds.min_dex_liquidity_usd`, and pass `used_amm_fallback` into `score_and_classify_candidate()`.

- [ ] **Step 4: Run pytest to verify GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_multisource_dex_quotes_and_amm_fallback.py tests/unit/test_collectors_and_storage.py tests/unit/test_cycle_stability_and_scoring.py tests/unit/test_multihop_graph_and_sim.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/models/market.py src/arb_monitor/collectors/dex_quote.py src/arb_monitor/collectors/cex_ccxt.py src/arb_monitor/engine/edge_cache.py src/arb_monitor/engine/multihop_sim.py src/arb_monitor/engine/scoring.py src/arb_monitor/engine/__init__.py src/arb_monitor/pipeline.py tests/unit/test_multisource_dex_quotes_and_amm_fallback.py
git commit -m "feat(stage2): add KyberSwap EVM, TronGrid SunSwap V2, TIER_B-capped AMM fallback, and concurrent CEX depth"
```

---

### Task 4: `O(1)` Indexed & Branch-and-Bound Multi-Hop Path Graph + Thread Offload

**Files:**
- Modify: `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_path_graph_scaling_and_equivalence.py`

**Interfaces:**
- Consumes from Task 1: `SchedulerConfig.graph_thread_offload_min_quotes: int`
- Preserves exact signature of `discover_multihop_paths(...) -> list[CandidatePath]` in `engine/path_graph.py`.
- Adds internal `discover_multihop_paths(..., _enable_branch_and_bound: bool = True)` keyword (default `True`) so unit tests can assert 100% path-set equivalence between `_enable_branch_and_bound=True` and `_enable_branch_and_bound=False` on identical graphs.

- [ ] **Step 1: Write failing benchmark & equivalence tests in `tests/unit/test_path_graph_scaling_and_equivalence.py`**

```python
def test_branch_and_bound_matches_unpruned_across_triangular_samechain_and_crosschain():
    # Build mixed graph covering: (a) intra-Binance triangular USDT->TOK1->BNB->USDT,
    # (b) same-chain Raydium->Orca DEX-DEX, (c) 4-hop Binance->SOL->DEX->Bridge->Tron->USDT,
    # (d) 80 noisy unprofitable multi-chain tokens
    pruned = discover_multihop_paths(..., max_paths=50, _enable_branch_and_bound=True)
    unpruned = discover_multihop_paths(..., max_paths=50, _enable_branch_and_bound=False)
    assert [p.path_signature for p in pruned] == [p.path_signature for p in unpruned]

def test_7chain_3500_quotes_15000_mappings_completes_under_one_second():
    # Generate deterministic synthetic 7-chain universe: 15,000 mappings, 3,500 CoarseQuotes, max_transform_hops=4, max_total_legs=6
    t0 = time.perf_counter()
    paths = discover_multihop_paths(...)
    elapsed = time.perf_counter() - t0
    assert elapsed < 1.0  # Was > 90s–267s before O(1) indexing + branch-and-bound
    assert len(paths) >= 1
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_path_graph_scaling_and_equivalence.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`TypeError: unexpected keyword argument '_enable_branch_and_bound'` / timeout > 1.0s).

- [ ] **Step 3: Implement `O(1)` mapping indexes, best-pool per-DEX deduplication, `< 2` channel leaf pre-pruning, branch-and-bound DFS, and `asyncio.to_thread` offload**

- Add `"USDD"` to `_USD_ANCHOR_SYMBOLS`.
- Pre-build `contract_by_cid_chain: dict[tuple[str, str], tuple[str, int]]` once in `discover_multihop_paths()` and cache `(_cex_map_index, _dex_map_index)` on `MonitorPipeline` keyed by `(id(self.mappings), len(self.mappings))`.
- Deduplicate DEX quotes in `_dedup_quotes()` by `(q.canonical_id, "DEX", q.venue_name, q.chain_id or "")` (highest `liquidity_usd`).
- Pre-prune non-hub `canonical_id`s with `< 2` distinct trade/transfer channels (counting distinct deduplicated CEX pairs, distinct `(venue_name, chain_id)` DEX quotes, verified `(venue_name, chain_id)` CEX transfer mappings, and `>= 2` chain DEX deployments).
- In `_dfs(...)`:
  1. Mutate `non_hub_targets` in place (`added_cid` push/pop).
  2. Always prune when `new_hop_count == max_transform_hops and edge.dst != _ANCHOR_NODE`.
  3. When `_enable_branch_and_bound` is `True`: maintain `running_amt` from `ref_capital_usd = 500.0` (`amt * edge.coarse_rate` on transforms/bridges, `max(0.0, amt - edge.fixed_fee_tokens)` on withdraws; return early if `running_amt <= 0`). Precompute `max_any_exit_usd_per_token[cid]` (maximum `edge.coarse_rate` across all edges `(loc, cid) -> _ANCHOR_NODE` for that `cid`) and `usd_gain_ratio` (`edge.coarse_rate * ref_usd[dst] / ref_usd[src]`, where `ref_usd` is keyed strictly by `canonical_id` — `ref_usd_by_cid[cid]`, with `_ANCHOR_NODE = 1.0` — so zero-hop `ONCHAIN_WITHDRAW` / `ONCHAIN_DEPOSIT` edges always have `usd_gain_ratio == 1.0`) plus `max_tx_gain = max(1.0, max(e.usd_gain_ratio for transform/bridge edges))`. At `new_hop_count == max_transform_hops - 1` (`edge.dst != _ANCHOR_NODE`), prune if `running_amt * max_any_exit_usd_per_token.get(next_cid, 0.0) < 500.0 * (1.0 + min_coarse_net_spread_pct) - 1e-6`. For `rem_hops = max_transform_hops - new_hop_count >= 2`, prune if `(running_amt * ref_usd_by_cid[next_cid]) * (max_tx_gain ** rem_hops) < 500.0 * (1.0 + min_coarse_net_spread_pct) * 0.98`.
- In `MonitorPipeline.run_cycle()`, offload `discover_multihop_paths` via `await asyncio.to_thread(...)` when `len(coarse_quotes) >= self.settings.scheduler.graph_thread_offload_min_quotes`.

- [ ] **Step 4: Run pytest to verify GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_path_graph_scaling_and_equivalence.py tests/unit/test_multihop_graph_and_sim.py tests/unit/test_hybrid_dex_collector_and_graph.py tests/unit/test_stage1_quota_and_reject_attribution.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: PASS (with the 3,500-quote / 15,000-mapping test finishing well under `1.0s`).

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/engine/path_graph.py src/arb_monitor/pipeline.py tests/unit/test_path_graph_scaling_and_equivalence.py
git commit -m "perf(graph): add O(1) mapping indexes, branch-and-bound DFS pruning, and thread offload"
```

---

### Task 5: Single-Pass Batched DuckDB Route Stability (`query_route_stability_batch`)

**Files:**
- Modify: `src/arb_monitor/storage/repository.py`, `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_duckdb_batch_stability.py`

**Interfaces:**
- Consumes: Existing `DuckDBRepository._open_table_connection(...)` and `compute_stability_metrics(...)`
- Produces in `storage/repository.py`:
  - `DuckDBRepository.query_route_stability_batch(self, routes: Sequence[tuple[str, str, str, float]], now_ts: datetime, *, coarse_threshold_pct: float = 0.15, max_cycle_gap_s: float = 300.0) -> dict[tuple[str, str, str], StabilityMetrics]`

- [ ] **Step 1: Write failing tests in `tests/unit/test_duckdb_batch_stability.py`**

```python
@pytest.mark.asyncio
async def test_query_route_stability_batch_opens_one_connection_and_matches_single_queries(tmp_path: Path, monkeypatch):
    # Seed flushed Parquet + buffered coarse_quotes for 4 routes (persistent, decaying, gapped, missing)
    # Spy on DuckDBRepository._open_table_connection call count
    batch_res = repo.query_route_stability_batch(routes, now_ts=NOW, coarse_threshold_pct=0.15, max_cycle_gap_s=300.0)
    assert open_calls == 1
    for cid, buy_v, sell_v, opt_usd in routes:
        single = repo.query_route_stability(cid, buy_v, sell_v, NOW, opt_usd, coarse_threshold_pct=0.15, max_cycle_gap_s=300.0)
        assert batch_res[(cid, buy_v, sell_v)] == single
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_duckdb_batch_stability.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`AttributeError: 'DuckDBRepository' object has no attribute 'query_route_stability_batch'`).

- [ ] **Step 3: Implement `query_route_stability_batch` in `storage/repository.py` and wire into `MonitorPipeline.run_cycle()`**

- Handle empty `routes` immediately returning `{}`.
- Query `observed_buckets` once, minute-bucketed `(canonical_id, venue_key, bucket_ts, eff_buy, eff_sell)` once for `canonical_id IN (...) AND venue_key IN (...)` over `[now_utc - 60m, now_utc]`, and `latest_vol_15m` once over `[now_utc - 15m, now_utc]`; assemble per-route `spread_series` in Python where both `buy_venue` and `sell_venue` share `bucket_ts` and `eff_buy > 0`, then invoke `compute_stability_metrics(...)`.
- In `MonitorPipeline.run_cycle()`, pre-simulate all `candidate_paths` first, batch-query stability for all `(target_canonical_id, buy_vkey, sell_vkey, capacity.optimal_size_usd)` in one call, and consume the resulting `StabilityMetrics` map in the scoring loop.

- [ ] **Step 4: Run pytest to verify GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_duckdb_batch_stability.py tests/unit/test_collectors_and_storage.py tests/unit/test_duckdb_partition_pruning_and_compaction.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/storage/repository.py src/arb_monitor/pipeline.py tests/unit/test_duckdb_batch_stability.py
git commit -m "perf(storage): batch Stage 2 DuckDB route stability into one connection per cycle"
```

---

### Task 6: Network Connectivity Guard Auto-Pause, `120s` Latency Gate & Documentation Sync

**Files:**
- Create: `src/arb_monitor/ops/connectivity.py`
- Modify: `src/arb_monitor/ops/__init__.py`, `src/arb_monitor/pipeline.py`, `src/arb_monitor/diagnostics/report.py`
- Modify: `README.md`, `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`
- Modify Test: `tests/unit/test_m1_diagnostics_cli.py`
- Create Test: `tests/unit/test_connectivity_guard_and_pause.py`

**Interfaces:**
- Consumes from Task 1: `OpsHealthConfig.network_probe_urls`, `offline_backoff_initial_s`, `offline_backoff_max_s`, `offline_min_failing_sources`
- Consumes from Task 2: `AbstractBaseCollector.last_error_was_transport: bool`, `AbstractBaseCollector.reset_breakers() -> None`
- Produces in `ops/connectivity.py` (exported in `ops/__init__.py`):
  - `is_global_network_outage(*, total_quotes: int, transport_failed_sources: Sequence[str], min_failing_sources: int = 2) -> bool`
  - `class ConnectivityGuard`:
    - `__init__(self, config: OpsHealthConfig, *, proxy: str | None = None, probe_fn: Callable[[str], Awaitable[bool]] | None = None, sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep)`
    - `async def wait_until_online(self, *, stop_deadline_mono: float | None = None) -> float`
- Produces in `pipeline.py`:
  - `CycleSummary.offline_paused: bool = False`
  - `MonitorPipeline.reset_all_breakers(self) -> None` (invokes `reset_breakers()` across `cex_collectors`, `dex_screener`, `dex_quote`, `bridge_collector`, and `goplus_collector`)
- Produces in `diagnostics/report.py`:
  - `MAX_REGULAR_CYCLE_P95_S = 120.0`

- [ ] **Step 1: Write failing tests in `tests/unit/test_m1_diagnostics_cli.py` and `tests/unit/test_connectivity_guard_and_pause.py`**

```python
# In tests/unit/test_m1_diagnostics_cli.py:
assert report.regular_p95_limit_s == pytest.approx(120.0)

# In tests/unit/test_connectivity_guard_and_pause.py:
def test_is_global_network_outage_distinguishes_dex_only_outage_from_full_disconnect():
    assert is_global_network_outage(total_quotes=120, transport_failed_sources=["dexscreener", "hyperliquid"]) is False
    assert is_global_network_outage(total_quotes=0, transport_failed_sources=["dexscreener"]) is False
    assert is_global_network_outage(total_quotes=0, transport_failed_sources=["binance", "dexscreener"]) is True

@pytest.mark.asyncio
async def test_pipeline_offline_disconnect_pauses_without_recording_error_telemetry_and_resumes(tmp_path: Path):
    # Cycle 1: online -> writes 1 telemetry row with collector_error_count == 0
    # Attempt 2: both binance and dexscreener fail with httpx.ConnectError -> total_quotes == 0:
    #   - CycleSummary.offline_paused is True
    #   - ConnectivityGuard.wait_until_online probes twice (False, then True) with backoff
    #   - Collector breakers are reset (not stuck open!)
    # Cycle 2 (post-reconnect): online -> writes 2nd telemetry row with collector_error_count == 0
    # Total flushed cycle_telemetry rows == 2, error_cycles == 0 (0.0% error ratio!)
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_m1_diagnostics_cli.py tests/unit/test_connectivity_guard_and_pause.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
```
Expected: FAIL (`ModuleNotFoundError: No module named 'arb_monitor.ops.connectivity'` and `45.0 != 120.0`).

- [ ] **Step 3: Implement `ConnectivityGuard`, wire offline pause/resume into `MonitorPipeline`, update `MAX_REGULAR_CYCLE_P95_S = 120.0`, and sync `README.md` + roadmap docs**

- In `_collect_stage1_quotes()`, record source labels whose collector raised transport exceptions or set `last_error_was_transport is True` into `self._last_transport_failed_sources: list[str]`.
- In `run_cycle()`, when `self._mapping_fetcher is None` (or `self._enable_connectivity_guard_in_tests` is `True`) and `is_global_network_outage(total_quotes=len(raw_coarse_quotes), transport_failed_sources=self._last_transport_failed_sources, min_failing_sources=self.settings.ops.offline_min_failing_sources)`:
  - Call `self.reset_all_breakers()`, log `network_offline_pause_entered`, skip all `self.sink.enqueue_*` and `write_handoff_snapshot`, decrement `self._cycle_count -= 1`, and return `CycleSummary(ts=ts, coarse_quotes_count=0, raw_candidates_count=0, verified_records_count=0, ai_calls_count=0, alerts_dispatched=0, offline_paused=True)`.
- In `run_loop()`, when `summary.offline_paused`: if `max_cycles == 1 and len(summaries) == 0` (single-shot `--once`), append and break; otherwise call `await self.connectivity_guard.wait_until_online(stop_deadline_mono=deadline)`, call `self.reset_all_breakers()`, log `network_connectivity_restored`, and `continue` without sleeping `poll_interval_s`.
- Update `README.md` and `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md` to reflect Binance-only `CEX` + 3 `HYBRID_DEX`s, 7 active chains including `ETH` & `Tron`, `120s` regular-cycle p95 gate, KyberSwap + SunSwap V2 quoting, and automatic network-disconnect pause/recovery.

- [ ] **Step 4: Run full test suite & CLI smoke checks to verify 100% GREEN**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
$env:PYTHONPATH="E:/arbitrage/src"; $env:ARB_MONITOR_CEX_BINANCE_API_KEY="ro_smoke_key"; $env:ARB_MONITOR_CEX_BINANCE_API_SECRET="ro_smoke_secret"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json --strict --required-venues binance
$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --data-dir .tmp-pytest/plan_smoke
```
Expected: Full pytest suite passes with `0 failed, 0 skipped`; preflight exits `0`; offline multihop dry-run exits `0`.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/ops/connectivity.py src/arb_monitor/ops/__init__.py src/arb_monitor/pipeline.py src/arb_monitor/diagnostics/report.py README.md docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md tests/unit/test_m1_diagnostics_cli.py tests/unit/test_connectivity_guard_and_pause.py
git commit -m "feat(ops): add network-disconnect auto-pause guard, align regular p95 gate to 120s, and sync docs"
```
