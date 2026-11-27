# Hybrid Orderbook DEX Integration & Cross-Chain Hubs (Hyperliquid, Aster, Backpack) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes Tasks 1–6 via TDD in `conda alpha311`; a fresh acceptance conversation performs independent code review and final verification.

**Goal:** Integrate **Hyperliquid**, **Aster**, and **Backpack** as keyless, read-only `HYBRID_DEX` spot trading venues and cross-chain conversion hubs inside `arb_monitor`'s multi-hop graph, while unlocking cross-chain `ONCHAIN_DEPOSIT(c1) -> ONCHAIN_WITHDRAW(c2)` pass-through across both Hybrid DEXs and traditional CEXs without breaking existing Parquet schemas or M1 exit gate integrity.

**Architecture:** Reuses the battle-tested CCXT `CEXCollector`, L2 orderbook simulator, `Stage2EdgeCache`, and `path_graph.py` transfer/spot edges by adding a backward-compatible `venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"` and `requires_auth: bool = True` to `CEXVenueConfig`. Adds a pure contract-verified network enrichment module (`mapping/hybrid_dex_networks.py`), public `fetch_ohlcv("15m")` fallback for venues whose CCXT `fetch_trades` requires auth, cross-chain pass-through DFS relaxation (`prev.chain_id != edge.chain_id`), `hourly_withdraw_cap_usd` ladder clamping, and `venue_class`-aware preflight and M1 exit-gate reporting.

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `ccxt 4.5.53`, `pydantic 2.11`, `pydantic-settings`, `polars 1.36`, `pyarrow 17.0`, `duckdb 2.0`, `rich`, `structlog`, `pytest`, `pytest-asyncio` (all pre-installed in `alpha311` — zero `pip install`).

**Spec:** [docs/superpowers/specs/2026-11-27-arb-monitor-hybrid-dex-crosschain-design.md](../specs/2026-11-27-arb-monitor-hybrid-dex-crosschain-design.md)

## Global Constraints

- **Observation-Only Invariant**: Zero private keys, zero agent wallet signing, zero write/trade/withdraw calls. Hyperliquid, Aster, and Backpack run strictly keyless (`requires_auth=False`).
- **Zero Secret Leakage**: Never log, print, serialize, or inject credentials into keyless `HYBRID_DEX` venues.
- **Zero Parquet Schema Breakage**: Existing Parquet schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`, `asset_mapping.parquet`) and `Literal["CEX", "DEX"]` fields remain unchanged.
- **No Ticker-Only Joins**: Hybrid DEX assets MUST have a contract-verified address (`evmContract`, `contractAddress`, `baseAssetAddress`, `chain_registry` canonical hub contract, or curated `HYPERLIQUID_UNIT_BRIDGE_ASSETS` contract); `HYBRID_DEX` venues MUST NOT use CoinGecko Step 2 fallback.
- **Repository & Environment Isolation**:
  - Working repository root: `E:/arbitrage` (NEVER modify files or run `git` outside `E:/arbitrage`).
  - Python interpreter: `C:/Users/Administrator/miniconda3/envs/alpha311/python.exe` (NEVER run `pip install`).
  - Standard pytest command from `E:/arbitrage`:
    ```powershell
    $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
    ```
- **Canonical Constants**:
  - HyperEVM CAIP-2 ID: `"eip155:999"` (`dexscreener_id: "hyperevm"`, `geckoterminal_id: "hyperevm"`, `goplus_chain_id: "999"`, `lifi_chain_id: 999`, `estimated_withdraw_s: 5`, `estimated_deposit_s: 5`, `estimated_swap_s: 3`).
  - Aster supported deposit/withdraw chains: `("eip155:56", "eip155:42161", "eip155:1", "solana:mainnet")`, default `hourly_withdraw_cap_usd = 100000.0`, synthesized `wallet_status_verified = False`.
  - Hyperliquid Arbitrum USDC bridge: `chain_id="eip155:42161"`, `withdraw_fee=1.0`, `min_withdraw=5.0`, `wallet_status_verified=True`.
  - Default per-venue transfer timings: `hyperliquid` `(90, 60)` and `("hyperliquid", "eip155:999")` `(5, 5)`; `aster` `(120, 60)`; `backpack` `(60, 45)`.

## Review Focus

1. **Aster Keyless Guard & Zero Credential Injection** — Even when `ARB_MONITOR_CEX_ASTER_API_KEY="leaked-key"` is present in environment variables, `hydrate_cex_credentials_from_env` MUST leave `aster.api_key is None` (because `requires_auth=False`) and `CEXCollector._build_ccxt_client` MUST NOT pass `apiKey`/`secret`/`password` to CCXT (pinned in Tasks 1 & 3).
2. **Hyperliquid Keyless Stage 2 Turnover Without Circuit-Breaker Trip** — When `fetch_trades` raises `ccxt.ArgumentsRequired` (as `ccxt 4.5.53` does for keyless Hyperliquid), `CEXCollector.fetch_raw_orderbook_and_vol15m` MUST NOT record a circuit-breaker failure, MUST fall back to `fetch_ohlcv(symbol, "15m", limit=2)`, and if OHLCV also returns empty, `pipeline.py` MUST preserve Stage 1's `CoarseQuote.vol_15m_usd` instead of overwriting `sell_vol_15m` with `0.0` (pinned in Tasks 3 & 4).
3. **No Ticker-Only Joins & No CoinGecko Phantom Chains** — Unknown Hyperliquid Unit tokens or Aster spot tokens without verified contracts MUST produce zero `VenueAssetMapping` rows; `HYBRID_DEX` venues MUST skip CoinGecko Step 2 fallback even when `eip155:999` is disabled in `enabled_chains` (pinned in Tasks 2 & 4).
4. **Cross-Chain Pass-Through (`c1 != c2`) vs. Same-Chain Round-Trip Pruning** — `discover_multihop_paths` MUST discover `DEX(Solana) -> ONCHAIN_DEPOSIT(aster/backpack/binance) -> ONCHAIN_WITHDRAW(aster/backpack/binance, BSC) -> DEX(BSC)` while STILL pruning same-chain `ONCHAIN_DEPOSIT(Solana) -> ONCHAIN_WITHDRAW(Solana)` (pinned in Task 4).
5. **Aster Conservative Verification & `hourly_withdraw_cap_usd` Hard Cap** — Aster synthesized transfer edges carry `wallet_status_verified=False` (preventing auto-promotion to `TIER_A_TRIAL_EXEC`), and withdrawing through a venue with `hourly_withdraw_cap_usd=1000.0` MUST clamp `optimal_capital_usd <= 1000.0`, annotate `guard_note` with `hourly_withdraw_cap_usd=1000`, and add `"VENUE_HOURLY_WITHDRAW_CAP"` to `risk_profile.execution_risk_flags` (pinned in Tasks 2 & 4).
6. **M1 Exit Gate Non-Inflation** — When `generate_shadow_run_report` sees 3 `HYBRID_DEX` venues at 100% verified and 0 traditional `CEX` venues verified, `wallet_coverage_ok` MUST be `False` and `exit_gate.passed` MUST be `False` (pinned in Task 5).

---

## File Structure

- **Modify**: `src/arb_monitor/config.py`, `config/settings.example.yaml`, `config/chain_registry.yaml`
- **Modify**: `src/arb_monitor/mapping/sources.py`, `src/arb_monitor/mapping/builder.py`, `src/arb_monitor/mapping/__init__.py`
- **Create**: `src/arb_monitor/mapping/hybrid_dex_networks.py`
- **Modify**: `src/arb_monitor/collectors/cex_ccxt.py`
- **Modify**: `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/pipeline.py`
- **Modify**: `src/arb_monitor/diagnostics/preflight.py`, `src/arb_monitor/diagnostics/report.py`
- **Modify**: `README.md`
- **Modify Test**: `tests/unit/test_models_and_chain_normalizer.py` (update legacy 4-CEX assertion to filter by `venue_class == "CEX"` + assert 3 `HYBRID_DEX` venues)
- **Create Tests**:
  - `tests/unit/test_hybrid_dex_config_and_networks.py`
  - `tests/unit/test_hybrid_dex_collector_and_graph.py`
  - `tests/unit/test_hybrid_dex_diagnostics.py`

---

### Task 1: Hybrid DEX Config Schema, Keyless Env Guard & HyperEVM Registry

**Files:**
- Modify: `src/arb_monitor/config.py:13-28,207-226`
- Modify: `config/settings.example.yaml:1-39`
- Modify: `config/chain_registry.yaml`
- Modify Test: `tests/unit/test_models_and_chain_normalizer.py:273-295`
- Create Test: `tests/unit/test_hybrid_dex_config_and_networks.py`

**Interfaces:**
- Produces in `config.py`:
  - `CEXVenueConfig.venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"`
  - `CEXVenueConfig.requires_auth: bool = True`
  - `CEXVenueConfig.default_deposit_s: int | None = None`
  - `CEXVenueConfig.default_withdraw_s: int | None = None`
  - `CEXVenueConfig.hourly_withdraw_cap_usd: float | None = None`
  - `hydrate_cex_credentials_from_env(...)` skips env injection whenever `cex.requires_auth is False`.
- Produces in `config/chain_registry.yaml`:
  - `"eip155:999"` (`HyperEVM`, aliases including `HYPEREVM`, `HYPERLIQUID`, `HYPERLIQUID-EVM`, `quote_token` USDC, `hub_tokens` USDC / HYPE / WHYPE).

- [ ] **Step 1: Write failing tests in `tests/unit/test_hybrid_dex_config_and_networks.py` and update `tests/unit/test_models_and_chain_normalizer.py`**

In `tests/unit/test_hybrid_dex_config_and_networks.py`, pin:
1. `AppSettings.from_yaml(Path("config/settings.example.yaml"))` loads 4 `venue_class == "CEX"` (`binance`, `okx`, `gate`, `mexc`) and 3 `venue_class == "HYBRID_DEX"` (`hyperliquid`, `aster`, `backpack`), all `enabled=True`, `requires_auth=False`, `coingecko_exchange_id is None`; `aster.hourly_withdraw_cap_usd == pytest.approx(100000.0)`; `hyperliquid.default_deposit_s == 60`, `default_withdraw_s == 90`.
2. With `monkeypatch.setenv("ARB_MONITOR_CEX_ASTER_API_KEY", "leaked-key")` and `monkeypatch.setenv("ARB_MONITOR_CEX_BINANCE_API_KEY", "ro-bin-key")`, `AppSettings.from_yaml(...)` hydrates `binance.api_key == "ro-bin-key"` and leaves `aster.api_key is None` (Review Focus #1).
3. `ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))` normalizes `"HyperEVM"`, `"HYPERLIQUID"`, and `"eip155:999"` to `"eip155:999"` with `lifi_chain_id == 999`, `dexscreener_id == "hyperevm"`, `estimated_withdraw_s == 5`, `estimated_deposit_s == 5`.

In `tests/unit/test_models_and_chain_normalizer.py:273-277`, update the assertion so it checks `[c.id for c in settings.cexs if c.enabled and c.venue_class == "CEX"] == ["binance", "okx", "gate", "mexc"]` and `[c.id for c in settings.cexs if c.enabled and c.venue_class == "HYBRID_DEX"] == ["hyperliquid", "aster", "backpack"]`.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_config_and_networks.py tests/unit/test_models_and_chain_normalizer.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL (`AttributeError` / missing `venue_class` & `eip155:999`).

- [ ] **Step 3: Implement `CEXVenueConfig` extensions, keyless guard in `hydrate_cex_credentials_from_env`, `config/settings.example.yaml` Hybrid DEX entries, and `eip155:999` in `config/chain_registry.yaml`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_config_and_networks.py tests/unit/test_models_and_chain_normalizer.py tests/unit/test_m1_credentials_and_noise_filter.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add config/chain_registry.yaml config/settings.example.yaml src/arb_monitor/config.py tests/unit/test_models_and_chain_normalizer.py tests/unit/test_hybrid_dex_config_and_networks.py
git commit -m "feat(hybrid-dex): add HYBRID_DEX config schema, keyless env guard, and HyperEVM registry"
```

---

### Task 2: Contract-Verified Hybrid DEX Network Enrichment & `wallet_status_verified` Propagation

**Files:**
- Modify: `src/arb_monitor/mapping/sources.py:23-37`
- Modify: `src/arb_monitor/mapping/builder.py:170-195`
- Create: `src/arb_monitor/mapping/hybrid_dex_networks.py`
- Modify: `src/arb_monitor/mapping/__init__.py`
- Modify Test: `tests/unit/test_hybrid_dex_config_and_networks.py`

**Interfaces:**
- Consumes: `ChainRegistry`, `RawCEXCurrencyNetwork`, `RawCoinGeckoCoin`, `RawLifiToken`, `normalize_contract_address`.
- Produces in `mapping/sources.py`:
  - `RawCEXCurrencyNetwork.wallet_status_verified: bool = True`
- Produces in `mapping/hybrid_dex_networks.py`:
  - `ASTER_SUPPORTED_CHAINS: tuple[str, ...] = ("eip155:56", "eip155:42161", "eip155:1", "solana:mainnet")`
  - `HYPERLIQUID_UNIT_BRIDGE_ASSETS: dict[str, dict[str, Any]]` (contract-verified Unit Protocol bridge entries for `USOL`, `UETH`, `UFART`, `UPUMP` with `chain_id`, `contract_address`, `decimals`, `withdraw_fee`, `min_withdraw`)
  - `enrich_hybrid_dex_networks(venue_id: str, ccxt_id: str, currencies_payload: dict[str, Any] | None, markets_payload: dict[str, Any] | None, chain_registry: ChainRegistry, *, cg_coins: Sequence[RawCoinGeckoCoin] = (), lifi_tokens: Sequence[RawLifiToken] = ()) -> list[RawCEXCurrencyNetwork]`

- [ ] **Step 1: Add failing unit tests to `tests/unit/test_hybrid_dex_config_and_networks.py`**

Pin 5 behaviors:
1. **Hyperliquid `spotMeta` enrichment**:
   - Token with `evmContract={"address": "0x5555...5555", "evm_extra_wei_decimals": 10}` and `weiDecimals=8` emits `RawCEXCurrencyNetwork(chain_id="eip155:999", decimals=18, withdraw_fee=0.0, wallet_status_verified=True)`.
   - `USDC` emits `RawCEXCurrencyNetwork(chain_id="eip155:42161", withdraw_fee=1.0, min_withdraw=5.0, wallet_status_verified=True)`.
   - Unit token `USOL` (`fullName="Unit Solana"`) with CCXT market `{"baseName": "USOL", "base": "SOL", "quote": "USDC", "spot": True}` emits `currency_code="SOL"`, `chain_id="solana:mainnet"`, `contract_address="So11111111111111111111111111111111111111112"`, `wallet_status_verified=True`.
   - Unknown Unit token `UUNKNOWN` (`fullName="Unit Unknown"`, not in `HYPERLIQUID_UNIT_BRIDGE_ASSETS` and no `evmContract`) emits **0** records (Review Focus #3).
2. **Aster Spot V3 enrichment**:
   - Spot market with `info.baseAssetAddress` matching a verified `RawLifiToken` on `eip155:56` emits `RawCEXCurrencyNetwork(venue_name="aster", chain_id="eip155:56", contract_address=..., wallet_status_verified=False)`.
   - Spot market without `baseAssetAddress` and not a canonical hub emits **0** records (no ticker-only join — Review Focus #3).
   - Active hub symbols (`SOL`, `BNB`, `ETH`, `USDT`, `USDC`) emit verified `chain_registry` hub contracts across `ASTER_SUPPORTED_CHAINS` with **`wallet_status_verified=False`** (Review Focus #5).
3. **Backpack**: `enrich_hybrid_dex_networks("backpack", "backpack", ...)` returns `[]`, while `parse_ccxt_currencies("backpack", backpack_payload, chain_registry)` extracts Solana/Arbitrum networks with `wallet_status_verified=True`.
4. **`AssetMappingBuilder` propagation**: `builder.build_mappings(cex_networks=[aster_net_unverified, hl_net_verified], ...)` preserves `wallet_status_verified=False` on the Aster `VenueAssetMapping` and `wallet_status_verified=True` on the Hyperliquid `VenueAssetMapping`.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_config_and_networks.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL (`ModuleNotFoundError: No module named 'arb_monitor.mapping.hybrid_dex_networks'`)

- [ ] **Step 3: Implement `RawCEXCurrencyNetwork.wallet_status_verified`, `AssetMappingBuilder` propagation, `mapping/hybrid_dex_networks.py`, and export in `mapping/__init__.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_config_and_networks.py tests/unit/test_asset_mapping_and_storage.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/mapping/ tests/unit/test_hybrid_dex_config_and_networks.py
git commit -m "feat(hybrid-dex): add contract-verified Hyperliquid and Aster multi-chain network enrichment"
```

---

### Task 3: Keyless CCXT Collector Spot-Mode & Public 15m Turnover Guards

**Files:**
- Modify: `src/arb_monitor/collectors/cex_ccxt.py:100-132,162-256,275-380`
- Create Test: `tests/unit/test_hybrid_dex_collector_and_graph.py`

**Interfaces:**
- Consumes: `CEXVenueConfig.venue_class`, `CEXVenueConfig.requires_auth`, `enrich_hybrid_dex_networks`.
- Produces in `collectors/cex_ccxt.py`:
  - `CEXCollector._build_ccxt_client(cfg)` omits `apiKey`/`secret`/`password` whenever `cfg.requires_auth is False`.
  - `CEXCollector.fetch_coarse_quotes(...)` passes `params={"type": "spot"}` for `cfg.ccxt_id in ("hyperliquid", "aster")` (with `TypeError` fallback to zero-arg `fetch_tickers()`).
  - `CEXCollector.last_vol15m_verified: dict[str, bool]` (tracks per-symbol whether Stage 2 returned a live trade/OHLCV turnover sample vs. unavailable fallback).
  - `CEXCollector._fetch_vol15m_usd_guarded(symbol: str, quote_usd_rate: float, cutoff_ms: int) -> float | None`: uses `fetch_ohlcv(symbol, "15m", limit=2)` directly for `cfg.ccxt_id == "hyperliquid"`, and falls back to `fetch_ohlcv(symbol, "15m", limit=2)` without tripping the circuit breaker if `fetch_trades` raises `(ccxt.ArgumentsRequired, ccxt.AuthenticationError, ccxt.NotSupported)`.
  - `CEXCollector._maybe_refresh_wallet_status()` enriches `_wallet_cache` / `_wallet_network_states` via `enrich_hybrid_dex_networks` when `cfg.ccxt_id in ("hyperliquid", "aster")` returns `networks: None`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_hybrid_dex_collector_and_graph.py`**

Pin 4 behaviors:
1. **Keyless client construction**: `CEXCollector._build_ccxt_client(CEXVenueConfig(id="aster", ccxt_id="aster", venue_class="HYBRID_DEX", requires_auth=False, api_key="should-ignore", api_secret="should-ignore"))` produces a CCXT `aster` client whose `apiKey` and `secret` are empty/falsy (Review Focus #1).
2. **Spot-only `fetch_tickers` params**: On a stub exchange for `hyperliquid` / `aster` recording `params` passed to `fetch_tickers(params=...)`, `fetch_coarse_quotes` sends `params={"type": "spot"}`.
3. **Hyperliquid `fetch_trades` `ArgumentsRequired` guard + `fetch_ohlcv` fallback**:
   - Stub Hyperliquid exchange whose `fetch_trades` raises `ccxt.ArgumentsRequired("private")` and whose `fetch_ohlcv("SOL/USDC", "15m", limit=2)` returns candles `[[ts_ms, 100.0, 102.0, 99.0, 101.0, 50.0]]` computes `vol_15m_usd == pytest.approx(5050.0)`, sets `collector.last_vol15m_verified["SOL/USDC"] is True`, and keeps `collector.circuit_breaker.state == "CLOSED"` after 5 consecutive calls (Review Focus #2).
   - When both `fetch_trades` and `fetch_ohlcv` fail with `NotSupported`/`ArgumentsRequired`, returns `vol_15m_usd == 0.0`, sets `collector.last_vol15m_verified["SOL/USDC"] is False`, and keeps `circuit_breaker.state == "CLOSED"`.
4. **Hybrid DEX wallet status refresh**: When Hyperliquid's `fetch_currencies` returns `spotMeta` (`networks: None`), `_maybe_refresh_wallet_status()` populates `_wallet_network_states` with `("USDC", "eip155:42161")` (`withdraw_fee_tokens == 1.0`, `verified == True`).

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_collector_and_graph.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement the collector guards in `src/arb_monitor/collectors/cex_ccxt.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_collector_and_graph.py tests/unit/test_cex_collector.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/collectors/cex_ccxt.py tests/unit/test_hybrid_dex_collector_and_graph.py
git commit -m "feat(hybrid-dex): add keyless CCXT guard, spot ticker params, and public 15m OHLCV turnover fallback"
```

---

### Task 4: Cross-Chain Pass-Through Graph Rules, Transfer Timings, Withdraw Cap & Pipeline Wiring

**Files:**
- Modify: `src/arb_monitor/engine/path_graph.py:205-225,580-660,733-746`
- Modify: `src/arb_monitor/pipeline.py:450-557,920-1015,2130-2450,2575-2635`
- Modify Test: `tests/unit/test_hybrid_dex_collector_and_graph.py`

**Interfaces:**
- Consumes: `CEXVenueConfig.venue_class`, `default_deposit_s`, `default_withdraw_s`, `hourly_withdraw_cap_usd`, `enrich_hybrid_dex_networks`, `CEXCollector.last_vol15m_verified`.
- Produces in `engine/path_graph.py`:
  - `discover_multihop_paths(..., venue_transfer_timings: dict[tuple[str, str | None], tuple[int, int]] | None = None)`
  - Cross-chain pass-through DFS rule: prunes `prev.kind == "ONCHAIN_DEPOSIT" and edge.kind == "ONCHAIN_WITHDRAW"` **only when `prev.chain_id == edge.chain_id`** (allowing `chain_a != chain_b` pass-through for both `HYBRID_DEX` and `CEX`).
- Produces in `pipeline.py`:
  - `_fetch_live_mappings()` skips CoinGecko exchange ticker fetches for `venue_class == "HYBRID_DEX"` and invokes `enrich_hybrid_dex_networks(...)` alongside `parse_ccxt_currencies(...)`.
  - `_prefetch_stage2_edges()` stores `cex_vol_15m` only when `collector.last_vol15m_verified.get(symbol, True)` is `True` (so `pipeline.py:2257-2265` preserves Stage 1's `CoarseQuote.vol_15m_usd` proxy when live trade/OHLCV turnover is unavailable).
  - Stage 2 ladder evaluation clamps `ladder_usd` by `min(hourly_withdraw_cap_usd)` across all `ONCHAIN_WITHDRAW` legs in the path (inserting the exact cap into the ladder when `< max(ladder_usd)`), annotates `guard_note` with `hourly_withdraw_cap_usd={cap:.0f}` on capped withdraw legs, and adds `"VENUE_HOURLY_WITHDRAW_CAP"` to `risk_profile.execution_risk_flags` when the cap restricts capacity.
  - `wallet_verified_json` in `CycleTelemetryRecord` embeds `"venue_class": venue_class` for every venue entry (`"CEX"` or `"HYBRID_DEX"`).

- [ ] **Step 1: Add failing tests to `tests/unit/test_hybrid_dex_collector_and_graph.py`**

Pin 5 behaviors:
1. **Cross-chain pass-through on both Hybrid DEX and CEX (`c1 != c2`) + same-chain pruning (`c1 == c2`)** (Review Focus #4):
   - Seed a token priced `$1.00` on Solana DEX and `$1.30` on BSC DEX, with verified deposit+withdraw on both `solana:mainnet` and `eip155:56` for `backpack` (`HYBRID_DEX`) and `binance` (`CEX`), and NO CEX spot quote for that token (so only pass-through transfer is possible).
   - `discover_multihop_paths(...)` discovers BOTH:
     - `DEX_SWAP(solana) -> ONCHAIN_DEPOSIT(backpack, solana) -> ONCHAIN_WITHDRAW(backpack, bsc) -> DEX_SWAP(bsc)`
     - `DEX_SWAP(solana) -> ONCHAIN_DEPOSIT(binance, solana) -> ONCHAIN_WITHDRAW(binance, bsc) -> DEX_SWAP(bsc)`
   - And emits ZERO paths containing `ONCHAIN_DEPOSIT(solana) -> ONCHAIN_WITHDRAW(solana)`.
2. **Per-venue transfer timings**: Passing `venue_transfer_timings={("hyperliquid", "eip155:999"): (5, 5), ("hyperliquid", None): (90, 60)}` assigns `estimated_seconds == 5` on HyperEVM transfer legs and `90`/`60` on Arbitrum transfer legs.
3. **Aster `wallet_status_verified=False` blocks `TIER_A_TRIAL_EXEC`** (Review Focus #5): Running a path with an Aster `ONCHAIN_WITHDRAW` (`wallet_status_verified=False`) classifies as `TIER_B_AI_AUDIT_FIRST` (not `TIER_A_TRIAL_EXEC`) with `"UNVERIFIED_WALLET_STATUS"` in risk/checks.
4. **`hourly_withdraw_cap_usd` hard cap** (Review Focus #5): A path withdrawing through `aster` with `hourly_withdraw_cap_usd=1000.0` (while `ladder_sizes_usd` goes up to `5000.0`) produces `packet.optimal_capital_usd <= 1000.0`, `packet.max_viable_capital_usd <= 1000.0`, `"hourly_withdraw_cap_usd=1000"` in the withdraw leg's `guard_note`, and `"VENUE_HOURLY_WITHDRAW_CAP"` in `packet.risk_profile.execution_risk_flags`.
5. **Stage 1 `vol_15m_usd` preservation & `wallet_verified_json` `venue_class` embedding** (Review Focus #2 & #6): Verify `wallet_verified_json` written into `CycleTelemetryRecord` includes `"venue_class": "HYBRID_DEX"` for `backpack`/`hyperliquid`/`aster` and `"venue_class": "CEX"` for `binance`.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_collector_and_graph.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `path_graph.py` cross-chain pass-through + timings and `pipeline.py` Hybrid DEX wiring, cap clamping, Stage 1 vol fallback, and `venue_class` telemetry tagging**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_collector_and_graph.py tests/unit/test_multihop_path_graph.py tests/integration/test_phase2_multihop_pipeline.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/engine/path_graph.py src/arb_monitor/pipeline.py tests/unit/test_hybrid_dex_collector_and_graph.py
git commit -m "feat(hybrid-dex): enable cross-chain deposit-withdraw pass-through, venue timings, and withdraw cap enforcement"
```

---

### Task 5: Preflight Keyless `HYBRID_DEX` Readiness & M1 Exit Gate Non-Inflation

**Files:**
- Modify: `src/arb_monitor/diagnostics/preflight.py:21-205`
- Modify: `src/arb_monitor/diagnostics/report.py:97-140,265-305,400-420`
- Create Test: `tests/unit/test_hybrid_dex_diagnostics.py`

**Interfaces:**
- Consumes: `CEXVenueConfig.venue_class`, `CEXVenueConfig.requires_auth`, `enrich_hybrid_dex_networks`, `CycleTelemetryRecord.wallet_verified_json` (containing optional `"venue_class"`).
- Produces in `diagnostics/preflight.py`:
  - `VenuePreflightStatus.venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"`
  - `VenuePreflightStatus.requires_auth: bool = True`
  - `run_preflight(...)` skips missing-key warnings for `requires_auth=False` venues; online mode uses `parse_ccxt_currencies + enrich_hybrid_dex_networks` (with active spot market count fallback if synthesized networks are empty) so keyless Hybrid DEXs report positive `live_currencies_verified`.
  - `_strict_passed(...)` checks `has_api_key and has_api_secret` only when `v.requires_auth is True`.
- Produces in `diagnostics/report.py`:
  - `_compute_wallet_coverage(...)` preserves `"venue_class"` (merging from `telemetry_rows` JSON onto `asset_mapping.parquet` stats, defaulting missing values to `"CEX"`).
  - `M1ExitGateStatus.wallet_coverage_ok` counts ONLY venues where `stats.get("venue_class", "CEX") == "CEX"`.
  - `render_shadow_report_markdown(...)` displays a `Class` column (`CEX` / `HYBRID_DEX`) in Section 2.

- [ ] **Step 1: Write failing tests in `tests/unit/test_hybrid_dex_diagnostics.py`**

Pin 3 behaviors:
1. **Preflight offline & strict handling**:
   - `run_preflight(settings, config_path=CONFIG_PATH, offline=True)` reports `hyperliquid`, `aster`, `backpack` with `venue_class == "HYBRID_DEX"` and `requires_auth is False`, and emits **zero** missing-API-key warnings for those 3 venues (only warnings for the 4 traditional CEXs without keys).
   - When the 4 traditional CEXs have `api_key` + `api_secret` set and the 3 `HYBRID_DEX` venues have NO keys set, `_strict_passed(report, offline=True)` returns **`True`**.
2. **M1 Exit Gate Non-Inflation** (Review Focus #6):
   - Seed a 26h `tmp_path` with `cycle_telemetry` (`collector_error_count=0`, `cycle_duration_s=3.0`) whose `wallet_verified_json` has 3 `HYBRID_DEX` venues (`hyperliquid`, `aster`, `backpack`) at `100%` verified (`venue_class="HYBRID_DEX"`) and 2 traditional `CEX` venues (`binance`, `okx`) at `50%` verified (`venue_class="CEX"`).
   - `generate_shadow_run_report(tmp_path, hours=72.0)` MUST return `exit_gate.wallet_coverage_ok is False` and `exit_gate.passed is False`.
   - Markdown Section 2 renders both `CEX` and `HYBRID_DEX` rows with their `Class` column.
3. **Legacy Parquet backward compatibility**: When `wallet_verified_json` omits `"venue_class"` (legacy M1 data), `report.py` defaults those venues to `"CEX"` and still passes the exit gate when `>= 3` are `>= 80%` verified.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_diagnostics.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Update `src/arb_monitor/diagnostics/preflight.py` and `src/arb_monitor/diagnostics/report.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_hybrid_dex_diagnostics.py tests/unit/test_m1_diagnostics_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/diagnostics/preflight.py src/arb_monitor/diagnostics/report.py tests/unit/test_hybrid_dex_diagnostics.py
git commit -m "feat(hybrid-dex): support keyless HYBRID_DEX preflight and preserve CEX-only M1 exit gate"
```

---

### Task 6: Documentation Update (`README.md`) & End-to-End Verification

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Update `README.md`**
  - Document the 3 built-in keyless `HYBRID_DEX` spot & cross-chain hub venues (`Hyperliquid`, `Aster`, `Backpack`), optional `eip155:999` (`HyperEVM`) chain support, cross-chain pass-through (`ONCHAIN_DEPOSIT -> ONCHAIN_WITHDRAW` across different chains), Aster's conservative `wallet_status_verified=False` + `hourly_withdraw_cap_usd` cap, and link to [Hybrid Orderbook DEX Design](docs/superpowers/specs/2026-11-27-arb-monitor-hybrid-dex-crosschain-design.md).

- [ ] **Step 2: Run full test suite and offline CLI smoke checks**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/settings.example.yaml --offline --json
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --print-table --data-dir .tmp-pytest/hybrid_dex_smoke
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.report --data-dir .tmp-pytest/hybrid_dex_smoke --hours 72 --output .tmp-pytest/hybrid_dex_smoke/report.md
```
Expected:
- Full `pytest` passes (`0 failed`, `0 skipped`).
- `preflight --offline --json` exits `0` with valid JSON, lists 4 `CEX` + 3 `HYBRID_DEX` (`hyperliquid`, `aster`, `backpack`) with `requires_auth: false` and zero missing-key warnings for the 3 Hybrid DEXs.
- `main --once --dry-run` exits `0` and writes `cycle_telemetry`, `candidate_packets`, `latest_candidates.json`.
- `report` exits `0` and renders `.tmp-pytest/hybrid_dex_smoke/report.md` with the `Class` column in Section 2.

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs(hybrid-dex): document Hyperliquid, Aster, Backpack hybrid DEX hubs and cross-chain pass-through"
```
