# Web3 Cross-Venue Arbitrage Monitor — Phase 3 On-Chain Scaling, Tron Integration & Network-Resilient Runtime Design

> **Date**: `2026-11-29`
> **Repository**: `E:/arbitrage` (`gorgonheart/arb-monitor`)
> **Baseline**: Commit `9681567` (`fix(runtime): load .env into os.environ so both credential readers stop going keyless`)
> **Execution Split**: `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes the implementation plan via TDD in `conda alpha311`; an independent review verifies all tests and contracts.

---

## 1. Intent, 7h27m Empirical Post-Mortem & Locked User Decisions

### 1.1 Why Now & Empirical Post-Mortem (`data/m1_24h` & `data/m1_24h_v2`)

A 7h27m live shadow run (`data/m1_24h`, `16:35–00:01` UTC+8 / `08:35Z–16:01Z`, 380 cycles before network disconnect, 411 total rows) followed by a 3-cycle Binance + Hybrid DEX probe (`data/m1_24h_v2`) exposed **five structural bottlenecks** that prevent scaling to more blockchains and on-chain nodes:

1. **Super-Linear Graph Construction & Unpruned 4-Hop DFS (`engine/path_graph.py`)**:
   - `_resolve_chain_contract()` scans all `~15,000` `VenueAssetMapping` rows linearly inside nested per-quote and per-hub loops (`O(|quotes| × |hubs| × |mappings|)`).
   - `_dedup_quotes()` keys DEX quotes by `pool_or_pair` address, emitting multiple parallel `DEX_SWAP` edges between the same `(ANCHOR / hub, chain_node)` pair whenever a token trades on multiple pools of the same DEX.
   - `_dfs()` performs exhaustive 4-hop / 6-leg Python backtracking without branch-and-bound upper-bound pruning, even continuing to traverse `ONCHAIN_WITHDRAW` / `ONCHAIN_DEPOSIT` legs after `hop_count == max_transform_hops` (where reaching `_ANCHOR_NODE` is mathematically impossible) and copying `set(non_hub_targets)` on every visited edge.
   - Empirical cost: `8.66s` synchronous GIL-blocking CPU time at `1,203` quotes (`m1_24h_v2`), `90–128s` cycle times at `5,201` quotes (`m1_24h` cycles 1–66), and `267.6s` in `data/diag/dfs_scaling.txt` (`4 hops / 6 legs`). Adding more chains under this implementation freezes the event loop for minutes.
2. **5-Minute Incremental Sync Whitelist Thrashing (`pipeline.py:878-911`)**:
   - Every 5 minutes (`incremental_mapping_refresh_s = 300s`), `refresh_incremental_if_due()` compares live CEX spot `markets` against `self.mappings`. Unmapped CEX spot bases (assets without on-chain contracts) never enter `self.mappings`, so they are re-detected as `"new_listing_bases"` every 5 minutes and reset `self._dex_active_whitelist = None`.
   - This forced a full reachable DexScreener discovery storm every 3 cycles (`c=1, 4, 7, 10...`), tripping `dexscreener.circuit_breaker` at cycle 67 and silencing DEX coverage for the remaining 345 cycles.
3. **False `4xx` Circuit-Breaker Trips, Shared Collector Bottlenecks & Sequential CEX Depth (`collectors/base.py`, `dex_screener.py`, `dex_quote.py`, `cex_ccxt.py`)**:
   - `AbstractBaseCollector._call_with_guards()` (`base.py:175-184`) calls `self.circuit_breaker.record_failure()` on **every** exception, including non-retryable `HTTP 400/404` responses (`"no route found"` for an illiquid token). Just 3 illiquid tokens in one cycle trip `dex_quote`'s global circuit breaker for 60s across **all chains** (observed on Cycle 1 of `m1_24h_v2`: `open_breakers: ['dex_quote']`).
   - `DexScreenerCollector` and `DexQuoteCollector` each share a single `AsyncLimiter` and single `CircuitBreaker` across all enabled chains, and keyless EVM Stage 2 swap quotes rely exclusively on public `li.quest/v1/quote` (`16.22s` for just 7 paths in `m1_24h_v2`).
   - `CEXCollector.fetch_raw_orderbook_and_vol15m()` awaits `fetch_order_book()` and `_fetch_vol15m_usd_guarded()` sequentially rather than concurrently.
   - `DuckDBRepository.query_route_stability()` opens 25 separate in-memory DuckDB connections and scans Parquet partitions 25 times per cycle instead of batching all candidate routes in one query.
4. **Tron (`tron:mainnet`) Integration Gaps Across Stage 0–2**:
   - `tron:mainnet` is not yet registered in `config/chain_registry.yaml`.
   - `GoPlusSecurityCollector` lowercases all non-Solana contract addresses (`security_goplus.py:103`), which corrupts case-sensitive Tron `T...` Base58Check addresses on `/api/v1/token_security/tron`.
   - `LifiBridgeCollector` (`bridge_lifi.py:28-35`) lacks a valid Tron Base58 placeholder address for cross-chain `/v1/quote` (`lifi_chain_id = 728126428`).
   - LI.FI does **not** support same-chain swaps on Tron (`fromChain == toChain == 728126428`), requiring native Tron DEX quoting (`SunSwap V2 Router` via TronGrid constant-contract call + conservative AMM pool-reserve fallback).
5. **No Network-Disconnect Auto-Pause (`pipeline.py:3035-3050`)**:
   - When local network or proxy connectivity drops (observed around `23:38–00:01` UTC+8 in `m1_24h`), `run_loop()` continues running cycles every 60s, recording `collector_error_count > 0` (`344 / 411 = 83.7%` error cycles vs. `2.0%` budget) and polluting operational telemetry instead of pausing cleanly until connectivity returns.

---

### 1.2 Locked User Decisions (`2026-11-29`)

1. **Binance-Only Traditional CEX Scope**: Disable `okx`, `gate`, and `mexc` (`enabled: false`) in `config/settings.example.yaml` while retaining their config blocks for future re-activation. Traditional CEX polling and Stage 0 CoinGecko exchange-ticker pagination run **only** for `binance`.
2. **Retain All Hybrid Orderbook DEX Venues**: Keep `hyperliquid`, `aster`, and `backpack` (`venue_class: "HYBRID_DEX"`, `requires_auth: false`) enabled.
3. **7-Chain Active On-Chain Topology**: Retain `solana:mainnet` (`Solana`), `eip155:8453` (`Base`), `eip155:42161` (`Arbitrum`), `eip155:56` (`BSC`), and `eip155:999` (`HyperEVM`), activate `eip155:1` (`Ethereum`), and add + activate **`tron:mainnet` (`Tron`)** in `config/chain_registry.yaml` and `config/settings.example.yaml`.
4. **Pragmatic `120s` Regular-Cycle Latency Gate with Multi-Node Headroom**: Update `MAX_REGULAR_CYCLE_P95_S` in `diagnostics/report.py` from `45.0s` to **`120.0s`** (`2 minutes`), while re-architecting graph search, Stage 1–2 collectors, and DuckDB queries so the 7-chain topology runs in `~15–35s` regular cycles (`< 0.5s` graph CPU) and scales cleanly to `15+` chains/nodes.
5. **Automatic Network-Disconnect Pause & Recovery**: Detect full local/proxy connectivity loss, pause cycle execution with exponential-backoff connectivity probing, suppress error-cycle accounting and breaker lockouts during offline pauses, and resume seamlessly when connectivity returns.
6. **Chosen Architecture**: **Approach A** (Indexed Branch-and-Bound Graph + Per-Chain Sharded Multi-Source Quoting + Whitelist Anti-Thrash & Batched DuckDB + Network Connectivity Guard).

---

## 2. Goals, Non-Goals, Anti-Goals & Constraints

### 2.1 Goals
- **G1 (Venue & 7-Chain Topology + Full Tron Support)**: Configure Binance-only traditional CEX + 3 `HYBRID_DEX`s + 7 active chains (`ETH`, `SOL`, `BSC`, `TRON`, `ARB`, `BASE`, `HyperEVM`), with end-to-end Tron Base58Check address normalization, GoPlus Tron security checks, LI.FI Tron cross-chain bridge support, and TronGrid `SunSwap V2 Router` + conservative AMM reserve fallback quoting.
- **G2 (Sub-Second Scalable Multi-Hop Graph Engine)**: Eliminate inner-loop mapping scans, deduplicate parallel DEX pool edges per `(canonical_id, chain_id, venue_name)`, pre-prune isolated single-venue non-hub leaves, and add exact dead-end hop pruning + USD-normalized branch-and-bound upper-bound pruning to `discover_multihop_paths()` (targeting `< 0.5s` on 7–15 chains, offloaded via `asyncio.to_thread` above threshold).
- **G3 (Per-Chain Fault Isolation, Staggered Discovery & Multi-Source Stage 2 Quoting)**:
  - Fix `AbstractBaseCollector` so client `400/404/422` domain responses (`"no route"`) never trip `CircuitBreaker`;
  - Shard `DexScreenerCollector` and `DexQuoteCollector` limiters and circuit breakers per `chain_id`;
  - Eliminate 5-minute incremental sync whitelist wiping via persistent `_known_cex_spot_bases` tracking, and bound concurrent 30-minute discovery refreshes per cycle (`max_discovery_chains_per_cycle = 3` after cold start);
  - Add keyless **KyberSwap Aggregator** (`ethereum`, `bsc`, `arbitrum`, `base`) ahead of LI.FI same-chain fallback to remove the public LI.FI rate-limit bottleneck, and parallelize CEX `fetch_order_book` + `15m` volume in `CEXCollector`.
- **G4 (Single-Pass Batched DuckDB Stability Queries)**: Add `DuckDBRepository.query_route_stability_batch()` so Stage 2 evaluates stability for all `<= 25` candidate paths using **one** DuckDB connection and **one** Parquet scan per cycle.
- **G5 (Network Connectivity Guard & `120s` Gate Alignment)**: Detect global transport/proxy disconnects, pause polling without recording error cycles or tripping breakers, resume automatically upon probe recovery, and align `diagnostics/report.py` default `MAX_REGULAR_CYCLE_P95_S = 120.0`.

### 2.2 Non-Goals
- No M3 paper-execution drift simulator or M4 trade/withdrawal execution (`E:/arbitrage` remains strictly read-only).
- No multiprocessing `ProcessPoolExecutor` worker pool (ruled out in Approach B).
- No wholesale replacement of aggregator quotes with pool-reserve math on chains where live router quotes succeed (ruled out in Approach C).

### 2.3 Anti-Goals & Constraints
- **Read-Only Invariant**: Zero private keys, zero wallet signing, zero order/withdrawal API calls (`triggerconstantcontract` on TronGrid is strictly read-only EVM `eth_call` simulation).
- **Zero Environment Mutation**: **NEVER** run `pip install` or modify `conda alpha311`; Tron Base58Check and ABI encoding MUST use Python standard library (`hashlib`, `int.to_bytes`) and existing dependencies (`httpx`, `pydantic`, `duckdb`, `polars`, `pyarrow`).
- **Zero Schema or Replay Regression**: Keep all existing Hive Parquet schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`, `asset_mapping`) 100% unchanged, and preserve deterministic offline `--dry-run` replay for `tests/fixtures/recorded_market_bundle.json` and `recorded_multihop_bundle.json`.
- **Zero False `TIER_A` Promotion from Reserve Fallback**: Any path using conservative AMM pool-reserve fallback MUST carry `AMM_RESERVE_ESTIMATE` in `risk_profile.execution_risk_flags` and NEVER classify as `TIER_A_TRIAL_EXEC`.
- **Zero Secret Leakage**: Never log or expose API keys, secrets, passwords, webhook URLs, or proxy credentials.

---

## 3. Architectural Approaches Considered

| Approach | Summary | Trade-offs | Decision |
| :--- | :--- | :--- | :--- |
| **Approach A (Selected)** | Single-process `asyncio` with `O(1)` graph indexing + branch-and-bound DFS pruning, per-chain sharded limiters/breakers, multi-source keyless Stage 2 quoting (Jupiter + KyberSwap/LI.FI + TronGrid SunSwap V2 + `TIER_B`-capped AMM fallback), batched DuckDB stability query, whitelist anti-thrash, and network-disconnect auto-pause. | Zero new dependencies, preserves all Parquet/REST/test contracts, cuts 7-chain regular cycle to `~15–35s` (`< 0.5s` graph CPU), scales cleanly to `15+` chains; requires maintaining chain-specific Stage 2 quote adapters in `dex_quote.py`. | **Picked by User** |
| **Approach B** | Approach A collectors + `ProcessPoolExecutor` multi-process worker pool for Stage 1 aggregation and `path_graph` search. | Higher theoretical multi-core ceiling, but Windows `spawn` IPC serialization of `15k` mappings + `5k` quotes adds multi-second overhead per cycle and complicates shutdown & offline fixture tests while solving a `< 0.5s` post-pruning CPU task. | Rejected |
| **Approach C** | Skip Stage 2 aggregator HTTP calls for all chains, estimating `$100–$5,000` slippage locally from DexScreener `liquidity_usd` and quoting live routers only for Top-5 Stage 3 AI candidates. | Fastest cycle (`< 10s`) and near-zero aggregator rate-limit exposure, but concentrated-liquidity TVL (Uniswap V3/V4, Raydium CLMM, SunSwap V3) severely misstates real depth, flooding Stage 3 with false positives. | Rejected |

---

## 4. Detailed Component Contracts

### 4.1 Venue & 7-Chain Configuration + Tron Normalization

#### `config/chain_registry.yaml` & `src/arb_monitor/models/asset.py`
- Extend `ChainInfo` (`src/arb_monitor/models/asset.py`) with optional `native_gas_symbol: str | None = None`.
- Set `native_gas_symbol` on existing chains in `config/chain_registry.yaml`:
  - `eip155:1` -> `"ETH"`, `eip155:56` -> `"BNB"`, `eip155:42161` -> `"ETH"`, `eip155:8453` -> `"ETH"`, `solana:mainnet` -> `"SOL"`, `eip155:999` -> `"HYPE"`.
- Register `"tron:mainnet"` in `config/chain_registry.yaml`:
  - `name: "Tron"`
  - `native_gas_symbol: "TRX"`
  - `aliases: ["TRON", "TRX", "TRC20", "TRX-TRC20", "TRON-MAINNET", "TRON MAINNET", "TRN"]`
  - `dexscreener_id: "tron"`, `geckoterminal_id: "tron"`, `goplus_chain_id: "tron"`, `lifi_chain_id: 728126428`
  - `estimated_withdraw_s: 60`, `estimated_deposit_s: 60`, `estimated_swap_s: 6`, `mev_public_mempool: false`
  - `quote_token`: `symbol: "USDT"`, `address: "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"`, `decimals: 6`
  - `hub_tokens`:
    - `USDT`: `TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t` (`decimals: 6`)
    - `USDC`: `TEkxiTehnzSmSe2XqrBj4w32RUN966rdz8` (`decimals: 6`)
    - `USDD`: `TPYmHEhy5n8TCEfYGqW2rPxsghSfzghPDn` (`decimals: 18`)
    - `TRX`: `TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR` (`decimals: 6`, canonical `WTRX` contract for DEX routing)
    - `WTRX`: `TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR` (`decimals: 6`)

#### `src/arb_monitor/mapping/builder.py` (Native Gas Hub Resolution — *Author Call*)
- Live CCXT `fetch_currencies()` omits `contractAddress` (or emits native placeholders `"0x0"`, `"0x0000000000000000000000000000000000000000"`, `"0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"`, `"so1"`, `"bnb"`, `"trx"`) for native L1/L2 gas coins (`ETH`, `BNB`, `SOL`, `TRX`, `HYPE`), which previously left Binance with zero verified home-chain mappings for `SOL`, `BNB`, `ETH`, and `TRX`.
- In `AssetMappingBuilder.build_mappings()`, when a `RawCEXCurrencyNetwork` entry has missing or native-sentinel `contract_address`, resolve its contract and decimals to `chain_info.hub_tokens[native_sym]` **strictly and exclusively** when `chain_info.native_gas_symbol` is set and `net.currency_code.strip().upper() == chain_info.native_gas_symbol.strip().upper()`. All non-native tokens (`PEPE`, `USDC`, etc.) continue to enforce strict explicit-contract anti-scam verification.

#### `config/settings.example.yaml` & `src/arb_monitor/config.py`
- In `config/settings.example.yaml`:
  - Keep `binance` (`enabled: true`) and `hyperliquid`, `aster`, `backpack` (`enabled: true`); set `okx`, `gate`, `mexc` to `enabled: false`.
  - Set `enabled_chains`:
    `["eip155:1", "solana:mainnet", "eip155:56", "tron:mainnet", "eip155:42161", "eip155:8453", "eip155:999"]`.
  - Add `"TRX"` and `"WTRX"` to `thresholds.core_hub_symbols` (both `config/settings.example.yaml` and `ThresholdsConfig` default factory).
- Extend `AggregatorsConfig`:
  - `enable_kyberswap: bool = True` *(Author Call: enabled in `AppSettings` / `MonitorPipeline.from_settings()` for live runs, while `DexQuoteCollector(..., enable_kyberswap: bool = False)` defaults to `False` on direct unit instantiation and `FixturePipelineFactory` so existing `respx.mock` tests that mock only `li.quest` pass unchanged).*
- Extend `ThresholdsConfig`:
  - `amm_fallback_chains: list[str] = Field(default_factory=lambda: ["tron:mainnet"])` *(Author Call: scopes AMM pool-reserve fallback by default to `tron:mainnet` where SunSwap V3 pools lack a keyless V2 route, keeping existing EVM/Solana unit tests that mock `404 -> insufficient_dex_liquidity` 100% deterministic).*
  - `amm_fallback_haircut_bps: int = 50`
- Extend `SchedulerConfig`:
  - `max_discovery_chains_per_cycle: int = 3`
  - `graph_thread_offload_min_quotes: int = 500`
- Extend `OpsHealthConfig`:
  - `network_probe_urls: list[str] = Field(default_factory=lambda: ["https://api.binance.com/api/v3/ping", "https://api.dexscreener.com/tokens/v1/solana/So11111111111111111111111111111111111111112"])`
  - `offline_backoff_initial_s: float = 5.0`
  - `offline_backoff_max_s: float = 30.0`
  - `offline_min_failing_sources: int = 2`

#### `src/arb_monitor/mapping/chain_normalizer.py`
- Pure stdlib Tron Base58Check helpers (`hashlib.sha256`):
  - `tron_base58_to_evm_hex(address: str) -> str | None`: validates 25-byte Base58Check (`0x41` prefix + 20-byte payload + 4-byte double-SHA256 checksum) and returns lowercase 40-char hex (without `0x` or `41`), or `None` if invalid.
  - `tron_hex41_to_base58(address: str) -> str | None`: converts `41`-prefixed 42-char hex (or `0x41...` 44-char hex) into canonical `T...` Base58Check.
- Update `normalize_contract_address(chain_id: str, address: str) -> str`:
  - `eip155:*` -> `cleaned.lower()`.
  - `tron:*` -> if `cleaned` is 42-char `41`-hex (or `0x41`-hex), convert via `tron_hex41_to_base58(cleaned)`; otherwise preserve exact Base58 casing (`cleaned`).
  - `solana:*` and others -> preserve exact casing (`cleaned`).

#### `src/arb_monitor/collectors/security_goplus.py` & `bridge_lifi.py`
- `GoPlusSecurityCollector.fetch_security_report`:
  - Preserve exact `contract_address.strip()` casing when `chain_id.startswith("tron:")` or `goplus_chain_id.strip().lower() == "tron"` (only `.lower()` for EVM `eip155:*` chains), calling `GET /api/v1/token_security/tron?contract_addresses=T...`.
- `LifiBridgeCollector`:
  - Add `_DEFAULT_TRON_PLACEHOLDER = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"` and `_is_tron_chain(chain_id, lifi_chain_id)` (`cid.startswith("tron:")` or `lid in {"728126428", "TRN"}`).
  - `_default_address_for_chain()` returns `_DEFAULT_TRON_PLACEHOLDER` for Tron, `_DEFAULT_SOLANA_PLACEHOLDER` for Solana, and `evm_fallback` for EVM chains.

---

### 4.2 Scalable Multi-Hop Path Graph (`src/arb_monitor/engine/path_graph.py`, `pipeline.py`)

- **O(1) Mapping Indexes**:
  - In `discover_multihop_paths()`, pre-build `contract_by_cid_chain: dict[tuple[str, str], tuple[str, int]]` in a single `O(|mappings|)` pass (DEX rows take precedence over CEX rows), replacing all inner-loop `_resolve_chain_contract()` scans.
  - In `MonitorPipeline`, maintain cached lookup dicts `_cex_mappings_index: dict[tuple[str, str], list[VenueAssetMapping]]` and `_dex_mappings_index: dict[tuple[str, str], VenueAssetMapping]` keyed off `_mappings_Index_version` / object identity of `self.mappings` so `_find_cex_mapping()` and `_find_dex_mapping()` run in `O(1)`.
- **Best-Pool Per-DEX Deduplication & Dead-End Channel Pruning (*Author Call*)**:
  - Update `_dedup_quotes()` so DEX quotes deduplicate by `(q.canonical_id, "DEX", q.venue_name, q.chain_id or "")` (keeping the pool with highest `liquidity_usd`), while CEX quotes continue to deduplicate by `(q.canonical_id, "CEX", q.venue_name, "", q.pool_or_pair)`.
  - Before building non-hub edges, count distinct **trade/transfer channels** per `canonical_id`: each deduplicated CEX pair `(venue_name, pool_or_pair)`, each deduplicated DEX protocol quote `(venue_name, chain_id)`, each verified `(venue_name, chain_id)` CEX transfer link, and multi-chain DEX bridge eligibility. Any `canonical_id not in active_hub_ids` with `< 2` distinct trade/transfer channels has in-degree/out-degree incapable of completing any cycle without edge/node reuse and is skipped before edge generation — preserving 100% exact path equivalence with unpruned `discover_multihop_paths()` (including intra-Binance triangular arb and same-chain multi-DEX paths such as `Raydium -> Orca`).
- **Exact Hop-Ceiling & USD-Normalized Branch-and-Bound DFS Pruning**:
  - Add `"USDD"` to `_USD_ANCHOR_SYMBOLS`.
  - Precompute per-asset reference USD price `ref_usd_by_cid[cid]` (median positive `price_usd` from `clean_quotes`) and per-node best 1-transform exit value to `_ANCHOR_NODE`, propagated backward across `<= 2` zero-transform transfer edges (`max_exit_usd_per_token[(loc, cid)]` and `max_any_exit_usd_per_token[cid]`).
  - Inside `_dfs(...)`:
    1. **Zero-copy backtracking**: mutate `non_hub_targets` in place (`added_target: str | None`) instead of allocating `set(non_hub_targets)` per edge.
    2. **Dead-end hop ceiling**: if `new_hop_count == max_transform_hops` and `edge.dst != _ANCHOR_NODE`, skip immediately (every edge into `_ANCHOR_NODE` is a transform edge and would exceed `max_transform_hops`).
    3. **Last-hop exact lookahead**: when `new_hop_count == max_transform_hops - 1` and `edge.dst != _ANCHOR_NODE`, the remaining path can only perform transfers (`ONCHAIN_WITHDRAW` / `ONCHAIN_DEPOSIT`) followed by a direct exit into `_ANCHOR_NODE`; if `running_amount_upper * max_any_exit_usd_per_token.get(next_cid, 0.0) < ref_capital_usd * (1.0 + min_coarse_net_spread_pct)`, prune immediately.
    4. **General USD-ratio upper bound**: attach `usd_gain_ratio` to each `_GraphEdge` (`coarse_rate * dst_ref_usd / src_ref_usd`, capped only by the actual max observed `usd_gain_ratio` across graph transform edges `max_tx_gain`). Maintain `running_usd_equiv` along `_dfs`; if `running_usd_equiv * (max_tx_gain ** (max_transform_hops - new_hop_count)) < ref_capital_usd * (1.0 + min_coarse_net_spread_pct) * 0.98`, prune immediately.
- **Event-Loop Non-Blocking Offload**:
  - In `MonitorPipeline.run_cycle()`, when `len(coarse_quotes) >= settings.scheduler.graph_thread_offload_min_quotes`, run `discover_multihop_paths(...)` inside `await asyncio.to_thread(...)` so FastAPI `/api/v1/*` and async timers never stall.

---

### 4.3 Collector Breaker Fix, Per-Chain Sharding, Whitelist Anti-Thrash & Multi-Source Quoting

#### `src/arb_monitor/collectors/base.py`
- Track transport-level failures explicitly: `self.last_error_was_transport: bool = False`.
- Distinguish **upstream health failures** from **domain 4xx empty responses**:
  - Add `def _should_record_breaker_failure(exc: BaseException) -> bool`: returns `True` iff `_is_transient_error(exc)` is `True` (timeouts, `httpx.TransportError`, `ccxt.NetworkError`, `ccxt.RateLimitExceeded`, HTTP `429`, HTTP `>= 500`) or non-HTTP unexpected runtime errors; returns **`False`** for `CollectorHttpError` / `httpx.HTTPStatusError` with `400 <= status_code < 500 and status_code != 429`.
  - Non-429 `4xx` responses still return `None` without retrying, but **do NOT** increment `circuit_breaker` failure counts and log at `debug` instead of `warning`.
- Add `CircuitBreaker.reset() -> None` (`self._failure_count = 0; self._opened_at = None`).
- Support per-partition limiters and circuit breakers on `AbstractBaseCollector` via helper `await self._call_with_partition_guards(partition_key: str | None, op_name: str, coro_factory: Callable[[], Awaitable[T]]) -> T | None`:
  - When `partition_key is None`, uses `self.circuit_breaker` and `self._limiter` (100% backward compatible).
  - When `partition_key` is provided (e.g., `chain_id`), lazily creates `_partition_breakers[partition_key]` and `_partition_limiters[partition_key]` with the collector's configured `rate_limit_rps`, `failure_threshold`, and `recovery_timeout_s`.
  - Add `get_open_partitions() -> list[str]` returning `[f"{self.name}:{k}" for k, cb in sorted(self._partition_breakers.items()) if cb.is_open]` (plus `[self.name]` if `self.circuit_breaker.is_open`), and wire `MonitorPipeline.run_cycle()` + `HealthMonitor.evaluate_cycle()` to read `get_open_partitions()` (treating `dexscreener` and `dexscreener:*` as `CRITICAL`).

#### `src/arb_monitor/collectors/dex_screener.py` & `pipeline.py` (Stage 1)
- `DexScreenerCollector.fetch_pool_quotes()` routes `_get_json` through `partition_key=chain_info.chain_id` so each chain has its own `4.0 rps` limiter and independent `CircuitBreaker`.
- **Incremental Sync Whitelist Anti-Thrash (`pipeline.py`)**:
  - Maintain `self._known_cex_spot_bases: dict[str, set[str]]`.
  - Seed `_known_cex_spot_bases[venue_id]` from mapped bases AND initial `load_markets` snapshot on the first pass; on subsequent 5-minute `refresh_incremental_if_due()` runs, only bases **not** in `known_bases | self._known_cex_spot_bases.get(venue_id, set())` trigger `new_listing_bases` and whitelist refresh, after which they are added to `_known_cex_spot_bases[venue_id]`.
- **Per-Chain Staggered Discovery (`pipeline.py`)**:
  - Track `self._dex_whitelist_refreshed_at_by_chain: dict[str, datetime]` alongside `self._dex_active_whitelist`.
  - On cold start (`self._dex_active_whitelist is None`), discover all enabled chains so Cycle 1 populates the full cross-chain universe (preserving existing `test_two_tier_dex_whitelist_pruning_rediscovery_and_outage_fallback` expectations).
  - Once initialized, when multiple chains pass `dex_whitelist_refresh_minutes`, refresh at most `max_discovery_chains_per_cycle` (default `3`, oldest-refreshed first; if `<= 3` chains are enabled, all refresh together as before) while serving cached active whitelist tokens for the remaining chains, then merge updated per-chain active sets back into `self._dex_active_whitelist`.

#### `src/arb_monitor/collectors/dex_quote.py`, `models/market.py`, `engine/multihop_sim.py` & `scoring.py` (Stage 2)
- Extend `DexQuoteLadder` (`models/market.py`) with `is_amm_fallback: bool = False`.
- Add `KYBERSWAP_SLUGS: dict[str, str] = {"eip155:1": "ethereum", "eip155:56": "bsc", "eip155:42161": "arbitrum", "eip155:8453": "base"}` and `SUNSWAP_V2_ROUTER = "TKzxdSv2FZKQrEqkKVgp5DcwEXBEKMg2Ax"`, `TRON_WTRX = "TNUC9Qb1rRpS5CbWLmNMxXBjyFoydXjWFR"`.
- Add `enable_kyberswap: bool = False` keyword parameter to `DexQuoteCollector.__init__` (`MonitorPipeline.from_settings()` passes `enable_kyberswap=settings.aggregators.enable_kyberswap`, while `FixturePipelineFactory` leaves `False`).
- Route all HTTP requests in `DexQuoteCollector` through **provider-and-chain** `partition_key=f"{provider}:{chain_info.chain_id}"` *(Author Call: isolating `kyberswap:eip155:1` from `lifi:eip155:1` ensures that if KyberSwap hits a 429/5xx/timeout across 3 concurrent anchor tiers, only `kyberswap:{chain_id}` opens while the immediate fallback to `lifi:{chain_id}` executes unimpeded)*:
  1. **`solana:mainnet`** (`partition_key="jupiter:solana:mainnet"`): Jupiter Swap v1 `/quote` (updated from deprecated v6 in Section 8.1).
  2. **`tron:mainnet`** (`partition_key="trongrid:tron:mainnet"`):
     - Call `POST {trongrid_base_url}/wallet/triggerconstantcontract` (`contract_address=SUNSWAP_V2_ROUTER`, `function_selector="getAmountsOut(uint256,address[])"`, `visible=True`) via a guarded `_post_json` helper, encoding `from_amount_raw` and Base58-decoded 20-byte hex path `[from_token, to_token]`, plus `[from_token, TRON_WTRX, to_token]` when neither endpoint is `TRON_WTRX` (concurrently via `gather`), returning `(max_out_raw, 0.50)`.
  3. **EVM chains (`eip155:*`)**:
     - If `zerox_api_key` or `oneinch_api_key` is set: query `0x` (`partition_key=f"zerox:{chain_id}"`) / `1inch` (`partition_key=f"oneinch:{chain_id}"`) first (existing).
     - Else if `self.enable_kyberswap and chain_info.chain_id in KYBERSWAP_SLUGS`: query `GET {kyberswap_base_url}/{slug}/api/v1/routes` (`tokenIn`, `tokenOut`, `amountIn`, `partition_key=f"kyberswap:{chain_id}"`); if it returns a valid `data.routeSummary.amountOut > 0`, return `(out_raw, float(routeSummary.get("gasUsd") or 0.25))`.
     - Fallback (when KyberSwap is disabled, returns `None` / `404`, or for `eip155:999` HyperEVM): query LI.FI same-chain `/v1/quote` (`partition_key=f"lifi:{chain_id}"`).
- **Conservative Pool-Reserve AMM Fallback (`engine/edge_cache.py` / `pipeline.py`)**:
  - Pure helper `build_amm_reserve_fallback_ladder(*, chain_id: str, token_address: str, side: Literal["BUY", "SELL"], anchor_inputs: Sequence[float], spot_rate_out_per_in: float, in_token_usd: float, pool_liquidity_usd: float, estimated_gas_usd: float, haircut_bps: int = 50) -> DexQuoteLadder | None`:
    - Requires `pool_liquidity_usd > 0`, `spot_rate_out_per_in > 0`, `in_token_usd > 0`.
    - Models symmetric constant-product reserve `reserve_in_usd = 0.5 * pool_liquidity_usd`; for each `amt_in`, `dx_usd = amt_in * in_token_usd`; rejects tier if `dx_usd >= reserve_in_usd * 0.5` (`> 50%` pool drain guard); otherwise `price_impact_factor = reserve_in_usd / (reserve_in_usd + dx_usd)`, `amount_out = amt_in * spot_rate_out_per_in * price_impact_factor * (1.0 - haircut_bps / 10_000.0)`, returning `DexQuoteLadder(..., quote_includes_dex_fee=False, is_amm_fallback=True)`.
  - In `MonitorPipeline._prefetch_edge_cache()`, when a `DEX_SWAP` leg's fetched ladder is `None`, `leg.chain_id in set(thresholds.amm_fallback_chains)`, and `(leg.pool_liquidity_usd or 0.0) >= thresholds.min_dex_liquidity_usd`, populate `cache.dex_ladders[d_key]` with `build_amm_reserve_fallback_ladder(...)`.
  - In `multihop_sim.py`: when `ladder.is_amm_fallback` is `True`, set `guard_note = "amm_reserve_estimate"`.
  - In `scoring.py` & `pipeline.py`: if `optimal_sim` or `trial_sim` contains any leg with `guard_note == "amm_reserve_estimate"` (passed via `used_amm_fallback: bool = False` on `score_and_classify_candidate`), append `"AMM_RESERVE_ESTIMATE"` to `risk_profile.execution_risk_flags`, append `"verify_live_dex_quote_before_execution"` to `downstream_checks`, and **forbid `TIER_A_TRIAL_EXEC`** (`"AMM_RESERVE_ESTIMATE" not in execution_risk_flags` added to the `TIER_A_TRIAL_EXEC` condition in `scoring.py:208`).

#### `src/arb_monitor/collectors/cex_ccxt.py` & `FixturePipelineFactory`
- In `CEXCollector.fetch_raw_orderbook_and_vol15m()`, execute `fetch_order_book` and `_fetch_vol15m_usd_guarded` concurrently with `await asyncio.gather(...)`.
- In `FixturePipelineFactory.build()` (`pipeline.py`):
  - Include CEX venues where `cex_cfg.enabled or cex_cfg.id in bundle.get("stage0", {}).get("cex_currencies", {})` so offline `--dry-run` replays all venues recorded in `recorded_market_bundle.json` / `recorded_multihop_bundle.json` even though `okx`, `gate`, and `mexc` default to `enabled: false` in `config/settings.example.yaml`.
  - In `_dex_quote_handler`, explicitly return `httpx.Response(404, json={"error": "offline_fixture_skip_kyber"})` when `request.url.host == "aggregator-api.kyberswap.com"` so EVM offline fixtures fall through deterministically to the recorded LI.FI mock handler.

---

### 4.4 Single-Pass Batched DuckDB Route Stability (`src/arb_monitor/storage/repository.py`, `pipeline.py`)

- Add `DuckDBRepository.query_route_stability_batch`:
  ```python
  def query_route_stability_batch(
      self,
      routes: Sequence[tuple[str, str, str, float]],
      now_ts: datetime,
      *,
      coarse_threshold_pct: float = 0.15,
      max_cycle_gap_s: float = 300.0,
  ) -> dict[tuple[str, str, str], StabilityMetrics]:
  ```
  - `routes` contains `(canonical_id, buy_venue, sell_venue, optimal_size_usd)`.
  - Opens **one** `_open_table_connection("coarse_quotes", ...)` for `min_dt = (now_utc - timedelta(hours=2)).date()`.
  - Queries `observed_buckets` once, queries minute-bucketed `eff_buy` / `eff_sell` for `canonical_id IN (...) AND venue_key IN (...)` over `[now_utc - 60m, now_utc]` once, and queries 15m `latest_vol_15m` once, then computes `compute_stability_metrics(...)` in Python for each requested `(canonical_id, buy_venue, sell_venue)` key (guaranteed bit-identical to `query_route_stability()`).
- `MonitorPipeline.run_cycle()` calls `query_route_stability_batch_list()` once across all `candidate_paths` instead of calling `query_route_stability()` inside the per-path loop.

---

### 4.5 Network Connectivity Guard & Pragmatic `120s` Gate (`src/arb_monitor/ops/connectivity.py`, `pipeline.py`, `diagnostics/report.py`)

- New module `src/arb_monitor/ops/connectivity.py`:
  - `ConnectivityGuard`:
    - `is_global_network_outage(*, total_quotes: int, transport_failed_sources: Sequence[str], min_failing_sources: int = 2) -> bool`: returns `True` when `total_quotes == 0` and `len(set(transport_failed_sources)) >= min_failing_sources`.
    - `async def wait_until_online(self, *, stop_deadline_mono: float | None = None) -> float`: probes `OpsHealthConfig.network_probe_urls` via `httpx.AsyncClient(proxy=default_proxy, timeout=5.0)` using exponential backoff (`offline_backoff_initial_s` up to `offline_backoff_max_s`), returning as soon as **any** probe URL responds with an HTTP status (`< 500`) or when `stop_deadline_mono` expires. Returns total paused seconds.
- Pipeline integration (`MonitorPipeline.run_cycle` & `run_loop`):
  - If Stage 1 returns `0` total quotes (`len(raw_coarse_quotes) == 0`) and `ConnectivityGuard.is_global_network_outage(...)` triggers (live mode only; never triggers when `self._mapping_fetcher is not None` in offline fixture tests unless explicitly injected):
    - Mark cycle as `offline_paused = True` on `CycleSummary` (`offline_paused: bool = False` field added with backward-compatible default);
    - **Skip** enqueueing `coarse_quotes`, `candidate_packets`, `verified_anomalies`, and `cycle_telemetry` for that dead-network cycle so `error_cycle_ratio` and `observed_buckets` are never polluted by local Wi-Fi/ISP/proxy drops;
    - Reset transient failure counters on all collector `CircuitBreaker`s (`reset_all_breakers()`) and log `network_offline_pause_entered`;
    - In `run_loop()`, do not append the dead cycle toward `summaries` (unless `max_cycles == 1` `--once` mode, where it returns cleanly after logging), invoke `await self.connectivity_guard.wait_until_online(stop_deadline_mono=deadline)`, reset collector breakers upon reconnect, log `network_connectivity_restored`, and immediately start a fresh cycle.
- Diagnostic Gate Update (`src/arb_monitor/diagnostics/report.py`):
  - Update `MAX_REGULAR_CYCLE_P95_S = 120.0` (CLI `--max-regular-p95-s` default `120.0`).

---

## 5. Existing Test Compatibility Matrix

| Existing Test File | Impact | Required Action |
| :--- | :--- | :--- |
| `tests/unit/test_hybrid_dex_config_and_networks.py` | Asserts `[c.id for c in traditional_cex] == ["binance", "okx", "gate", "mexc"]` on `config/settings.example.yaml` | Update assertion to `["binance"]` for enabled `CEX` venues, and assert `{"okx", "gate", "mexc"}` remain present in `settings.cexs` with `enabled is False`; add `"tron:mainnet"` & `"eip155:1"` assertions on `enabled_chains` and `chain_registry.yaml`. |
| `tests/unit/test_m1_diagnostics_cli.py` | Line 237 asserts `report.regular_p95_limit_s == pytest.approx(45.0)` | Update default assertion to `pytest.approx(120.0)`. |
| `tests/integration/test_end_to_end_pipeline.py` & `test_phase2_multihop_pipeline.py` | Load `config/settings.example.yaml` into `FixturePipelineFactory.build()` expecting recorded `okx`/`gate`/`mexc` bundle venues to replay | Preserved automatically via `FixturePipelineFactory.build()` enabling venues present in `bundle["stage0"]["cex_currencies"]` and mocking KyberSwap `404` fallback to recorded LI.FI fixtures. |
| `tests/unit/test_collectors_and_storage.py` | Tests `429` + timeout tripping `CircuitBreaker` | Preserved (`429` and timeouts still trip breaker; add new test proving `400`/`404` domain responses do NOT trip breaker). |
| `tests/unit/test_whitelist_and_runtime_fixes.py` | Tests cold-start discovery of all reachable tokens and 30m refresh on 2 chains (`8453`, `42161`) | Preserved (`<= 3` chains refresh together, and cold start refreshes all chains). |
| `tests/unit/test_multihop_graph_and_sim.py` & `FixturePipelineFactory` | Mocked legacy `https://quote-api.jup.ag/v6/quote` | Update default test mock to `https://lite-api.jup.ag/swap/v1/quote` and accept both hosts in `FixturePipelineFactory._dex_quote_handler` (Section 8.1). |
| `tests/unit/test_mapping_builder.py` | Mocks single-shot `GET https://li.quest/v1/tokens?chains=1,1151111081099710` | Preserved automatically by defaulting `fetch_lifi_tokens(..., per_chain: bool = False)` and opting into `per_chain=True` inside `MonitorPipeline._fetch_live_mappings()` (Section 8.2). |

---

## 6. What Is Left to the Builder

- Exact log key naming for `ConnectivityGuard` backoff iterations and per-chain discovery rotation logs.
- Internal helper decomposition between `collectors/dex_quote.py` and a dedicated `collectors/tron_sunswap.py` (or keeping Tron ABI helpers inside `dex_quote.py` / `mapping/chain_normalizer.py`), provided `DexQuoteCollector`'s public methods (`fetch_pair_ladder`, `fetch_buy_ladder`, `fetch_sell_ladder`) remain unchanged.
- Exact tuning of the conservative safety margin (`0.98` multiplier) on the general multi-hop `usd_gain_ratio` upper bound in `path_graph.py`, provided tests prove zero valid `>= min_coarse_net_spread_pct` paths are ever pruned compared to an unpruned reference search.

---

## 7. Independent Review Audit & Pre-24h Closure (`471ad44` Review — Completed in `24415ce`)

> **Audit Date**: `2026-11-29`
> **Audited Commit**: `471ad44` -> **Closed in Commit**: `24415ce` (`156 passed, 0 failed`)

All 6 items from the `471ad44` review (`7.1`–`7.6`) were implemented and verified in `24415ce`:
- **7.1 (P1-1)**: `DuckDBRepository.query_route_stability_batch_list()` positional 1:1 batch stability + `MonitorPipeline.run_cycle()` alignment.
- **7.2 (P1-2 & P2-2b)**: Sticky `had_transport_error_since_reset`, proxy `502`/`504` transport detection, `ccxt.NetworkError` capture, and `ConnectivityGuard.last_wait_recovered` deadline-safe `run_loop()` exit.
- **7.3 (P1-3)**: `"USDD"` added to `multihop_sim.py:_USD_STABLE_SYMBOLS` and `pipeline.py:_USD_STABLES`.
- **7.4 (P2-1)**: Optional `AggregatorsConfig.trongrid_api_key` -> `TRON-PRO-API-KEY` header in `DexQuoteCollector`.
- **7.5 (P2-2a)**: `SchedulerConfig.failed_discovery_retry_minutes = 10.0` cooldown for failing chains in staggered discovery.
- **7.6 (P2-3)**: `README.md` synced.

---

## 8. Live 5-Cycle Probe Findings & Blocker Fixes (`24415ce` Probe Post-Mortem)

> **Probe Date**: `2026-11-29`
> **Baseline**: Commit `24415ce`
> **Empirical Results**: Two 5-cycle 7-chain direct-network probes (Probe A: `0.12 / 4 / 6 / 300`; Probe B: `0.02 / 3 / 5 / 180`) confirmed 7-chain reachability (Binance `1,293` verified mappings incl. `ETH/BNB/SOL/TRX/HyperEVM`; `321` active DEX tokens incl. Tron & `146` HyperEVM quotes; `26` SunSwap V2 quotes with zero TronGrid 403/429; `0/5` collector errors), but surfaced **5 concrete live blockers** that must be fixed before starting the 26h shadow run (Task 8 in the implementation plan):

### 8.1 Blocker 1 — Dead Jupiter v6 Endpoint (`collectors/dex_quote.py`, `pipeline.py`)
- **Empirical Evidence**: `https://quote-api.jup.ag/v6` is decommissioned (`27× httpx.ConnectError` + open breaker -> `0` live Solana quotes). Live verification confirms `https://lite-api.jup.ag/swap/v1/quote` returns HTTP `200` in `~3.7s` with the same `outAmount` response schema.
- **Contract**:
  - Update `DexQuoteCollector.__init__` default `jupiter_base_url: str = "https://lite-api.jup.ag/swap/v1"` (export `DEFAULT_JUPITER_BASE_URL = "https://lite-api.jup.ag/swap/v1"`).
  - Add optional `AggregatorsConfig.jupiter_base_url: str = "https://lite-api.jup.ag/swap/v1"` (wired in `MonitorPipeline.from_settings()`).
  - Update `FixturePipelineFactory._dex_quote_handler` in `pipeline.py` to accept `request.url.host in {"lite-api.jup.ag", "quote-api.jup.ag"}`.
  - Update `tests/unit/test_multihop_graph_and_sim.py` (`test_dex_quote_collector_fetch_pair_ladder`) to mock `https://lite-api.jup.ag/swap/v1/quote`.

### 8.2 Blockers 2 & 3 — Stage 0 LI.FI (`/v1/tokens`, 6.5MB / 114s) & CoinGecko (`/coins/list`, 1.42MB / 16.6s+) Timeouts (`mapping/sources.py`, `config.py`, `pipeline.py`)
- **Empirical Evidence**:
  - Single-shot `GET https://li.quest/v1/tokens?chains=1,1151111081099710,56,728126428,42161,8453,999` returns `25,303` tokens across all 7 chains (Tron `1,246`, HyperEVM `3,749`), but takes `114.2s` — whereas per-chain parallel requests finish in `~61s` (`eip155:1` alone is `2.4MB / 60.9s`). Hardcoded `timeout=30.0` at `pipeline.py:611` silently dropped the entire LI.FI token universe on every startup.
  - `GET https://api.coingecko.com/api/v3/coins/list?include_platform=true` (`1.42MB`) takes `16.6s` solo and exceeds hardcoded `timeout=30.0` (`pipeline.py:562`) under Stage 0 concurrency (`stage0_coingecko_coins_failed`).
- **Contract**:
  - Extend `SchedulerConfig` (`config.py` + `config/settings.example.yaml`):
    - `stage0_lifi_timeout_s: float = 180.0`
    - `stage0_coingecko_timeout_s: float = 90.0`
  - Extend `fetch_lifi_tokens` (`src/arb_monitor/mapping/sources.py`):
    ```python
    async def fetch_lifi_tokens(
        client: httpx.AsyncClient,
        chain_registry: ChainRegistry,
        enabled_chains: Sequence[str],
        base_url: str = "https://li.quest/v1",
        *,
        per_chain: bool = False,
        per_chain_timeout_s: float | None = None,
    ) -> list[RawLifiToken]:
    ```
    - Default `per_chain=False` preserves 100% compatibility with existing `respx.mock` tests (`tests/unit/test_mapping_builder.py`).
    - When `per_chain=True` and `len(chain_params) > 1`, issue one `GET {base_url}/tokens?chains={lifi_key}` per chain concurrently via `asyncio.gather(..., return_exceptions=True)` (wrapping each chain call in `asyncio.wait_for(..., timeout=per_chain_timeout_s)` when provided). If an individual chain fails or times out, log a warning and merge tokens from all succeeding chains (raising only if **every** chain fails).
  - In `MonitorPipeline._fetch_live_mappings()`:
    - Construct Stage 0 `httpx.AsyncClient`s with `httpx.Timeout(connect=15.0, read=budget_s, write=30.0, pool=30.0)` and align `asyncio.wait_for(..., timeout=budget_s)` to `stage0_lifi_timeout_s` (`180.0s`) and `stage0_coingecko_timeout_s` (`90.0s`).
    - Call `fetch_lifi_tokens(..., per_chain=True, per_chain_timeout_s=stage0_lifi_timeout_s)`.

### 8.3 Blocker 4 — `dex_quote` HTTP Connection Pool Saturation (`collectors/base.py`, `collectors/dex_quote.py`, `pipeline.py`)
- **Empirical Evidence**: `AbstractBaseCollector.create_httpx_client()` did not configure `httpx.Limits` (default `max_connections=100, max_keepalive_connections=20`, `pool` timeout `= timeout_s = 10s`). Under Probe B's 10-path Stage 2 fan-out, `kyberswap_quote` and `lifi_samechain_quote` each hit `24× httpx.PoolTimeout` despite both endpoints returning HTTP `200` in `~3.5s` via direct `curl`, inflating Probe B p95 to `~190s` and causing `0` live KyberSwap hits.
- **Contract**:
  - Extend `AbstractBaseCollector.__init__` with `max_connections: int = 100` and `max_keepalive_connections: int = 20`.
  - Update `AbstractBaseCollector.create_httpx_client()` to pass:
    - `limits=httpx.Limits(max_connections=self.max_connections, max_keepalive_connections=self.max_keepalive_connections, keepalive_expiry=30.0)`
    - `timeout=httpx.Timeout(self.timeout_s, pool=max(30.0, self.timeout_s * 3.0))`
  - Default `DexQuoteCollector.__init__` to `max_connections: int = 200`, `max_keepalive_connections: int = 40` (forwarded to `super().__init__`).

### 8.4 Blocker 5 — Hyperliquid `20s` Timeout & 5-Minute Retry Storm (`config/settings.example.yaml`, `collectors/cex_ccxt.py`)
- **Empirical Evidence**:
  - `hyperliquid`'s `spotMetaAndAssetCtxs` payload (`367KB`) takes `37.8s` live, consistently exceeding `timeout_s: 20.0` in `config/settings.example.yaml` (`preflight` timed out at `20s`).
  - Every 5-minute refresh cycle (Probe A cycles 3 & 5: `92.1s` / `90.5s` vs. `20.3s` / `21.4s` normal cycles) spent `~65s` burning `3 attempts × 20s` timeout retries on `hyperliquid` `load_markets()` / `fetch_currencies()`.
  - Furthermore, when `CEXCollector._maybe_refresh_wallet_status()` fails on timeout, `self._wallet_cache_ts` remained `None` / stale, causing repeated `3 × timeout_s` stalls on consecutive cycles.
- **Contract**:
  - Raise `hyperliquid.timeout_s` in `config/settings.example.yaml` from `20.0` to `50.0` (`> 37.8s` observed payload time).
  - In `CEXCollector._maybe_refresh_wallet_status()`, record `self._wallet_cache_ts = time.monotonic()` even when `fetch_currencies()` returns `None` / non-dict (after retries are exhausted) so a slow or failing venue backs off for `wallet_refresh_s` (`300s`) instead of stalling every 60s cycle.

### 8.5 Repo Hygiene & Live Calibration Guidance (`.gitignore`, `tests/unit/test_m1_credentials_and_noise_filter.py`)
- Add `config/settings.yaml` to `.gitignore` alongside `config/settings.local.yaml` (pinned in `test_gitignore_protects_local_settings_and_env`).
- Preserve `config/settings.example.yaml` threshold defaults (`multihop_coarse_spread_pct: 0.12`, `max_transform_hops: 4`, `max_total_legs: 6`, `max_cycle_gap_s: 300.0`) for full unit-test compatibility; document the live-calibrated overrides for git-ignored `config/settings.yaml` (`multihop_coarse_spread_pct: 0.02`, `max_transform_hops: 3`, `max_total_legs: 5`, keeping `max_cycle_gap_s: 300.0`).
