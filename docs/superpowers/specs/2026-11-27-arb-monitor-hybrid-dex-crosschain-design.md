# Web3 Cross-Venue Arbitrage Monitor — Hybrid Orderbook DEX Integration & Cross-Chain Hubs (Hyperliquid, Aster, Backpack)

> **Date**: `2026-11-27`
> **Repository**: `E:/arbitrage`
> **Baseline**: Phase 3 Milestone 1 accepted at commit `5e600d3` (`73 passed`)
> **Scope**: Integrate multi-chain hybrid CLOB DEXs (**Hyperliquid**, **Aster**, **Backpack**) as both spot trading venues and cross-chain conversion/transfer hubs inside the existing multi-hop arbitrage graph, and enable cross-chain deposit→withdraw pass-through across both Hybrid DEXs and traditional CEXs, while keeping the monitor strictly Read-Only and preserving all Phase 1–2 & M1 Parquet schemas and API contracts.

---

## 1. Intent & Why

Currently, `arb_monitor`'s Stage 1 multi-hop path graph ([path_graph.py](../../../src/arb_monitor/engine/path_graph.py)) supports only two cross-chain asset conversion mechanisms:

1. **Centralized Exchange (CEX) deposit/withdrawal** (`ONCHAIN_DEPOSIT` / `ONCHAIN_WITHDRAW`) across 4 traditional CEXs (`binance`, `okx`, `gate`, `mexc`) — and even there, `path_graph.py:742` currently prunes all direct `ONCHAIN_DEPOSIT -> ONCHAIN_WITHDRAW` cross-chain pass-through transfers without an intermediate trade.
2. **On-chain cross-chain bridges** (`CROSSCHAIN_BRIDGE`) via a single aggregator (`lifi`).

In 2025–2026 markets, **Hybrid Orderbook (CLOB) DEXs** — notably **Hyperliquid**, **Aster**, and **Backpack** — have become major spot liquidity venues *and* fast multi-chain deposit/withdrawal hubs (spanning Solana, Arbitrum, BNB Chain, Ethereum, Base, and HyperEVM). Adding them and unlocking cross-chain pass-through transfers delivers four high-value route classes:

- **AMM DEX ↔ Hybrid CLOB DEX** (e.g., Raydium/Uniswap/PancakeSwap ↔ Hyperliquid / Aster / Backpack)
- **CEX ↔ Hybrid CLOB DEX** & **Hybrid DEX ↔ Hybrid DEX** (e.g., Binance/OKX ↔ Hyperliquid/Aster/Backpack)
- **Hybrid DEX as a Cross-Chain Conversion Hub** (e.g., `Chain A -> ONCHAIN_DEPOSIT -> Backpack / Aster / Hyperliquid -> (optional spot trade) -> ONCHAIN_WITHDRAW -> Chain B`)
- **Cross-Chain Pass-Through on Both Hybrid DEXs and CEXs** (e.g., `Chain A -> ONCHAIN_DEPOSIT(venue, chain_a) -> ONCHAIN_WITHDRAW(venue, chain_b) -> Chain B` whenever `chain_a != chain_b` and both deposit/withdraw channels are enabled).

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
1. **First-Class Hybrid CLOB DEX Configuration (`venue_class: HYBRID_DEX`)**:
   - Extend `CEXVenueConfig` with backward-compatible `venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"`, `requires_auth: bool = True`, optional per-venue transfer latency overrides (`default_deposit_s`, `default_withdraw_s`), and optional `hourly_withdraw_cap_usd`.
   - Ship `hyperliquid`, `aster`, and `backpack` in `config/settings.example.yaml` with `enabled: true`, `venue_class: "HYBRID_DEX"`, `requires_auth: false`, and `coingecko_exchange_id: null` (preventing CoinGecko Step 2 fallback from fabricating phantom unverified chains).
2. **Keyless, Read-Only CCXT Spot Collection with Venue-Specific Safety Guards**:
   - Leverage `ccxt 4.5.53`'s built-in public spot support for `hyperliquid`, `aster`, and `backpack` with zero private keys and zero API keys required.
   - Explicitly guard `CEXCollector`:
     - Never pass `apiKey`/`secret`/`password` to CCXT when `cfg.requires_auth is False` (preventing `ccxt.aster.sign_in()` from raising `NotSupported` if stray env vars exist).
     - Pass `params={"type": "spot"}` on `fetch_tickers` for venues that mix perps/spot when unparameterized (`hyperliquid`, `aster`), with safe fallback to zero-arg `fetch_tickers()` for mock stubs.
     - Handle venues whose CCXT `fetch_trades()` requires private auth (`hyperliquid` raises `ArgumentsRequired` in keyless mode): compute Stage 2 `vol_15m_usd` via public `fetch_ohlcv(symbol, "15m", limit=2)` when `fetch_trades` is unsupported/unauthenticated, and preserve Stage 1's `CoarseQuote.vol_15m_usd` fallback rather than overwriting with `0.0` if neither succeeds.
3. **Contract-Verified Hybrid DEX Multi-Chain Network Enrichment (`mapping/hybrid_dex_networks.py`)**:
   - Extend `RawCEXCurrencyNetwork` with `wallet_status_verified: bool = True` so `AssetMappingBuilder` preserves exact verification truth instead of unconditionally stamping `True` on synthesized networks.
   - **Backpack**: Consume `ccxt.backpack.fetch_currencies()` directly via `parse_ccxt_currencies()` (`wallet_status_verified=True` from live `/api/v1/assets` per-chain `depositEnabled`, `withdrawEnabled`, `withdrawalFee`, `minimumWithdrawal`, `contractAddress`).
   - **Hyperliquid**: Enrich `spotMeta` (`fetch_currencies()` + `load_markets()`):
     - Emit `eip155:999` (**HyperEVM**) records whenever `evmContract` is present (`wallet_status_verified=True`, `withdraw_fee=0.0`, ~5s L1 core↔EVM transfer).
     - Emit `eip155:42161` (**Arbitrum**) record for `USDC` (`withdraw_fee=1.0`, `min_withdraw=5.0`, `wallet_status_verified=True`; Stage 0 completeness).
     - Map **Unit Protocol** wrapped cross-chain spot tokens (`fullName` starting with `"Unit "`) strictly via a contract-verified `HYPERLIQUID_UNIT_BRIDGE_ASSETS` registry (never ticker-only joins), aligning `currency_code` with CCXT's exact unified spot market base symbol (`market["baseName"] -> market["base"]`).
   - **Aster**: Enrich Spot V3 (`sapiPublicGetV3ExchangeInfo` via `load_markets()` + `fetch_currencies()`):
     - Resolve explicit `baseAssetAddress` fields on Spot V3 markets against verified `cg_coins` / `lifi_tokens` contracts across Aster's supported chains (`eip155:56`, `eip155:42161`, `eip155:1`, `solana:mainnet`).
     - Emit multi-chain hub network records (`USDT`, `USDC`, `BNB`, `ETH`, `SOL`) across Aster's supported chains using verified `chain_registry.yaml` hub contracts.
     - Mark Aster's synthesized multi-chain network records **`wallet_status_verified=False`** (since Aster's public CCXT endpoints do not expose live deposit/withdraw switches or per-chain fees), so unverified Aster transfer paths surface `UNVERIFIED_WALLET_STATUS` and require pre-trial verification instead of auto-qualifying for `TIER_A_TRIAL_EXEC`.
4. **HyperEVM Chain Registration (`config/chain_registry.yaml`)**:
   - Register `eip155:999` (`HyperEVM`) in `config/chain_registry.yaml` with canonical `quote_token` (`USDC`) and `hub_tokens` (`USDC`, `HYPE`, `WHYPE`). Keep `enabled_chains` in `settings.example.yaml` unchanged by default (`solana`, `base`, `arbitrum`, `bsc`); operators opt into HyperEVM DEX polling by adding `"eip155:999"`.
5. **Cross-Chain Pass-Through Graph Rules, Vault Cap Enforcement & Report Isolation**:
   - In `path_graph.py`:
     - Relax the DFS pruning rule at line 742 to allow cross-chain pass-through `ONCHAIN_DEPOSIT(chain_a) -> ONCHAIN_WITHDRAW(chain_b)` whenever **`prev.chain_id != edge.chain_id`** across **both `HYBRID_DEX` and traditional `CEX`** venues, while still pruning same-chain round-trips (`prev.chain_id == edge.chain_id`).
     - Keep USD stablecoins (`USDT`, `USDC`, etc.) collapsed in `_ANCHOR_NODE` (cross-chain transfer edges apply to non-USD hubs like `SOL`, `ETH`, `BNB` and target tokens; no `_ANCHOR_NODE` redesign).
     - Support per-venue/per-chain transfer latency overrides (`venue_transfer_timings`).
   - In `pipeline.py` / `scoring.py` / `capacity_calc.py`:
     - Enforce `hourly_withdraw_cap_usd` (e.g., Aster `$100,000`) as a **hard cap** on `optimal_capital_usd` / `max_viable_capital_usd` when a path withdraws through a capped venue, and annotate `guard_note` on the withdraw leg.
   - In `pipeline.py` + `diagnostics/preflight.py` + `diagnostics/report.py`:
     - `preflight.py`: expose `venue_class` and `requires_auth`; skip missing-key warnings and credential requirements in `--strict` for `requires_auth=False` venues; count live verified networks via `parse_ccxt_currencies + enrich_hybrid_dex_networks` (plus live spot market count fallback for Aster's `wallet_status_verified=False` records so `--strict` verifies live connectivity cleanly).
     - `report.py`: embed `"venue_class"` inside each venue entry in `cycle_telemetry.wallet_verified_json` (zero Parquet schema change). Evaluate `M1ExitGateStatus.wallet_coverage_ok` (`>= 3` venues `>= 80%`) **strictly over traditional `venue_class == "CEX"` venues** (defaulting legacy entries without `venue_class` to `"CEX"`), while displaying both `CEX` and `HYBRID_DEX` coverage in Section 2 of the Markdown report.

### Non-Goals
- **Perpetual / Funding-Rate / Basis Arbitrage**: Perp-only DEXs (`apex`, `paradex`, `lighter`, `woofipro`) and perp markets (`:`-suffixed symbols) remain out of scope.
- **Native Cross-Chain AMM / Solver Bridges**: Adding `THORChain`, `Chainflip`, `Relay`, or `Across` as `CROSSCHAIN_BRIDGE` alternatives to LI.FI is deferred to a separate follow-up.
- **Splitting `_ANCHOR_NODE` into per-venue USD balances**: USD stablecoins stay collapsed in `_ANCHOR_NODE`.
- **Authenticated Trade Execution / Signing**: Zero private keys, zero agent wallet signing, zero deposit/withdrawal execution.

### Anti-Goals
- **NEVER** break existing Parquet schemas (`coarse_quotes`, `verified_anomalies`, `candidate_packets`, `cycle_telemetry`) or existing `Literal["CEX", "DEX"]` contracts.
- **NEVER** join Hybrid DEX assets to on-chain tokens by ticker symbol alone, or let CoinGecko Step 2 fallback fabricate phantom deposit/withdraw chains for `HYBRID_DEX` venues.
- **NEVER** allow keyless `HYBRID_DEX` venues to artificially inflate or auto-pass the `>= 3 CEXs >= 80% verified` M1 Exit Gate.
- **NEVER** require L1 private keys or install new packages in `conda alpha311`.

---

## 3. Architectural Approaches Considered

### Approach A (Selected): Unified Orderbook Collector + `venue_class: HYBRID_DEX` + Pluggable Network Enrichment
- **Design**: Treat Hyperliquid, Aster, and Backpack as `venue_class = "HYBRID_DEX"` entries in the existing orderbook venue pipeline (`CEXVenueConfig` / `CEXCollector`), reusing CCXT rate-limiting, circuit breakers, L2 orderbook walking (`walk_orderbook`), `Stage2EdgeCache`, and `path_graph.py` transfer/trading edges. Add `src/arb_monitor/mapping/hybrid_dex_networks.py` to normalize/enrich Hyperliquid (`spotMeta`) and Aster (`sapi` Spot V3) multi-chain networks alongside Backpack's native CCXT `networks`.
- **Trade-offs**: Zero Parquet/API schema breakage; zero duplicated L2 book/retry/cache code; immediate participation in all 2–4 hop routes (`AMM ↔ Hybrid`, `CEX ↔ Hybrid`, `Hybrid ↔ Hybrid`, `Chain A -> Hybrid/CEX -> Chain B`). Minor semantic compromise: underlying `venue_type` and `LegKind` remain `"CEX"` / `"CEX_SPOT_BUY"` / `"ONCHAIN_DEPOSIT"` while `venue_class` carries the `"HYBRID_DEX"` distinction in config, preflight, telemetry JSON, and reports.

### Approach B (Rejected): Separate First-Class `HYBRID_DEX` Domain Hierarchy
- **Design**: Add `venue_type = "HYBRID_DEX"`, standalone REST collectors bypassing CCXT, and four new `LegKind` values (`HYBRID_DEX_BUY`, `HYBRID_DEX_SELL`, `HYBRID_DEX_DEPOSIT`, `HYBRID_DEX_WITHDRAW`).
- **Trade-offs**: Cleaner enum naming, but forces high-risk refactors across `models/*`, `storage/sink.py`, `path_graph.py`, `simulator.py`, `scoring.py`, `pipeline.py`, `ui/*`, and downstream M3/M4 handoff contracts while duplicating battle-tested CCXT orderbook & guard logic.

**Decision**: User selected **Approach A**, plus opening cross-chain `ONCHAIN_DEPOSIT -> ONCHAIN_WITHDRAW` pass-through for both `HYBRID_DEX` and `CEX`, conservative `wallet_status_verified=False` for Aster's synthesized records, and hard-capping optimal capital by `hourly_withdraw_cap_usd`.

---

## 4. Detailed Component Contracts

### 4.1 Config & Chain Registry (`src/arb_monitor/config.py`, `config/settings.example.yaml`, `config/chain_registry.yaml`)
- Extend `CEXVenueConfig`:
  ```python
  venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"
  requires_auth: bool = True
  default_deposit_s: int | None = None
  default_withdraw_s: int | None = None
  hourly_withdraw_cap_usd: float | None = None
  ```
- In `hydrate_cex_credentials_from_env(...)`:
  - Only hydrate `ARB_MONITOR_CEX_{VENUE}_*` env vars when `cex.requires_auth is True`.
- Add to `config/settings.example.yaml` under `cexs:` (all `enabled: true`, `venue_class: "HYBRID_DEX"`, `requires_auth: false`, `coingecko_exchange_id: null`):
  - `hyperliquid`: `ccxt_id: "hyperliquid"`, `taker_fee: 0.0007`, `default_deposit_s: 60`, `default_withdraw_s: 90`, `rate_limit_rps: 5.0`, `timeout_s: 20.0`.
  - `aster`: `ccxt_id: "aster"`, `taker_fee: 0.001`, `default_deposit_s: 60`, `default_withdraw_s: 120`, `hourly_withdraw_cap_usd: 100000.0`, `rate_limit_rps: 5.0`, `timeout_s: 20.0`.
  - `backpack`: `ccxt_id: "backpack"`, `taker_fee: 0.001`, `default_deposit_s: 45`, `default_withdraw_s: 60`, `rate_limit_rps: 5.0`, `timeout_s: 20.0`.
- Update `tests/unit/test_models_and_chain_normalizer.py` (which previously asserted all enabled `cexs` == 4 traditional CEXs) to assert `[c.id for c in settings.cexs if c.enabled and c.venue_class == "CEX"] == ["binance", "okx", "gate", "mexc"]` and `[c.id for c in settings.cexs if c.enabled and c.venue_class == "HYBRID_DEX"] == ["hyperliquid", "aster", "backpack"]`. *(Engineering call — flagged for user check.)*
- Add `"eip155:999"` (`HyperEVM`) to `config/chain_registry.yaml` with `aliases: ["HYPEREVM", "HYPERLIQUID", "HYPERLIQUID-EVM", "HYPERLIQUID_EVM", "HYPE"]`, `dexscreener_id: "hyperevm"`, `geckoterminal_id: "hyperevm"`, `goplus_chain_id: "999"`, `lifi_chain_id: 999`, `estimated_withdraw_s: 5`, `estimated_deposit_s: 5`, `estimated_swap_s: 3`, `mev_public_mempool: false`, and canonical `quote_token` (`USDC`) + `hub_tokens` (`USDC`, `HYPE`, `WHYPE`).

### 4.2 Collector Keyless, Spot-Mode & Public 15m Turnover Guards (`src/arb_monitor/collectors/cex_ccxt.py`, `src/arb_monitor/pipeline.py`)
- In `CEXCollector._build_ccxt_client(cfg)`:
  - Only attach `apiKey`, `secret`, `password` when `cfg.requires_auth is True`.
- In `CEXCollector.fetch_coarse_quotes(...)`:
  - For `cfg.ccxt_id in ("hyperliquid", "aster")`, invoke `self._exchange.fetch_tickers(params={"type": "spot"})` (falling back to zero-arg `self._exchange.fetch_tickers()` on `TypeError` for lightweight test stubs).
- In `CEXCollector.fetch_raw_orderbook_and_vol15m(...)`:
  - Add a guarded 15m turnover helper `_fetch_vol15m_usd_guarded(symbol, quote_usd_rate, cutoff_ms) -> float | None`:
    - For `cfg.ccxt_id == "hyperliquid"`, skip `fetch_trades` (which calls private `userFills` and raises `ArgumentsRequired` in `ccxt 4.5.53`) and directly query public `fetch_ohlcv(symbol, "15m", limit=2)` to compute recent 15m USD volume (`close * base_volume * quote_usd_rate` from the latest candle(s) within the 15m window).
    - For other venues, call `fetch_trades(symbol)` first; if it raises `(ccxt.ArgumentsRequired, ccxt.AuthenticationError, ccxt.NotSupported)`, fall back to `fetch_ohlcv(symbol, "15m", limit=2)` without tripping the circuit breaker.
    - Return `None` (instead of `0.0`) when neither `fetch_trades` nor `fetch_ohlcv` yields turnover data; in `fetch_raw_orderbook_and_vol15m`, keep the existing `float` return signature (`0.0` when `None`) while exposing `last_vol15m_verified: bool` (or returning `None` internally / preserving Stage 1 `CoarseQuote.vol_15m_usd` in `pipeline.py` when `vol_15m_usd <= 0.0` and `last_vol15m_verified is False`) so missing trade history never falsely zeros out turnover and blocks `TIER_A`. *(Engineering call — flagged for user check.)*
- In `CEXCollector._maybe_refresh_wallet_status()`:
  - When `cfg.ccxt_id in ("hyperliquid", "aster")` and `fetch_currencies_guarded()` returns entries with `networks: None`, hydrate `_wallet_cache` / `_wallet_network_states` via `enrich_hybrid_dex_networks(...)` (propagating `verified=net.wallet_status_verified`).

### 4.3 Hybrid DEX Network Enrichment & Mapping Hygiene (`src/arb_monitor/mapping/sources.py`, `src/arb_monitor/mapping/hybrid_dex_networks.py`, `src/arb_monitor/mapping/builder.py`)
- Add `wallet_status_verified: bool = True` to `RawCEXCurrencyNetwork` (`sources.py`).
- In `AssetMappingBuilder.build_mappings()` (`builder.py:187`), set `wallet_status_verified=net.wallet_status_verified` instead of hardcoded `True` (fully backward-compatible since `RawCEXCurrencyNetwork.wallet_status_verified` defaults to `True`).
- In `MonitorPipeline._fetch_live_mappings()`:
  - Skip CoinGecko exchange ticker fetches for venues with `venue_class == "HYBRID_DEX"` (and `coingecko_exchange_id is None`), preventing Step 2 fallback from fabricating phantom chains. *(Engineering call — flagged for user check.)*
  - Invoke `enrich_hybrid_dex_networks(...)` alongside `parse_ccxt_currencies(...)`.
- Pure module `src/arb_monitor/mapping/hybrid_dex_networks.py`:
  - `enrich_hybrid_dex_networks(venue_id: str, ccxt_id: str, currencies_payload: dict[str, Any] | None, markets_payload: dict[str, Any] | None, chain_registry: ChainRegistry, *, cg_coins: Sequence[RawCoinGeckoCoin] = (), lifi_tokens: Sequence[RawLifiToken] = ()) -> list[RawCEXCurrencyNetwork]`
  - Behavior per `ccxt_id`:
    1. **`backpack`**: returns `[]` (`parse_ccxt_currencies()` already extracts Backpack's live multi-chain `networks` with `wallet_status_verified=True`).
    2. **`hyperliquid`**:
       - Builds `raw_token_name -> ccxt_base_symbol` from `markets_payload` (`market["baseName"] -> market["base"]`) so Unit wrapped tokens map to the exact CCXT ticker symbol.
       - Parses `currencies_payload` (`entry["info"]`):
         - If `evmContract` is present (supports both `str` address and `dict` `{"address": "0x...", "evm_extra_wei_decimals": int}`), emits `RawCEXCurrencyNetwork` on `eip155:999` (`withdraw_fee=0.0`, `min_withdraw=0.0`, `wallet_status_verified=True`).
         - For `USDC`: emits `RawCEXCurrencyNetwork` on `eip155:42161` using `chain_registry`'s Arbitrum USDC contract (`decimals=6`, `withdraw_fee=1.0`, `min_withdraw=5.0`, `wallet_status_verified=True`).
         - For **Unit Protocol** wrapped assets (`fullName` starting with `"Unit "`): resolves strictly via contract-verified `HYPERLIQUID_UNIT_BRIDGE_ASSETS` (e.g., `USOL -> solana:mainnet WSOL`, `UETH -> eip155:1 WETH`, `UFART -> solana:mainnet`, `UPUMP -> solana:mainnet` with explicit verified addresses and Unit bridge fees/minimums, `wallet_status_verified=True`). Unknown Unit tokens without a verified contract are skipped.
    3. **`aster`**:
       - Supported multi-chain deposit/withdraw networks: `ASTER_SUPPORTED_CHAINS = ("eip155:56", "eip155:42161", "eip155:1", "solana:mainnet")`.
       - From Spot V3 markets (`market.get("spot") is True` and `":" not in sym`): if `info.get("baseAssetAddress")` is non-empty, match exact normalized contract address against `(cg_coins, lifi_tokens)` across `ASTER_SUPPORTED_CHAINS` to emit `RawCEXCurrencyNetwork` with `wallet_status_verified=False`.
       - For canonical multi-chain hubs (`USDT`, `USDC`, `BNB`, `ETH`, `SOL`) active on Aster Spot V3, emit `RawCEXCurrencyNetwork` on each chain in `ASTER_SUPPORTED_CHAINS` where `chain_registry` defines that hub's canonical contract address, with **`wallet_status_verified=False`**.

### 4.4 Path Graph Cross-Chain Pass-Through, Transfer Timing & Hourly Withdraw Cap (`src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/pipeline.py`)
- In `discover_multihop_paths(...)` (`path_graph.py`):
  - Add optional `venue_transfer_timings: dict[tuple[str, str | None], tuple[int, int]] | None = None` (maps `(venue_name, chain_id)` or `(venue_name, None)` to `(withdraw_s, deposit_s)`).
    - Look up `(m.venue_name, m.chain_id)` first, then `(m.venue_name, None)`, then `chain_info.estimated_withdraw_s / estimated_deposit_s`.
    - Pipeline populates `("hyperliquid", "eip155:999"): (5, 5)` plus per-venue `(cfg.default_withdraw_s, cfg.default_deposit_s)` from `settings.cexs`.
  - Relax line 742–743 DFS pruning:
    ```python
    if prev.kind == "ONCHAIN_DEPOSIT" and edge.kind == "ONCHAIN_WITHDRAW":
        if prev.chain_id == edge.chain_id:
            continue
    ```
    This enables direct cross-chain pass-through `ONCHAIN_DEPOSIT(chain_a) -> ONCHAIN_WITHDRAW(chain_b)` (`chain_a != chain_b`) for **both `HYBRID_DEX` and traditional `CEX`** venues while still pruning useless same-chain round-trips!
  - USD stablecoins remain collapsed in `_ANCHOR_NODE`.
- In `pipeline.py` (Stage 2 capacity & handoff construction):
  - Compute `venue_withdraw_caps = {c.id: c.hourly_withdraw_cap_usd for c in self.settings.cexs if c.hourly_withdraw_cap_usd is not None}`.
  - For any candidate path containing an `ONCHAIN_WITHDRAW` leg whose `leg.venue` is in `venue_withdraw_caps`:
    - Hard-cap `optimal_capital_usd` and `max_viable_capital_usd` at `min(cap, existing_value)` (recomputing `expected_net_profit_usd` if `optimal_capital_usd` is reduced, or clamping ladder tiers above `cap` before selecting optimal capital!).
    - Append `f"hourly_withdraw_cap_usd={cap:.0f}"` to the withdraw leg's `guard_note` and add `"VENUE_HOURLY_WITHDRAW_CAP"` to `risk_profile.execution_risk_flags` if unconstrained optimal capital exceeded `cap`.

### 4.5 Diagnostics & M1 Exit Gate Preservation (`src/arb_monitor/diagnostics/preflight.py`, `src/arb_monitor/diagnostics/report.py`, `src/arb_monitor/pipeline.py`)
- `VenuePreflightStatus`: add backward-compatible `venue_class: Literal["CEX", "HYBRID_DEX"] = "CEX"` and `requires_auth: bool = True`.
- `run_preflight(...)`:
  - Only emit missing API key/secret warnings when `cex.enabled and cex.requires_auth`.
  - In online mode, fetch both `fetch_currencies_guarded()` and `load_markets_guarded()`; compute `live_currencies_verified` from `parse_ccxt_currencies(...) + enrich_hybrid_dex_networks(...)` (with fallback to active spot market count for keyless venues whose networks are synthesized).
- `_strict_passed(...)`:
  - Require `has_api_key and has_api_secret` only when `v.requires_auth is True`. For `requires_auth is False` (`HYBRID_DEX`), require `v.error is None` and (when online) `(v.live_currencies_verified or 0) > 0`.
- `pipeline.py` + `diagnostics/report.py`:
  - In `pipeline.py`, include `"venue_class": venue_class` inside each venue dict of `wallet_verified_json` (e.g., `{"binance": {"verified": 90, "total": 100, "ratio": 0.9, "venue_class": "CEX"}, "backpack": {"verified": 40, "total": 40, "ratio": 1.0, "venue_class": "HYBRID_DEX"}}`). Zero Parquet schema change!
  - In `report.py`:
    - Preserve `"venue_class"` in `_compute_wallet_coverage(...)` (merging from `telemetry_rows`'s `wallet_verified_json` when reading `asset_mapping.parquet`, defaulting to `"CEX"` for legacy rows without `venue_class`).
    - Compute `M1ExitGateStatus.wallet_coverage_ok` strictly over venues where `stats.get("venue_class", "CEX") == "CEX"`, so keyless `HYBRID_DEX` venues NEVER inflate or auto-pass the `>= 3 CEXs >= 80% verified` gate.
    - Render a `Class` column (`CEX` / `HYBRID_DEX`) in Section 2 of `render_shadow_report_markdown()`.

---

## 5. Review Focus & Mandatory Verification Boundaries

1. **Zero Private Keys / Aster Keyless Guard**: Even if `ARB_MONITOR_CEX_ASTER_API_KEY="leaked"` is set in env, `hydrate_cex_credentials_from_env` MUST NOT inject it when `requires_auth=False`, and `CEXCollector` MUST NOT pass `apiKey`/`secret` to CCXT when `requires_auth=False`.
2. **Hyperliquid Keyless Stage 2 Turnover**: Calling `fetch_raw_orderbook_and_vol15m` on a Hyperliquid collector whose `fetch_trades` raises `ccxt.ArgumentsRequired` MUST NOT trip the circuit breaker and MUST fall back cleanly to `fetch_ohlcv("15m")` (or preserve Stage 1 `vol_15m_usd` instead of zeroing to `0.0`).
3. **No Ticker-Only Joins / No CoinGecko Phantom Chains**: Hyperliquid Unit tokens or Aster spot tokens without a contract-verified address MUST NOT generate `VenueAssetMapping` rows, and `HYBRID_DEX` venues MUST NOT enter CoinGecko Step 2 chain fabrication.
4. **Cross-Chain Pass-Through (`DEPOSIT(c1) -> WITHDRAW(c2)`) vs. Same-Chain Pruning**: `discover_multihop_paths` MUST discover `DEX(Solana) -> ONCHAIN_DEPOSIT(aster/backpack/binance) -> ONCHAIN_WITHDRAW(aster/backpack/binance, BSC) -> DEX(BSC)` while STILL pruning same-chain `ONCHAIN_DEPOSIT(Solana) -> ONCHAIN_WITHDRAW(Solana)`.
5. **Aster Conservative Verification & Withdraw Cap**: Aster synthesized networks carry `wallet_status_verified=False` (preventing unverified auto-promotion to `TIER_A_TRIAL_EXEC`), and paths withdrawing through a venue with `hourly_withdraw_cap_usd` have `optimal_capital_usd <= hourly_withdraw_cap_usd` with a leg `guard_note`.
6. **M1 Exit Gate Non-Inflation**: In `generate_shadow_run_report`, 3 `HYBRID_DEX` venues at 100% verified + 0 traditional CEXs verified MUST yield `wallet_coverage_ok == False` and `exit_gate.passed == False`.

---

## 6. What Is Left to the Builder

- Exact list of verified Unit Protocol contract addresses beyond the core `USOL` / `UETH` / `UFART` / `UPUMP` entries in `HYPERLIQUID_UNIT_BRIDGE_ASSETS` (extensible dict in `hybrid_dex_networks.py`).
- Exact formatting of the `Class` column in `preflight.py`'s Rich terminal table and `README.md` documentation layout.
