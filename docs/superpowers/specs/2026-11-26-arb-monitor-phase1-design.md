# Web3 Cross-Venue Arbitrage Monitor & AI Anomaly Analyst (Phase 1) — Architecture Design

> **Date**: `2026-11-26`
> **Repository**: `d:/alphaonline/arb-monitor` (standalone Git repository, excluded from parent `d:/alphaonline` via `.git/info/exclude`)
> **Canonical Spec**: [docs/SPEC.md](../../SPEC.md)
> **Execution Split**: Carbon (`Gemini 4 Carbon High`) authors design/plan and performs per-task + final code reviews; `agy-b --model gemini-4-hydrogen-high` executes TDD tasks in `conda alpha311`.

---

## 1. Intent & Why

Small-capital Web3 cross-venue arbitrage (`$100–$5,000`) exhibits frequent apparent spreads > 20% across CEXs, multi-chain DEXs, and cross-chain bridges, yet the majority of naive alerts fail in practice due to seven structural pitfalls:
1. **API rate-limit collapse** when polling L2 orderbooks, DEX aggregator quotes, bridge quotes, and GoPlus security across thousands of pairs every minute.
2. **Cross-venue naming & unit mismatches** (`ETH`/`ERC20` vs `eip155:1`, `1000PEPE` lot multipliers, `USDC` vs `USDC.e` bridged tokens, non-USD quote currencies).
3. **Small-capital fixed/implicit fee erosion** (CEX fixed withdrawal fees, `min_withdraw` thresholds, EVM buy/sell/transfer taxes, Solana Token-2022 `transfer_fee`).
4. **Storage write contention & small-file explosion** from concurrent DuckDB writes or 1,440 daily Parquet fragments.
5. **LLM token burn & alert storms** when wallet-suspended traps persist for hours.
6. **Regional proxy & tail-latency head-of-line blocking** when a single exchange hangs or returns HTTP 429.
7. **Non-deterministic online testing** blocking automated TDD verification.

Phase 1 builds an **observation-only**, high-coverage data & anomaly intelligence platform that deterministically computes net capital-flow returns, logs **both actionable opportunities and rejected traps** into Hive-partitioned Parquet, and invokes an LLM risk auditor only for state-gated, net-profitable anomalies.

---

## 2. Goals, Non-Goals & Anti-Goals

### 2.1 Goals
- **G1 (Deterministic Quantitative Core)**: Implement 100% I/O-free pure functions for USD/multiplier normalization, Stage 1 coarse scanning (`>= 15%`), Stage 2 exact token-flow net spread simulation across `L = [$100, $250, $500, $1000, $2500, $5000]`, capacity sweet-spot profiling, and 60-minute persistence/decay/turnover metrics.
- **G2 (Anti-Scam Stage 0 Asset Alignment)**: Normalize chain aliases to CAIP-2 (`eip155:1`, `eip155:56`, `eip155:42161`, `eip155:8453`, `solana:mainnet`) and align CEX/DEX/bridge tokens **strictly via verified contract addresses** (CCXT `fetch_currencies`, CoinGecko platforms, LI.FI tokens)—never by bare ticker symbol.
- **G3 (Fault-Isolated Two-Stage Funnel & Hybrid Storage)**: Converge initial default configuration on **4 CEXs (`binance`, `okx`, `gate`, `mexc`) + 4 low-gas chains (`solana:mainnet`, `eip155:8453`, `eip155:42161`, `eip155:56`)** with per-venue proxy routing, `aiolimiter` token buckets, `asyncio.wait_for` timeouts, circuit breakers, single-writer buffered Hive Parquet flushing, and DuckDB analytical queries that seamlessly union flushed Parquet with active in-memory buffer snapshots.
- **G4 (Complete False-Positive Audit Trail + Cooldown-Gated AI Analyst)**: Persist **every** Stage 2 evaluation to `verified_anomalies` (including GoPlus hard-rejected `TRAP` rows and sub-20% / cooldown-suppressed `SKIPPED` rows), gate LLM calls behind `AnomalyFSM` (`30m` cooldown, `10%` spread-shift override), enforce `AIDiligenceResult` Pydantic validation with safe fallback (`UNCERTAIN`), and format Telegram/Feishu Markdown alert cards.
- **G5 (Deterministic Offline Dry-Run & Live Scheduler)**: Ship `python -m arb_monitor.main` supporting `--once`, `--dry-run`, and `--config`, backed by recorded fixture suites covering normal pairs, `1000PEPE`, honeypot/high-tax tokens, paused-wallet traps, and genuine `> 20%` net arbitrage opportunities.

### 2.2 Non-Goals
- No order placement, wallet signing, withdrawal initiation, or private-key storage.
- No mempool MEV / sub-second atomic arbitrage; target horizon is minute-to-hour structural dislocations (`>= 2` consecutive minutes).
- No web dashboard or database server deployment in Phase 1 (local Parquet + ephemeral DuckDB + webhook push only).

### 2.3 Anti-Goals
- **NEVER** allow LLM prompts or outputs to compute or override raw/net spreads, fees, capacities, or stability numbers.
- **NEVER** join CEX and DEX assets by `symbol` when contract addresses are missing or mismatched, and never merge native vs. bridged tokens (`USDC` vs `USDC.e`).
- **NEVER** upgrade or downgrade pre-locked packages in shared `conda alpha311` (`numpy 2.0.2`, `pandas 2.2.3`, `polars 1.36.1`, `pyarrow 17.0.0`, `ccxt 4.5.53`, `xbx-py11 0.1.23`, `pydantic 2.11.7`, `httpx 0.27.2`).
- **NEVER** touch or commit into the parent `d:/alphaonline` repository.

---

## 3. Architectural Approaches Considered

### Approach A (Selected): Hexagonal Pure-Core + Buffered Arrow/Parquet Union Store + Direct `httpx` LLM Adapter
- **Structure**:
  - `models/` + `engine/` + `state/` are 100% pure synchronous Python (`Pydantic v2`, `Decimal`/`float` math, zero network/disk I/O).
  - `collectors/` encapsulate `ccxt.async_support` and `httpx.AsyncClient` behind `AbstractBaseCollector` (per-connector `AsyncLimiter`, timeout, retry on transient 5xx/429, consecutive-failure circuit breaker, per-venue proxy).
  - `storage/sink.py` (`BufferedParquetSink`) buffers rows in memory and flushes atomic `.parquet.tmp -> .parquet` Hive partitions on `max_rows` / `flush_interval_seconds` / shutdown. `storage/repository.py` opens an ephemeral in-memory `duckdb` connection that unions on-disk Hive Parquet files (when present) with an Arrow snapshot of unflushed `BufferedParquetSink` rows—giving real-time minute accuracy without 1,440 tiny Parquet files/day or DuckDB file locks.
  - `ai/analyst.py` speaks OpenAI-compatible (`/v1/chat/completions`) and Anthropic (`/v1/messages`) JSON/tool protocols directly via `httpx.AsyncClient`, avoiding extra SDK dependency churn in `alpha311` and enabling uniform `respx` HTTP testing.
- **Trade-offs**: Slightly more explicit schema glue in `repository.py` and `analyst.py` (~60 lines), in exchange for zero file-lock risk, zero dependency conflict with `alpha311`, and 100% deterministic offline testability.

### Approach B (Rejected): Persistent Read-Write DuckDB `.db` File + Per-Minute Disk Flush
- **Why Rejected**: DuckDB single-process write locks break concurrent CLI inspection while the daemon runs, and flushing Parquet every 60s creates 1,440 files/table/day.

### Approach C (Rejected): Collector-Embedded Spread Filtering + Heavyweight `openai`/`anthropic` SDKs
- **Why Rejected**: Couples HTTP pagination/rate-limiting with fee math (breaking pure unit testing) and risks upgrading `pydantic`/`httpx`/`anyio` inside the shared `alpha311` environment.

---

## 4. Binding Design Decisions & Spec Rulings

1. **Workspace & Packaging**:
   - Standalone Git repository at `d:/alphaonline/arb-monitor` using `src/` layout (`pyproject.toml` with `setuptools`, `pythonpath = ["src"]` in pytest config so tests run cleanly via `PYTHONPATH=src` or editable metadata without altering `alpha311` global packages).
   - Standard test command on Windows:
     ```powershell
     $env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest
     ```

2. **Initial Venue & Chain Convergence (`config/settings.example.yaml` & `config/chain_registry.yaml`)**:
   - `chain_registry.yaml` registers 5 canonical CAIP-2 chains and all common vendor network aliases:
     - `eip155:1` (`ETH`, `ERC20`, `ETHEREUM`, `ETH-ERC20`, `MAINNET`)
     - `eip155:56` (`BSC`, `BEP20`, `BNB`, `BNB SMART CHAIN`, `BSC-BEP20`, `BINANCE-SMART-CHAIN`)
     - `eip155:42161` (`ARBITRUM`, `ARBONE`, `ARB`, `ARBITRUM ONE`, `ARBITRUM-ONE`, `ETH-ARBITRUM`)
     - `eip155:8453` (`BASE`, `BASE-MAINNET`, `ETH-BASE`, `BASE MAINNET`)
     - `solana:mainnet` (`SOL`, `SOLANA`, `SPL`, `SOL-SOLANA`)
   -Note on address casing: EVM (`eip155:*`) contract addresses normalize to **lowercase** (`0x...`); Solana (`solana:mainnet`) mint addresses **preserve exact Base58 case**! (Critical: lowercasing a Solana Base58 mint corrupts its identity and breaks Jupiter/GoPlus lookups.)
   - `settings.example.yaml` enables the 4 Phase-1 CEXs (`binance`, `okx`, `gate` mapped to `ccxt.gateio`, `mexc`) and 4 low-gas active chains (`solana:mainnet`, `eip155:8453`, `eip155:42161`, `eip155:56`).

3. **Unit Multiplier & Canonical Base-Token Convention**:
   - Detection rule for CEX multiplier prefixes (`1000PEPE`, `1000SHIB`, `1000BONK`, `1000FLOKI`, `1000SATS`, `1000000MOG`, etc.): regex `^(10+)\s*([A-Z0-9]+)$` when matched against an underlying base asset or explicit multiplier metadata sets `unit_multiplier = Decimal(prefix)` and `base_symbol = stripped_symbol` (only when contract address confirms alignment with the `1x` token; if the token's own on-chain symbol literally starts with `1000`, contract metadata governs).
   - At the `normalizer.py` boundary, **all** prices, orderbook levels, and withdrawal parameters convert to **1 canonical token**:
     - `canonical_price_usd = (raw_quote_price * quote_asset_usd) / float(unit_multiplier)`
     - `canonical_level_qty = raw_level_qty * float(unit_multiplier)`
     - `canonical_withdraw_fee = raw_withdraw_fee * float(unit_multiplier)` (when reported in multiplier-lot currency units)
     - `canonical_min_withdraw = raw_min_withdraw * float(unit_multiplier)`

4. **Exact Flow Simulation & Ladder Rules (`engine/spread_calc.py`, `engine/capacity_calc.py`)**:
   - Standard ladder: `DEFAULT_LADDER_USD = [100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]`.
   - **Orderbook depth exhaustion**: Walking CEX `asks` (ascending price) for $S$ USD or `bids` (descending price) for $Q_{\text{arrived}}$ tokens never extrapolates beyond available book depth. If total book notional/quantity cannot fill the full order, `feasible = False` with `infeasible_reason = "insufficient_buy_liquidity"` or `"insufficient_sell_liquidity"`.
   - **DEX quote interpolation/lookup**: Stage 2 fetches exact quotes per ladder size $S \in L$ on the buy leg (and corresponding token amount on the sell leg, or maps ladder quotes piecewise-linearly when a single batch quote set is supplied). Deducts explicit `dex_fee_rate` (default `0.0` when aggregator `toAmount` is already net of pool fee) and GoPlus `buy_tax` / `sell_tax` / Token-2022 `transfer_fee`.
   - **Transfer leg**:
     - CEX buy leg enforces `q_bought >= min_withdraw_tokens`; otherwise `feasible = False`, `infeasible_reason = "below_min_withdraw"`.
     - Same-chain: `q_arrived = max(0.0, (q_bought - withdraw_fee_tokens) * (1.0 - transfer_tax))`. If `q_arrived <= 0`, `feasible = False`, `infeasible_reason = "zero_arrived_qty"`.
     - Cross-chain (`BridgeQuote` from LI.FI): `q_arrived = max(0.0, bridge_quote.to_amount_tokens * (1.0 - transfer_tax))` and `transfer_cost_usd = bridge_quote.gas_cost_usd + bridge_quote.bridge_fee_usd`. Missing route -> `feasible = False`, `infeasible_reason = "no_bridge_route"`.
   - **Sweet-spot classification (`CapacityProfile`)**:
     - Viable tiers = `[sim for sim in simulations if sim.feasible and sim.net_spread_pct >= 0.05]`.
     - If empty: `optimal_size_usd = 0.0`, `max_viable_capital_usd = 0.0`, `max_single_profit_usd = 0.0`, `sweet_spot_label = "NONE"`.
     - Otherwise: `optimal_sim = max(viable_tiers, key=lambda s: (s.net_profit_usd, -s.capital_usd))`; `max_viable_capital_usd = max(s.capital_usd for s in viable_tiers)`; label is `"MICRO"` (`<= 500`), `"SMALL"` (`500 < size <= 2500`), `"MEDIUM"` (`> 2500`).
   - **Stage 2 -> Stage 3 Qualification**:
     - Candidate passes quantitative gate iff GoPlus `hard_reject == False`, `consecutive_duration_min >= min_duration_minutes` (default `2`), and `trigger_spread_pct >= min_net_spread_pct` (default `0.20`), where `trigger_spread_pct` is the `$500` tier `net_spread_pct` if feasible, else the `optimal_size_usd` (`>= $100`) tier `net_spread_pct`.

5. **Stability Calculation Rules (`engine/stability_calc.py`)**:
   - Input: minute-bucketed series `(bucket_ts, raw_spread_pct)` ordered ascending up to `now_ts`, plus 15-minute USD trade/quote volume `(buy_vol_15m_usd, sell_vol_15m_usd)` and `optimal_size_usd`.
   - `consecutive_duration_min`: count contiguous 1-minute buckets backward from `floor_to_minute(now_ts)` (allowing missing gap = 0, i.e., a missing minute breaks contiguity) where `raw_spread_pct >= coarse_threshold` (`0.15`).
   - `decay_slope_10m`: ordinary least-squares linear regression slope (in spread fraction per minute, e.g. `-0.005` = `-0.5` percentage points/min; documented clearly in model field) over points within `[now_ts - 10m, now_ts]`; returns `0.0` if fewer than 2 points exist in the 10-minute window.
   - `low_sell_turnover_warning`: `True` when `optimal_size_usd > 0` and `sell_vol_15m_usd < optimal_size_usd`.

6. **Complete `verified_anomalies` Logging & `AnomalyFSM` Lifecycle**:
   - Every Stage 2 candidate writes a row to `verified_anomalies`:
     - GoPlus hard reject -> `ai_verdict = "TRAP"`, `ai_report_json = '{"source":"goplus_hard_reject",...}'`
     - Below 20% net spread or `< 2m` duration -> `ai_verdict = "SKIPPED"`, `ai_report_json = '{"source":"quant_gate_filtered",...}'`
     - Suppressed by `AnomalyFSM` cooldown -> `ai_verdict = "SKIPPED"`, `ai_report_json = '{"source":"fsm_cooldown",...}'`
     - Evaluated by LLM -> `ai_verdict = "OPPORTUNITY"` (`HIGH_CONFIDENCE_OPPORTUNITY` / `SPECULATIVE_OPPORTUNITY`), `"TRAP"` (`LIKELY_TRAP` / `CONFIRMED_SCAM_OR_BLOCKED`), or `"UNCERTAIN"` (LLM timeout / schema fallback), with full serialized `AIDiligenceResult` in `ai_report_json`.
   - `AnomalyFSM` states: `NEW`, `VERIFYING`, `AI_PENDING`, `ACTIVE`, `COOLDOWN`, `RESOLVED`. Sweep method `mark_missing_resolved(active_keys, now_ts)` transitions stale keys absent for `>= resolve_after_minutes` (default `5`) to `RESOLVED`.

7. **What Is Left to the Builder**:
   - Internal helper names inside individual collector modules (`cex_ccxt.py`, `dex_screener.py`, `dex_quote.py`, `bridge_lifi.py`, `security_goplus.py`) as long as public class/method signatures and Pydantic contracts in the implementation plan match verbatim.
   - Visual styling details of Telegram MarkdownV2/Markdown and Feishu interactive card sections, provided all required quantitative, GoPlus, and AI checklist fields are rendered and special characters are safely escaped/formatted.

---

## 5. Builder Check Rulings (Pre-Plan Architectural Decisions)

Following independent Builder Review of `SPEC.md` and §§1–4 above, these six rulings are binding on the implementation plan:

1. **Stage 0 CEX Credentials & Contract-Address Fallback (`config.py`, `mapping/sources.py`, `mapping/builder.py`)**:
   - `CEXVenueConfig` accepts optional **read-only** API credentials (`api_key`, `api_secret`, `password`, populated via YAML or env vars) strictly for `fetch_currencies()` metadata (`deposit_enabled`, `withdraw_enabled`, `withdraw_fee`, `min_withdraw`).
   - When a CEX runs unauthenticated (`fetch_currencies()` returns `{}`) or omits `contractAddress` for a listed currency, `mapping/sources.py` NEVER joins by raw ticker symbol. Instead, it supports CoinGecko's `/exchanges/{coingecko_exchange_id}/tickers` mapping `(exchange, base, target) -> coingecko_id`, resolving verified on-chain contracts from CoinGecko `/coins/list?include_platform=true` and LI.FI `/v1/tokens`. Entries without authenticated wallet status set `wallet_status_verified = False` (optimistically passing Stage 1 with `deposit_enabled=True, withdraw_enabled=True` so public keyless monitoring still works, while surfacing `UNVERIFIED_WALLET_STATUS` in Stage 3 context).

2. **Route Topology & Canonical Venue Keys (`coarse_scanner.py`, `spread_calc.py`, `repository.py`, `anomaly_fsm.py`)**:
   - `route_type` strictly uses the 4 canonical values in `SPEC.md` §6: `'CEX_CEX' | 'CEX_DEX' | 'DEX_CEX' | 'DEX_DEX_CROSSCHAIN'` (same-chain DEX-to-DEX pairs are excluded in Phase 1).
   - `CEX_CEX`, `CEX_DEX`, and `DEX_CEX` require a **direct shared `chain_id` + matching verified contract** (with `withdraw_enabled` on CEX buy leg and `deposit_enabled` on CEX sell leg); if `CEX_CEX` shares multiple enabled chains, Stage 2 selects the chain with minimum USD withdrawal fee (`withdraw_fee_tokens * buy_price_usd`). Cross-chain LI.FI bridging applies to `DEX_DEX_CROSSCHAIN`.
   - Canonical `venue_key` (`buy_venue` / `sell_venue`):
     - CEX: `"{exchange_id}"` (e.g. `"binance"`, `"okx"`, `"gate"`, `"mexc"`), collapsing multiple quote pairs per `(canonical_id, exchange_id)` to the pair with highest `volume_24h_usd`.
     - DEX: `"{dex_id}:{chain_id}"` (e.g. `"uniswap_v3:eip155:42161"`, `"raydium:solana:mainnet"`), collapsing multiple pools per `(canonical_id, dex_id, chain_id)` to the pool with highest `liquidity_usd` while retaining `pool_or_pair` (`pool_address`).

3. **External Providers & Per-Chain USD Stablecoin Anchors (`dex_screener.py`, `dex_quote.py`, `analyst.py`)**:
   - Stage 1 DEX pool source: **DexScreener** primary (`chunks of 30` token addresses), with `vol_15m_usd` estimated as `m5_usd * 3.0` (or `h1_usd / 4.0` fallback) and optional Stage 2 **GeckoTerminal** pool lookup when exact `m15` volume is available.
   - Stage 2 DEX quote source: **Jupiter v6** on `solana:mainnet`; on EVM (`eip155:*`), supports **0x v2** (`zerox_api_key`) / **1inch v6** (`oneinch_api_key`) with automatic keyless fallback to **LI.FI `/v1/quote` same-chain swap** (`fromChain == toChain`).
   - Per-chain canonical USD quote stablecoins in `chain_registry.yaml`:
     - `eip155:1`: USDC (`0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48`, 6 dec)
     - `eip155:42161`: Native USDC (`0xaf88d065e77c8cc2239327c5edb3a432268e5831`, 6 dec)
     - `eip155:8453`: Native USDC (`0x833589fcd6edb6e08f4c7c32d4f71b54bda02913`, 6 dec)
     - `eip155:56`: USDT (`0x55d398326f99059ff775485246999027b3197955`, 18 dec)
     - `solana:mainnet`: Native USDC (`EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v`, 6 dec)
   - Stage 3 optional web search tool: pluggable HTTP search (`tavily` `POST https://api.tavily.com/search` when `search_api_key` is set; omitted cleanly when unset).

4. **Stage 2 Anchor-Quote Interpolation vs. Rate Limits (`dex_quote.py`, `bridge_lifi.py`, `spread_calc.py`)**:
   - `spread_calc` and `capacity_calc` always evaluate all 6 ladder tiers `[100, 250, 500, 1000, 2500, 5000]`.
   - CEX legs use a single `fetch_order_book(limit=50)` call; DEX and LI.FI collectors query concurrent anchor tiers `quote_anchor_sizes_usd` (default `[100.0, 500.0, 5000.0]`) and `DexQuoteLadder` / `BridgeQuoteLadder` interpolates effective unit output & fees piecewise-linearly for intermediate sizes (`250, 1000, 2500`) without extrapolating beyond the max anchor.

5. **Webhook Dispatch vs. Cooldown Semantics for `TRAP` and `UNCERTAIN` (`anomaly_fsm.py`, `webhook.py`, `main.py`)**:
   - `OPPORTUNITY` (`HIGH_CONFIDENCE_OPPORTUNITY`, `SPECULATIVE_OPPORTUNITY`): send webhook alert + enter `COOLDOWN` (`30m`).
   - `TRAP` (`LIKELY_TRAP`, `CONFIRMED_SCAM_OR_BLOCKED`): **suppress webhook push** by default (`alert_on_traps = False`), record full row in `verified_anomalies`, and still enter `COOLDOWN` (`30m`) to prevent repeated LLM token burn on persistent traps.
   - `UNCERTAIN` (LLM error/timeout fallback): send degraded `[UNCERTAIN]` alert (`alert_on_uncertain = True`) and enter shorter `uncertain_cooldown_minutes` (`10m`).

6. **SOCKS5 Proxy Support in `conda alpha311`**:
   - Pure-Python leaf packages `socksio` and `aiohttp-socks` are installed in `alpha311` (zero pre-locked package changes), enabling native `http://`, `https://`, and `socks5://` per-venue proxies across both `httpx.AsyncClient` and `ccxt.async_support`.

