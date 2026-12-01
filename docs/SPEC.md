# Project Specification: Web3 Cross-Venue Arbitrage Monitor & AI Anomaly Analyst (Phase 1)

> **Historical Baseline Notice (`2026-12-01`)**: This document is the canonical **Phase 1** baseline specification retained for quantitative math and architectural traceability. For current Phase 3 multi-hop architecture, Milestone 1 formal sign-off (`2026-12-01`), black-swan positioning, dual-track validation, and post-M1 roadmap, see [README.md](../README.md), [docs/ROADMAP.md](ROADMAP.md), and [reports/m1_signoff_2026-12-01.md](../reports/m1_signoff_2026-12-01.md).

## 1. System Overview & Non-Functional Constraints

### 1.1 Objective
Build a continuous, minute-level Web3 market monitoring and analytics system covering CEXs, multi-chain DEXs, cross-chain bridges, and DeFi pools. The system stores minute-level price/volume time series, deterministically detects net arbitrage spreads > 20% (after all explicit/implicit costs) tailored for small capital ($100–$5,000), evaluates liquidity capacity and temporal stability, and invokes an AI Due-Diligence Agent to filter scams/traps before dispatching structured alerts.

### 1.2 Hard Engineering Invariants (MUST FOLLOW)
1. **Observation-Only (Phase 1)**: NO private keys, NO trading API write permissions, NO automated order execution. Read-only APIs only.
2. **Deterministic Math, Probabilistic Attribution**: All spread, slippage, fee, capacity, and stability calculations MUST be implemented in pure, unit-tested Python functions. The LLM is strictly limited to risk attribution, news/announcement verification, and structured report generation.
3. **Strict Typing & Validation**: All external API payloads and internal messages MUST pass through `Pydantic v2` models. Malformed external responses must be logged and dropped gracefully—never crash the polling loop.
4. **Fault Isolation**: Every external connector runs under an independent `asyncio.wait_for` timeout and rate limiter. A failure in one CEX or RPC must never stall the 60-second global cycle.
5. **Two-Stage Funnel**: Never query heavy endpoints (L2 orderbooks, DEX swap quotes, LI.FI bridge quotes, GoPlus security) for the entire market. Only trigger Stage 2 for candidates passing Stage 1 coarse filters.
6. **Complete Stage 2 Audit Trail**: Persist all Stage 2 `verified_anomalies` records to Parquet—including candidates rejected as `TRAP` by GoPlus or AI, suppressed by cooldown (`SKIPPED`), or falling below the 20% net threshold after fine execution simulation—so Phase 1 accumulates labeled false-positive data.

---

## 2. Tech Stack & Dependencies

- **Runtime**: Python 3.11+ (`conda alpha311`: `C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`)
- **Concurrency & HTTP**: `asyncio`, `httpx` (with per-venue HTTP/SOCKS5 proxy support), `tenacity` (retry with jitter), `aiolimiter` (token bucket)
- **Market Data**: `ccxt` (async mode `ccxt.async_support`)
- **Data Modeling & Processing**: `pydantic>=2.7`, `pydantic-settings`, `polars`
- **Storage & Time-Series Analytics**: `duckdb`, `pyarrow` (Hive-partitioned Parquet)
- **AI & Alerting**: Configurable OpenAI-compatible / Anthropic HTTP LLM adapter with tool calling (`httpx`), `httpx` for Telegram/Feishu webhooks
- **Logging & Testing**: `structlog`, `pytest`, `pytest-asyncio`, `respx` (HTTP mocking)

---

## 3. Repository Structure

```text
arb-monitor/
├── config/
│   ├── settings.example.yaml       # Initial 4 CEXs + 4 low-gas chains, thresholds, proxies, LLM config
│   └── chain_registry.yaml         # Canonical CAIP-2 chain ID <-> CEX/DEX chain name aliases
├── data/
│   ├── mapping/                    # asset_mapping.parquet (refreshed daily)
│   └── timeseries/                 # Hive-partitioned Parquet: {table}/dt=YYYY-MM-DD/*.parquet
├── docs/
│   ├── SPEC.md                     # Canonical Phase 1 specification
│   └── superpowers/
│       ├── specs/                  # Architecture design docs
│       └── plans/                  # Step-by-step TDD implementation plans
├── src/
│   └── arb_monitor/
│       ├── __init__.py
│       ├── main.py                 # Scheduler entrypoint (daily mapping + 60s polling loop + CLI)
│       ├── config.py               # Pydantic-settings loader
│       ├── models/                 # Pure Pydantic v2 data contracts
│       │   ├── __init__.py
│       │   ├── asset.py            # CanonicalAsset, VenueAssetMapping, ChainInfo
│       │   ├── market.py           # CoarseQuote, OrderBookSnapshot, DexQuote, BridgeQuote
│       │   ├── analysis.py         # SpreadSimulation, CapacityProfile, StabilityMetrics
│       │   └── alert.py            # AnomalyCandidate, SecurityReport, AIDiligenceResult
│       ├── mapping/                # Stage 0: Cross-venue & cross-chain asset alignment
│       │   ├── __init__.py
│       │   ├── chain_normalizer.py # Normalizes CEX/DEX network strings -> canonical chain_id
│       │   ├── sources.py          # CCXT fetch_currencies, CoinGecko list, LI.FI tokens
│       │   └── builder.py          # Merges & outputs asset_mapping.parquet
│       ├── collectors/             # Stage 1 (Coarse) & Stage 2 (Fine) I/O adapters
│       │   ├── __init__.py
│       │   ├── base.py             # AbstractBaseCollector with rate-limit, timeout, circuit breaker
│       │   ├── cex_ccxt.py         # fetch_tickers, fetch_currencies, fetch_order_book, fetch_trades
│       │   ├── dex_screener.py     # DexScreener / GeckoTerminal pool snapshots
│       │   ├── dex_quote.py        # 1inch / 0x / Jupiter exact-in & exact-out quotes
│       │   ├── bridge_lifi.py      # LI.FI cross-chain quote (bridge fee + gas + output)
│       │   └── security_goplus.py  # GoPlus token security & tax verification
│       ├── engine/                 # Pure deterministic quantitative computation (Zero I/O)
│       │   ├── __init__.py
│       │   ├── normalizer.py       # Quote-currency to USD conversion & unit_multiplier scaling
│       │   ├── coarse_scanner.py   # Cross-venue pair comparison (>15% raw spread filter)
│       │   ├── spread_calc.py      # Exact flow-based Net Spread calculator
│       │   ├── capacity_calc.py    # Slippage ladder ($100, $250, $500, $1000, $2500, $5000)
│       │   └── stability_calc.py   # Rolling 60m duration, decay slope, bilateral volume check
│       ├── storage/
│       │   ├── __init__.py
│       │   ├── sink.py             # Single-writer buffered Parquet flusher
│       │   └── repository.py       # DuckDB analytical queries for stability & backtesting
│       ├── state/
│       │   ├── __init__.py
│       │   └── anomaly_fsm.py      # Deduplication, state transitions, AI cooldown manager
│       ├── ai/
│       │   ├── __init__.py
│       │   ├── analyst.py          # LLM orchestration + optional web search tool
│       │   └── prompts.py          # System prompt & strict JSON output schema
│       └── notifier/
│           ├── __init__.py
│           └── webhook.py          # Telegram / Feishu Markdown alert card formatter
└── tests/
    ├── fixtures/                   # Recorded mock JSON payloads (normal, honeypot, paused, >20% real)
    ├── unit/                       # Pure tests for normalizer, spread_calc, capacity, stability, fsm
    └── integration/                # End-to-end pipeline test with mocked HTTP collectors
```

---

## 4. Core Data Pipeline (4-Stage Architecture)

### Stage 0: Daily Asset Mapping Refresh (Async Batch Job, every 24h)
1. **Chain Normalization**: Load `chain_registry.yaml` mapping vendor strings (e.g., `BEP20`, `BSC`, `BNB Smart Chain`) to canonical CAIP-2 IDs (`eip155:56`, `eip155:1`, `eip155:42161`, `eip155:8453`, `solana:mainnet`).
2. **Pull Metadata**:
   - Call `ccxt.fetch_currencies()` across configured CEXs (initial Phase 1 set: `binance`, `okx`, `gate`, `mexc`; extensible to `bybit`, etc.). Extract per-network: `contract_address`, `deposit_enabled`, `withdraw_enabled`, `withdraw_fee`, `min_withdraw`.
   - Call CoinGecko `/coins/list?include_platform=true` and LI.FI `/v1/tokens`.
3. **Canonical Resolution**:
   - Primary key: `canonical_id` (prefer `coingecko_id`; fallback to deterministic hash of `(canonical_chain_id, lowercase_contract_address)`).
   - **Anti-Scam Rule**: Never map assets solely by ticker symbol (`symbol`). A CEX ticker maps to a DEX pool ONLY if the contract address matches either a CEX `fetch_currencies()` official network address, a CoinGecko platform address, or a LI.FI verified token address.
   - Distinguish native vs. bridged tokens (e.g., `USDC` vs `USDC.e`) via distinct contract addresses.
   - Handle CEX multiplier symbols (e.g., `1000PEPE`, `1000SHIB`) by recording `unit_multiplier: Decimal`.
   - Persist to `data/mapping/asset_mapping.parquet`.

### Stage 1: Minute-Level Coarse Scan (Every 60s)
1. Concurrently execute bulk endpoints:
   - **CEXs**: `fetch_tickers()` for all configured exchanges + cached/refreshed (every 5 min) wallet deposit/withdraw status.
   - **DEXs**: Batch fetch active pools by verified contract addresses from DexScreener / GeckoTerminal (chunks of 30 addresses per request).
2. Normalize all quotes to USD (`price_usd`, `volume_24h_usd`, `liquidity_usd`) using reference USD pairs (`USDT/USD`, `USDC/USD`, `ETH/USD`, `SOL/USD`, `BNB/USD`) and `unit_multiplier`.
3. Enqueue normalized `CoarseQuote` records to `BufferedParquetSink`.
4. Run `coarse_scanner.py`:
   - Group quotes by `canonical_id`.
   - Filter out DEX venues with `liquidity_usd < 5000` or venues with `volume_24h_usd < 10000` (configurable).
   - If buy venue is CEX, require `withdraw_enabled == True` on at least one valid target chain.
   - If sell venue is CEX, require `deposit_enabled == True` on at least one valid source chain.
   - Emit `RawSpreadCandidate` where `(sell_price - buy_price) / buy_price >= 0.15` (15% pre-filter buffer to ensure nothing >20% net is missed).

### Stage 2: Targeted Fine Verification & Quantitative Scoring (On-Demand per Candidate)
Triggered ONLY for `RawSpreadCandidate` items (typically 0–20 per minute):
1. **Fetch Real Execution Depth**:
   - If CEX: `fetch_order_book(symbol, limit=50)` and recent trades (`fetch_trades`).
   - If DEX: Query aggregator Quote API (1inch/0x for EVM, Jupiter for Solana) across ladder sizes `[$100, $250, $500, $1000, $2500, $5000]`.
   - If Cross-Chain: Query LI.FI `/v1/quote` for bridge route, bridge fee, estimated time, and gas cost.
2. **Fetch Contract Security**:
   - Query GoPlus Security API (`buy_tax`, `sell_tax`, `is_honeypot`, `transfer_pausable`, `is_mintable`, `can_take_back_ownership`, `is_blacklisted`, `transfer_fee` for Solana Token-2022).
   - **Hard Reject Gate**: Mark as hard-rejected (`TRAP`) if `is_honeypot == True` or `transfer_pausable == True` or `(buy_tax + sell_tax) > 0.15`. Still persist audit row to `verified_anomalies`, then drop before AI/alerting.
3. **Run Quantitative Engines**:
   - `spread_calc.py`: Compute exact flow-based Net Spread for each ladder size.
   - `capacity_calc.py`: Compute `optimal_size_usd`, `max_viable_capital_usd`, `max_single_profit_usd`, and `sweet_spot_label`.
   - `stability_calc.py`: Query DuckDB over trailing 60-minute history for persistence duration, decay slope, and bilateral trading volume.
4. **Persist & Gate**:
   - Persist `VerifiedSpreadRecord` to `verified_anomalies` Parquet sink (including `TRAP` and `SKIPPED` non-alerted candidates for false-positive analysis).
   - Pass to `anomaly_fsm.py` if not hard-rejected AND `net_spread_pct >= 0.20` (20%) at the `$500` test tier (or best feasible ladder tier `>= $100`) AND `consecutive_duration_min >= 2` (configurable, filters 1-min API glitches).

### Stage 3: Anomaly State Machine, AI Due Diligence & Alerting
1. `anomaly_fsm.py` checks key `(canonical_id, buy_venue, sell_venue)` across lifecycle states (`NEW -> VERIFYING -> AI_PENDING -> ACTIVE -> COOLDOWN -> RESOLVED`):
   - If in `COOLDOWN` (default 30 min) and `abs(current_spread - last_alerted_spread) < 0.10`, suppress AI call (`SKIPPED`) and update state silently.
   - Otherwise transition to `AI_PENDING`.
2. `ai/analyst.py` builds a strict JSON context bundle (quantitative metrics + GoPlus report + recent price trajectory + venue deposit/withdraw limits) and calls the LLM (with optional web search tool to check CEX delisting/maintenance announcements and project X/Twitter).
3. Parse LLM response strictly into `AIDiligenceResult` Pydantic schema (graceful fallback on timeout/malformed JSON).
4. Dispatch formatted alert card via `notifier/webhook.py` (Telegram / Feishu) and transition state to `COOLDOWN`.

---

## 5. Exact Quantitative Specifications (For Pure Unit Tests)

### 5.1 Flow-Based Net Spread Model (`engine/spread_calc.py`)
Given initial capital $S$ (in USD):

1. **Buy Leg**:
   - Simulate buying token on `buy_venue` with $S$ USD using actual L2 orderbook asks (for CEX) or DEX aggregator quote output (for DEX).
   - Deduct buy trading fee $f_{\text{buy}}$ and on-chain buy tax $\tau_{\text{buy}}$ (if DEX):
     $$Q_{\text{bought}} = \text{SimulateBuyQty}(S, f_{\text{buy}}, \tau_{\text{buy}})$$
   - Record buy-side gas cost $C_{\text{gas\_buy}}$ ($0$ for CEX).

2. **Transfer / Bridge Leg**:
   - Check minimum constraint: if `buy_venue` is CEX and $Q_{\text{bought}} < Q_{\text{min\_withdraw}}$, mark tier as `INFEASIBLE` (`below_min_withdraw`).
   - Deduct CEX withdrawal fee (in tokens) or bridge output delta + token transfer tax $\tau_{\text{transfer}}$:
     $$Q_{\text{arrived}} = \max\left(0,\; (Q_{\text{bought}} - F_{\text{withdraw\_token}}) \times (1 - \tau_{\text{transfer}})\right)$$
   - Record USD bridge/gas cost $C_{\text{transfer\_usd}}$ (for cross-chain, directly use LI.FI `toAmount` adjusted for $\tau_{\text{transfer}}$ as $Q_{\text{arrived}}$ and LI.FI `gasCosts` + `feeCosts` USD as $C_{\text{transfer\_usd}}$).

3. **Sell Leg**:
   - Simulate selling $Q_{\text{arrived}}$ on `sell_venue` using actual L2 orderbook bids (CEX) or DEX aggregator quote (DEX), deducting sell trading fee $f_{\text{sell}}$ and sell tax $\tau_{\text{sell}}$:
     $$V_{\text{out\_usd}} = \text{SimulateSellUsd}(Q_{\text{arrived}}, f_{\text{sell}}, \tau_{\text{sell}})$$
   - Record sell-side gas cost $C_{\text{gas\_sell}}$ ($0$ for CEX).

4. **Net Profit & Net Spread**:
   $$\text{TotalFixedCost} = C_{\text{gas\_buy}} + C_{\text{transfer\_usd}} + C_{\text{gas\_sell}}$$
   $$\text{NetProfit} = V_{\text{out\_usd}} - S - \text{TotalFixedCost}$$
   $$\text{NetSpreadPct} = \frac{\text{NetProfit}}{S}$$

### 5.2 Capacity Estimation (`engine/capacity_calc.py`)
Evaluate `spread_calc` across discrete ladder sizes: `L = [100, 250, 500, 1000, 2500, 5000]` USD.
- `optimal_size_usd`: The size $S \in L$ maximizing `NetProfit` subject to `NetSpreadPct >= 0.05` (5% marginal floor) and feasible.
- `max_viable_capital_usd`: Largest $S \in L$ where `NetSpreadPct >= 0.05` and feasible.
- `sweet_spot_label`:
  - `MICRO` ($100–$500)
  - `SMALL` ($500–$2,500)
  - `MEDIUM` ($2,500–$5,000+)
  - `NONE` (no viable tier)

### 5.3 Stability Metrics (`engine/stability_calc.py`)
Computed over trailing 60-minute window from DuckDB for `(canonical_id, buy_venue, sell_venue)`:
- `consecutive_duration_min`: Count of consecutive 1-min buckets (ending at $t_{\text{now}}$) where raw spread >= 15%.
- `decay_slope_10m`: Linear regression slope (or delta `(spread_now - spread_10m_ago) / 10`) in percentage points per minute.
  - Strongly negative: arbitrageurs actively closing gap.
  - Near zero over >30 min: high probability of hidden transfer blockage / trap.
- `bilateral_turnover_15m_usd`: Tuple `(buy_venue_vol_15m, sell_venue_vol_15m)`. If `sell_venue_vol_15m < optimal_size_usd`, flag `LOW_SELL_TURNOVER_WARNING` (spoofed/stale orderbook).

---

## 6. Storage Schema (Parquet + DuckDB)

Partition layout: `data/timeseries/{table_name}/dt={YYYY-MM-DD}/part-{timestamp}.parquet`

```sql
-- Table 1: coarse_quotes (written every minute via buffered sink)
CREATE TABLE coarse_quotes (
    ts              TIMESTAMP NOT NULL,
    canonical_id    VARCHAR NOT NULL,
    symbol          VARCHAR NOT NULL,
    venue_type      VARCHAR NOT NULL, -- 'CEX' | 'DEX'
    venue_name      VARCHAR NOT NULL, -- e.g. 'binance', 'uniswap_v3'
    chain_id        VARCHAR,          -- CAIP-2 e.g. 'eip155:1', NULL for CEX
    pool_or_pair    VARCHAR NOT NULL, -- e.g. 'PEPE/USDT' or pool address
    price_usd       DOUBLE NOT NULL,
    bid_usd         DOUBLE,
    ask_usd         DOUBLE,
    volume_24h_usd  DOUBLE,
    liquidity_usd   DOUBLE,
    deposit_ok      BOOLEAN,
    withdraw_ok     BOOLEAN
);

-- Table 2: verified_anomalies (written whenever Stage 2 runs, including TRAP/SKIPPED)
CREATE TABLE verified_anomalies (
    ts                       TIMESTAMP NOT NULL,
    canonical_id             VARCHAR NOT NULL,
    buy_venue                VARCHAR NOT NULL,
    sell_venue               VARCHAR NOT NULL,
    route_type               VARCHAR NOT NULL, -- 'CEX_CEX' | 'CEX_DEX' | 'DEX_CEX' | 'DEX_DEX_CROSSCHAIN'
    raw_spread_pct           DOUBLE NOT NULL,
    net_spread_500_pct       DOUBLE,
    optimal_size_usd         DOUBLE,
    max_single_profit_usd    DOUBLE,
    consecutive_duration_min INTEGER,
    decay_slope_10m          DOUBLE,
    sell_venue_vol_15m_usd   DOUBLE,
    goplus_risk_flags        VARCHAR,          -- JSON array of flags
    ai_verdict               VARCHAR,          -- 'OPPORTUNITY' | 'TRAP' | 'UNCERTAIN' | 'SKIPPED'
    ai_report_json           VARCHAR
);
```

---

## 7. AI Analyst Contract (`ai/analyst.py` & `ai/prompts.py`)

The AI analyst receives a strictly structured JSON payload (never raw uncleaned tables) and MUST return valid JSON conforming to `AIDiligenceResult`:

```python
class AIDiligenceResult(BaseModel):
    verdict: Literal[
        "HIGH_CONFIDENCE_OPPORTUNITY",
        "SPECULATIVE_OPPORTUNITY",
        "LIKELY_TRAP",
        "CONFIRMED_SCAM_OR_BLOCKED",
    ]
    risk_score: int = Field(ge=1, le=10, description="1=lowest risk, 10=certain trap")
    root_cause_category: Literal[
        "NEW_LISTING_FRAGMENTATION",
        "BRIDGE_LIQUIDITY_IMBALANCE",
        "TAIL_EXCHANGE_PUMP",
        "WALLET_MAINTENANCE_OR_DELISTING",
        "CONTRACT_EXPLOIT_OR_MINT",
        "HONEYPOT_OR_HIDDEN_TAX",
        "TOKEN_MIGRATION_MISMATCH",
        "UNKNOWN",
    ]
    recommended_max_capital_usd: float
    stability_assessment: str = Field(max_length=300)
    red_flags: list[str]
    evidence_summary: str = Field(max_length=500)
    verification_checklist_for_human: list[str]  # 2-3 quick manual checks before clicking trade
```

**System Prompt Directive**:
> You are a skeptical Web3 arbitrage risk auditor. Assume any net spread > 20% lasting > 2 minutes is a structural trap until proven otherwise. Inspect the provided GoPlus security flags, orderbook turnover, duration/decay metrics, and search for CEX delisting/suspension notices or project exploits. Classify the root cause objectively and never invent numbers outside the provided payload.

---

## 8. Phased Implementation Plan & Acceptance Criteria

1. **Milestone 1: Core Models, Chain Normalizer & Pure Math Engine (TDD First)**
   - Deliverables: `models/*`, `mapping/chain_normalizer.py`, `engine/normalizer.py`, `engine/coarse_scanner.py`, `engine/spread_calc.py`, `engine/capacity_calc.py`, `engine/stability_calc.py`.
   - Acceptance Criteria: 100% unit test pass on synthetic fixtures covering normal CEX-DEX spread, `1000PEPE` unit multiplier, high fixed withdrawal fee killing `$100` tier while `$1,000` tier stays profitable, transfer tax reducing arrived quantity, and `below_min_withdraw` rejection.
2. **Milestone 2: Asset Mapping Builder (Stage 0)**
   - Deliverables: `mapping/sources.py`, `mapping/builder.py`, `config/chain_registry.yaml`.
   - Acceptance Criteria: Generates `asset_mapping.parquet` from mocked/live CCXT + CoinGecko + LI.FI payloads; zero false joins between unrelated tokens sharing a ticker symbol (e.g., fake PEPE on BSC must not map to real Ethereum PEPE; Arbitrum `USDC` vs `USDC.e` remain distinct).
3. **Milestone 3: Async Collectors, Rate Limiter & Buffered Storage (Stage 1 & Stage 2)**
   - Deliverables: `collectors/*`, `storage/sink.py`, `storage/repository.py`.
   - Acceptance Criteria: Simulated 1-minute cycle with 1 failing exchange (timeout) and 1 HTTP 429 exchange still completes within 15 seconds and flushes valid quotes to Hive-partitioned Parquet; DuckDB repository accurately computes 60-min rolling duration and decay slope from flushed Parquet + active buffer.
4. **Milestone 4: Anomaly State Machine, AI Analyst & Webhook Notifier (Stage 3)**
   - Deliverables: `state/anomaly_fsm.py`, `ai/analyst.py`, `ai/prompts.py`, `notifier/webhook.py`.
   - Acceptance Criteria: Same anomaly repeated over 10 consecutive cycles triggers AI Analyst only once until cooldown expires or spread shifts by `>= 10%`; LLM output strictly validates against `AIDiligenceResult`; malformed LLM responses safely fall back without crashing the loop.
5. **Milestone 5: End-to-End Scheduler & Dry-Run Mode**
   - Deliverables: `main.py`, CLI flags (`--dry-run`, `--once`, `--config`), `config/settings.example.yaml` (initial 4 CEXs: Binance, OKX, Gate, MEXC + 4 chains: Solana, Base, Arbitrum, BSC), `README.md`.
   - Acceptance Criteria: `python -m arb_monitor.main --once --dry-run` executes full Stage 0 -> Stage 3 pipeline against recorded fixtures and outputs a structured alert card; bounded multi-cycle polling runs cleanly with zero unhandled exceptions.
