# Web3 Cross-Venue Multi-Hop Arbitrage Intelligence & AI Trial-Execution Handoff (Phase 2) — Architecture Design

> **Date**: `2026-11-26` (Revised `2026-11-27` with User Rulings)
> **Repository**: `E:/arbitrage`
> **Baseline Spec**: [docs/SPEC.md](../../SPEC.md) and [2026-11-26-arb-monitor-phase1-design.md](2026-11-26-arb-monitor-phase1-design.md)
> **Execution Split**: `agy-b` CLI (`gemini-4-hydrogen-high`) executes the TDD implementation plan in `conda alpha311`; this session performs per-task and final acceptance reviews.
> **Interactive UI Prototype**: `phase2_monitor_ui_mockup.html` (approved Approach A)

---

## 1. Intent & Why

Phase 1 validated the read-only 4-stage pipeline across 4 CEXs (`binance`, `okx`, `gate`, `mexc`) and 4 low-gas chains (`solana:mainnet`, `eip155:8453`, `eip155:42161`, `eip155:56`), including two-tier adaptive DEX whitelisting (`13,229 -> 4,198 -> ~282` active tokens). Live verification exposed four structural limitations blocking reliable downstream **AI Analysis + Small-Capital AI Trial-Execution**:

1. **Static & Incomplete Cross-Venue Asset/Wallet Alignment**:
   - CoinGecko exchange ticker fallback truncated at `max_pages=3` (~300 pairs), missing mid/tail CEX listings.
   - CEX `fetch_currencies()` entries lacking an inline `contractAddress` discarded per-network `deposit_enabled`, `withdraw_enabled`, `withdraw_fee`, and `min_withdraw` even when CoinGecko already verified the token's on-chain contract.
   - `mapping_refresh_hours = 24.0` missed intra-day new listings (`NEW_LISTING_FRAGMENTATION`), while Stage 1 wallet status collapsed all networks of a pair into one boolean instead of updating per-chain `(venue, currency, chain_id)` transfer edges.
   - Corporate actions / tokenized stock splits (e.g., `NFLXON` `$60.25` on Gate vs `$587.06` on MEXC, ~`10x`) were treated as genuine spreads.
2. **Rigid 2-Endpoint Same-Asset Routing**:
   - Phase 1 only connected same-chain `CEX<->DEX`, shared-chain `CEX<->CEX`, or direct `DEX<->DEX` on the exact same `canonical_id`.
   - Real cross-venue arbitrage frequently requires **3–4+ explicit execution steps**, including extensible high-liquidity intermediate hub assets (stablecoins, L1/L2 blue-chips, wrapped majors, and dynamically promoted liquid assets) as well as cross-chain `DEX -> Bridge -> CEX` or `CEX_A -> Chain_1 -> Bridge -> Chain_2 -> CEX_B` paths.
3. **Missing Settlement Latency Enforcement, Raw-Spread Inversion & Discovery-Cycle Persistence Breaks**:
   - Multi-hour or multi-day bridges (e.g. 7-day canonical rollup exits) cannot be used for minute-to-hour arbitrage and must be hard-rejected by latency budgets and spread-decay survival checks.
   - Sorting candidates by `raw_spread_pct` placed broken/stale pools (`1.87e-18` USD price -> `3.8e16` spread) and `10x` split mismatches ahead of executable `$100–$5,000` opportunities.
   - When a 30-minute DEX discovery cycle took `>60s` (`19:20:30 -> 19:22:23`), the missing `19:21` UTC minute bucket reset `consecutive_duration_min` back to `1`.
4. **No Standardized Handoff Contract, Clear Two-Layer Risk Boundary, or Visual Operator Console**:
   - Downstream **AI Analysis + AI Trial-Execution** requires a deterministic, ranked, leg-by-leg `ExecutionCandidatePacket` with clear separation between deterministic monitoring-stage hard rejections and downstream dynamic verification (MEV/sandwich protection, `$100` live probe), paired with a read-only visual console.

Phase 2 upgrades `arb-monitor` into a **multi-hop arbitrage intelligence & standardized trial-execution handoff platform** while preserving Phase 1's strict **Observation-Only (no private keys, no order placement)** boundary inside this repository.

---

## 2. Goals, Non-Goals & Anti-Goals

### 2.1 Goals
- **G1 (L1–L3 Dynamic Asset & Per-Chain Wallet Alignment)**: Combine scheduled full baseline mapping (L1) with 5-minute incremental new-listing market diffs + per-chain `(venue, currency, chain_id)` wallet status synchronization (L2), network-status backfill onto CoinGecko-verified contracts, and integer-multiple / split anomaly quarantine (L3).
- **G2 (Extensible Hub-Constrained Multi-Hop Path Graph & Hard Latency Gates)**: Generalize Stage 1 & Stage 2 to a **USD-anchored directed execution graph** supporting **2 to 4 value-transforming hops** (up to 6 atomic legs including explicit `ONCHAIN_WITHDRAW` and `ONCHAIN_DEPOSIT` steps) across **Expanded Core Hubs + Dynamic High-Liquidity Hubs** and target tokens. Enforce hard per-bridge (`<= 600s`) and end-to-end path (`<= 900s`) settlement latency ceilings plus spread-decay arrival checks.
- **G3 (Two-Layer On-Chain Risk Governance, Cycle-Aware Stability & Actionability Scoring)**: Fix cycle-gap persistence tracking (`max_cycle_gap_s = 180s`); enforce deterministic hard-rejects (`HONEYPOT`, `TRANSFER_PAUSABLE`, `HIGH_COMBINED_TAX`) in the monitor stage while tagging soft contract risks (`MINTABLE`, `BLACKLIST_ENABLED`, `OWNERSHIP_RECLAIMABLE`) and static MEV sandwich exposure (`LOW`/`MEDIUM`/`HIGH`) for downstream AI audit & `$100` trial execution; score every path `0–100` and emit ranked Top-K `ExecutionCandidatePacket` records.
- **G4 (Dual-Channel Output Format & Read-Only FastAPI Console)**: Persist Top-K handoff snapshots atomically to `data/handoff/latest_candidates.json` + Hive-partitioned `data/timeseries/candidate_packets/`, expose a read-only `FastAPI` console & REST API (`GET /`, `/api/v1/status`, `/api/v1/candidates/top`, `/api/v1/candidates/all`, `/api/v1/anomalies/recent`, `/api/v1/mappings/summary`), and provide optional `rich` CLI cycle summaries.

### 2.2 Non-Goals
- **No order execution, wallet signing, private-key storage, or MEV bundle submission inside `arb-monitor`**: live `$100` trial execution, `eth_call`/`simulateTransaction`, and Flashbots/Jito private-RPC submission live in the downstream AI Trial-Execution consumer that reads `ExecutionCandidatePacket`.
- **No unconstrained arbitrary illiquid tail-to-tail loops** (e.g., `MICROCAP_A -> MICROCAP_B -> MICROCAP_C` on thin pools).
- **No external database or message-broker deployment**: all persistence remains local atomic JSON + Hive-partitioned Parquet + ephemeral in-memory DuckDB.

### 2.3 Anti-Goals
- **NEVER** join CEX and DEX tokens by bare ticker `symbol` without contract verification.
- **NEVER** install, upgrade, or downgrade packages in `conda alpha311` (`fastapi`, `uvicorn`, `rich`, `duckdb`, `polars`, `pyarrow`, `pydantic`, `ccxt`, `httpx` are all pre-installed).
- **NEVER** pass multi-hour / multi-day bridge routes (`estimated_seconds > max_single_bridge_seconds`) or raw-spread broken pools (`>500%` infeasible) into `TIER_A_TRIAL_EXEC`.
- **NEVER** break existing Phase 1 Parquet schemas (`coarse_quotes`, `verified_anomalies`) or existing CLI flags (`--once`, `--dry-run`, `--config`, `--max-cycles`, `--data-dir`).

---

## 3. Architectural Approaches Considered

### Approach A (Selected): Extensible Hub-Constrained Directed Execution Graph + Dual-Channel Handoff (`JSON/Parquet` + Read-Only `FastAPI` Console)
- **Design**: Models venues/chains as `(location_key, canonical_id)` nodes anchored at `USD`, allowing intermediate hops through **Core Hubs + Dynamic High-Liquidity Hubs** and at most one non-hub target `canonical_id` per loop. Stage 1 prunes paths in pure Python; Stage 2 shares L2 orderbooks, generalized pair DEX ladders, LI.FI bridge quotes, and GoPlus reports via a per-cycle **Edge Quote Cache** and enforces hard latency ceilings. Outputs `ExecutionCandidatePacket` files + Parquet partitions and serves a read-only `FastAPI + Uvicorn` Web Console & REST API.
- **Trade-offs**: Adds modular pure graph/simulation/scoring engines and a lightweight FastAPI server, delivering predictable `<10s` regular cycle latency, zero DuckDB write locks, and unified human + AI Agent consumption.

### Approach B (Rejected): Unconstrained Bellman-Ford Multi-Token Graph + Streamlit Dashboard
- **Why Rejected**: Unconstrained illiquid token-to-token hops inflate Stage 1 false positives >10x, exhaust Stage 2 aggregator rate limits, and `Streamlit` cannot act as a clean REST handoff API.

### Approach C (Rejected): Hardcoded 5-Template Path Enumerator + CLI-Only Output
- **Why Rejected**: Poor extensibility for new chains/hubs and poor operator visibility into 3–4 step execution legs and quarantined traps.

---

## 4. Detailed Component Design

### 4.1 L1–L3 Dynamic Asset & Per-Chain Wallet Alignment (`src/arb_monitor/mapping/`)

1. **Two-Layer Extensible Hub Assets Registry (`config/chain_registry.yaml`, `config.py`, `engine/path_graph.py`)**:
   - **Layer 1 — Expanded Static Core Hubs** (config-driven in `chain_registry.yaml` per chain under `hub_tokens: dict[str, QuoteTokenInfo]`, not limited to 5 tokens):
     - **Stablecoins**: `USDT`, `USDC`, `FDUSD`, `DAI`, `USDe` (per chain where officially deployed).
     - **Major L1/L2 & Wrapped Blue-Chips**: `ETH`/`WETH`, `BTC`/`WBTC`/`cbBTC`, `SOL`/`WSOL`, `BNB`/`WBNB`, `ARB`, `AVAX`, `POL` (`MATIC`), plus chain-native liquid DEX quote/ecosystem majors where verified (e.g. `JitoSOL` on Solana, `AERO` on Base, `CAKE` on BSC).
     - Each chain in `chain_registry.yaml` also declares realistic **settlement latency & MEV metadata**:
       - `estimated_withdraw_s: int`, `estimated_deposit_s: int`, `estimated_swap_s: int` (defaults: Solana `30/30/5`, Base `45/60/5`, Arbitrum `45/60/5`, BSC `60/90/6`, Ethereum `180/300/15`).
       - `mev_public_mempool: bool` (`True` on `eip155:1`, `eip155:56`; `False` on `eip155:42161`, `eip155:8453`, `solana:mainnet` — note Solana Jito MEV is still evaluated via pool-impact heuristics).
   - **Layer 2 — Dynamic High-Liquidity Hub Auto-Promotion (`select_active_hub_ids`)**:
     - At Stage 1 graph construction time, any `canonical_id` NOT in Core Hubs that simultaneously satisfies:
       1. Active liquid quotes on `>= 2` enabled venues (or `>= 2` enabled chains),
       2. Minimum 24h volume across participating venues `>= thresholds.hub_min_volume_24h_usd` (default `5_000_000.0`),
       3. For DEX pools, liquidity `>= thresholds.hub_min_dex_liquidity_usd` (default `500_000.0`),
     - is dynamically promoted to the cycle's active hub set, sorted by liquidity/volume and capped at `thresholds.max_dynamic_hubs` (default `20`). This lets the path engine exploit deep cross-venue liquidity in trending blue-chips/ecosystem tokens without manual code edits or combinatorial explosion.

2. **L1 Full Baseline Upgrade (`mapping/sources.py`, `mapping/builder.py`)**:
   - Increase `fetch_coingecko_exchange_tickers` default `max_pages` from `3` to `10` (configurable via `scheduler.coingecko_max_ticker_pages: int = 10`), terminating early on empty page or 2 consecutive pages with zero new enabled-quote pairs.
   - **Per-Network Wallet Backfill onto Verified Contracts**: Index CEX `RawCEXCurrencyNetwork` rows lacking `contract_address` by `(venue_name, currency_code.upper(), chain_id)`. When CoinGecko fallback resolves `(venue_name, base_symbol) -> coingecko_id` with a verified `(chain_id, norm_addr)`, merge that CEX network's real `(deposit_enabled, withdraw_enabled, withdraw_fee, min_withdraw)` and set `wallet_status_verified = True`.

3. **L2 Incremental Market Diff & Per-Chain Wallet Sync (`pipeline.py`, `cex_ccxt.py`)**:
   - Every `scheduler.incremental_mapping_refresh_s` (default `300.0`s = 5 min), poll `load_markets_guarded()` and `fetch_currencies_guarded()`:
     - Expose `CEXCollector.get_wallet_network_states() -> dict[tuple[str, str | None], WalletNetworkState]` (`deposit_enabled`, `withdraw_enabled`, `withdraw_fee`, `min_withdraw`, `verified: bool`) and overlay updates directly onto `MonitorPipeline.mappings` at `(venue_name, currency_code, chain_id)` granularity.
     - Diff active spot symbols in `load_markets_guarded()` against known `(venue_name, base_symbol)` mappings; when new listings appear, run targeted single-venue resolution, merge into `self.mappings`, atomically save `asset_mapping.parquet`, and inject newly reachable DEX contracts into the active whitelist.

4. **L3 Corporate-Action / Split & Static MEV Exposure Guard (`engine/sanity_guard.py`)**:
   - `detect_price_dislocation_suspect(buy_price_usd, sell_price_usd, *, canonical_id, wallet_status_verified, sell_vol_15m_usd) -> list[str]`:
     - Flags `"CORP_ACTION_SPLIT_SUSPECT"` when `ratio = max(p1, p2) / min(p1, p2)` is within `±6%` of canonical split factors `(4, 5, 10, 20, 25, 50, 100, 1000, 10000)` AND (`not wallet_status_verified` OR `"tokenized-stock"` in `canonical_id` OR `sell_vol_15m_usd <= 0.0`).
     - Flags `"EXTREME_UNVERIFIED_OUTLIER"` when `ratio >= 5.0` and `not wallet_status_verified`.
   - `estimate_mev_exposure(*, capital_usd, dex_pool_liquidity_usd, price_impact_pct, chain_public_mempool, has_dex_leg) -> tuple[MEVExposureLevel, list[str]]`:
     - Returns `"NONE"` if no DEX leg; `"HIGH"` if `price_impact_pct >= 0.02` OR (`dex_pool_liquidity_usd > 0` and `capital_usd / dex_pool_liquidity_usd >= 0.05`) OR (`chain_public_mempool` and `capital_usd >= 1000.0` and `price_impact_pct >= 0.01`); `"MEDIUM"` if `chain_public_mempool` or `price_impact_pct >= 0.005`; else `"LOW"`.

---

### 4.2 Hub-Constrained Multi-Hop Path Graph, Hard Latency Gates & Edge-Cached Flow Simulation (`src/arb_monitor/engine/`)

1. **Graph Model & Step Counting (`models/path.py`, `engine/path_graph.py`)**:
   - **Nodes**: Anchor `("ANCHOR", "USD")` and venue asset nodes `(location_key, canonical_id)` (`"cex:{venue_id}"` or `"chain:{chain_id}"`).
   - **Atomic Leg Kinds (`LegKind`)**: `"CEX_SPOT_BUY"`, `"CEX_SPOT_SELL"`, `"DEX_SWAP"`, `"ONCHAIN_WITHDRAW"`, `"ONCHAIN_DEPOSIT"`, `"ONCHAIN_TRANSFER"`, `"CROSSCHAIN_BRIDGE"`.
   - **Bounds**:
     - Economic transform hops (`CEX_SPOT_BUY`, `CEX_SPOT_SELL`, `DEX_SWAP`, `CROSSCHAIN_BRIDGE`): `2 <= hop_count <= thresholds.max_transform_hops` (default `4`).
     - Total atomic legs (`len(legs)`, including explicit `ONCHAIN_WITHDRAW`, `ONCHAIN_DEPOSIT`, `ONCHAIN_TRANSFER`): `<= thresholds.max_total_legs` (default `6`).
     - Simple cycles only (no repeated `(location_key, canonical_id)` nodes), at most 1 non-hub target `canonical_id` per path.
   - **Stage 1 Latency & Coarse-Spread Pruning**:
     - Sum leg latency estimates (`chain.estimated_withdraw_s`, `chain.estimated_deposit_s`, `chain.estimated_swap_s`, default bridge `120s`, CEX trade `2s`); drop paths already exceeding `thresholds.max_total_path_duration_s` (`900s`).
     - Evaluate coarse net spread at `$500` USD deducting taker fees, known withdrawal fees, and conservative gas/bridge estimates; retain paths `>= thresholds.multihop_coarse_spread_pct` (`0.12`), deduplicate per `(target_canonical_id, entry_venue, exit_venue)` keeping up to top `2` distinct paths, and cap at `thresholds.max_stage2_candidates_per_cycle` (`25`).

2. **Generalized Pair Quotes, Stage 2 Edge Cache & Hard Latency Rejection (`collectors/dex_quote.py`, `engine/multihop_sim.py`, `pipeline.py`)**:
   - Add `DexQuoteCollector.fetch_pair_ladder(chain_info, *, from_token, from_decimals, to_token, to_decimals, anchor_inputs)` (supporting any `hub <-> target` or `stable <-> target` swap; `fetch_buy_ladder`/`fetch_sell_ladder` delegate to it).
   - Add `CEXCollector.fetch_raw_orderbook_and_vol15m(symbol, now_ts, limit=50)` returning quote-currency-denominated L2 orderbooks for exact non-USD cross-pair (`TOKEN/ETH`, `TOKEN/SOL`, `TOKEN/BNB`, `TOKEN/BTC`) depth walking.
   - `Stage2EdgeCache` memoizes per-cycle CEX orderbooks, DEX pair ladders, LI.FI bridge ladders, and GoPlus reports across all candidate paths.
   - **Hard Settlement Latency Enforcement in `simulate_multihop_path`**:
     - Any `CROSSCHAIN_BRIDGE` tier whose `estimated_seconds > thresholds.max_single_bridge_seconds` (default `600`s = 10 min; blocks multi-hour / 7-day canonical bridges) immediately marks the tier `feasible = False`, `infeasible_reason = "bridge_latency_exceeded"`.
     - If cumulative `estimated_total_duration_s > thresholds.max_total_path_duration_s` (default `900`s = 15 min), marks the tier `feasible = False`, `infeasible_reason = "path_latency_exceeded"`.
     - Computes exact per-leg `SimulatedLegResult` (`in_amount`, `out_amount`, `min_out_amount` using `leg_slippage_guard_bps = 100`, `fee_usd`, `estimated_seconds`, `price_impact_pct`) and aggregate `SpreadSimulation` compatible with `compute_capacity_profile`.

---

### 4.3 Two-Layer On-Chain Risk Boundary, Cycle-Aware Stability & Actionability Scoring (`src/arb_monitor/engine/scoring.py`)

1. **Explicit Two-Layer Risk Division (Monitor Stage vs. Downstream AI + `$100` Trial Execution)**:
   - **Current Monitor Stage (Deterministic Pre-Screen & Structured Annotation)**:
     - **Hard Reject (Immediate Gate)**: `HONEYPOT`, `TRANSFER_PAUSABLE`, `HIGH_COMBINED_TAX` (`> 15%`), `bridge_latency_exceeded` (`> 600s`), `path_latency_exceeded` (`> 900s`), insufficient liquidity (`optimal_size_usd <= 0`). Never burns downstream AI tokens or trial-execution funds.
     - **Soft Risk Tagging & Score Deduction (No Blind Kill)**: `MINTABLE` (common on legitimate bridged/RWA/stable tokens), `OWNERSHIP_RECLAIMABLE`, `BLACKLIST_ENABLED`, `CORP_ACTION_SPLIT_SUSPECT`, `LATENCY_DECAY_RISK`, and static `MEV_SANDWICH_EXPOSURE` (`LOW`/`MEDIUM`/`HIGH`). Emitted verbatim in `ExecutionCandidatePacket.risk_profile` and prevents blind bypass into `TIER_A` when unverified.
   - **Downstream Stage (AI Deep Diligence + `$100` Small-Capital Trial Execution)**:
     - **AI Deep Diligence**: Evaluates soft flags (`MINTABLE`, `BLACKLIST_ENABLED`) against live news, recent mint/exploit events, and CEX maintenance/delisting announcements.
     - **`$100` Trial Execution**: Performs dynamic on-chain verification (`eth_call` / `simulateTransaction`), routes `HIGH`/`MEDIUM` MEV-exposure legs through private RPC / Flashbots Protect / Jito Bundles with strict `min_out_amount`, and measures real CEX deposit/withdraw arrival time and hidden dynamic taxes on `$100` probe capital before scaling to `optimal_capital_usd`.

2. **Cycle-Aware Stability (`stability_calc.py`, `repository.py`)**:
   - `compute_stability_metrics(..., observed_buckets: Sequence[datetime] | None = None, max_cycle_gap_s: float = 180.0)`:
     - Steps backward through global observed cycle buckets when consecutive cycles are `<= max_cycle_gap_s` apart, eliminating false `consecutive_duration_min = 1` resets after long discovery scans while keeping backward compatibility when `observed_buckets is None`.

3. **Actionability Score (`0–100`), Decay-vs-Latency Check & Handoff Tiering (`engine/scoring.py`)**:
   - **Decay-vs-Latency Survival Check**:
     - `projected_arrival_spread_pct = trigger_net_spread_pct + min(0.0, decay_slope_10m) * (estimated_total_duration_s / 60.0)`
     - If `projected_arrival_spread_pct < thresholds.min_projected_arrival_spread_pct` (default `0.05`), add `"LATENCY_DECAY_RISK"` to `risk_profile.execution_risk_flags` and cap tier at `"TIER_B_AI_AUDIT_FIRST"`.
   - **5 Sub-Scores (`0.0..100.0`)**:
     1. `profit_score` (`0–30`): `18.0 * min(1.0, max(0.0, trigger_net_spread_pct) / 0.40) + 12.0 * min(1.0, math.log1p(max(0.0, max_single_profit_usd)) / math.log1p(500.0))`
     2. `liquidity_score` (`0–25`): `10.0 * min(1.0, optimal_size_usd / 1000.0) + 15.0 * min(1.0, turnover_coverage_ratio / 5.0)`
     3. `stability_score` (`0–20`): `14.0 * min(1.0, consecutive_cycles / 3.0) + 6.0 * (1.0 if -0.02 <= decay_slope_10m <= 0.05 else 0.4)`
     4. `trust_score` (`0–15`): `(10.0 if wallet_status_verified else 3.0) + max(0.0, 5.0 - 2.5 * soft_security_flag_count)`
     5. `timeliness_simplicity_score` (`0–10`): `max(0.0, 10.0 - 1.5 * max(0, hop_count - 2) - 5.0 * min(1.0, estimated_total_duration_s / max(1, thresholds.max_total_path_duration_s)))`
   - **Tier Classification (`HandoffTier`)**:
     - `"REJECTED"`: hard-rejected (GoPlus or latency ceiling) OR `optimal_size_usd <= 0` OR `trigger_net_spread_pct < 0.15` OR `max_single_profit_usd < 25.0`.
     - `"QUARANTINED"`: `dislocation_flags` non-empty (`CORP_ACTION_SPLIT_SUSPECT` / `EXTREME_UNVERIFIED_OUTLIER`).
     - `"TIER_A_TRIAL_EXEC"`: not rejected/quarantined, `consecutive_duration_min >= 2`, `wallet_status_verified == True`, `not low_sell_turnover_warning`, `"LATENCY_DECAY_RISK"` not in flags, `soft_security_flags` empty, `trigger_net_spread_pct >= 0.20`, `max_single_profit_usd >= 35.0`, `actionability_score >= 75.0`.
     - `"TIER_B_AI_AUDIT_FIRST"`: not rejected/quarantined, `consecutive_duration_min >= 2`, `trigger_net_spread_pct >= 0.15`, `actionability_score >= 60.0` (includes candidates with soft flags like `MINTABLE`, unverified wallet, or `LATENCY_DECAY_RISK` that need AI check first).
     - `"WATCHLIST"`: remaining positive net-spread candidates.
   - Stage 3 `AnomalyFSM` + `AIAnalyst` runs only on Top-K (`max_ai_candidates_per_cycle = 5`) candidates in `TIER_A`/`TIER_B` ordered by `(-actionability_score, -max_single_profit_usd)`. An AI `TRAP` verdict downgrades `handoff_tier` to `"REJECTED"`.

---

### 4.4 Dual-Channel Output, Persistence & Read-Only FastAPI Console (`src/arb_monitor/ui/`, `src/arb_monitor/storage/`)

1. **Atomic File Snapshot & Parquet Archive**:
   - Every cycle atomically writes `HandoffCycleSnapshot` to `{data_dir}/handoff/latest_candidates.json` and enqueues `ExecutionCandidatePacket` records into Hive-partitioned `{data_dir}/timeseries/candidate_packets/dt=YYYY-MM-DD/*.parquet` (preserving existing `coarse_quotes` and `verified_anomalies` schemas).
   - Each `ExecutionCandidatePacket` carries `legs` (at `optimal_capital_usd`), `trial_legs` (at `recommended_trial_capital_usd = min(100.0, optimal_capital_usd)`), `risk_profile` (with `hard_reject_passed`, `soft_security_flags`, `mev_exposure_level`, `requires_mev_protection`, `downstream_checks`), `estimated_total_duration_s`, `projected_arrival_spread_pct`, `preconditions`, and `abort_guards`.

2. **Read-Only FastAPI Console & REST API (`src/arb_monitor/ui/server.py`)**:
   - `create_console_app(data_dir: Path, repo: DuckDBRepository | None = None) -> FastAPI`:
     - `GET /` — 4-tab self-contained HTML/JS console (Top-K Ranked Board + Quarantined/Rejected Drawer, Multi-Hop Step Visualizer with `$100` Trial vs Optimal toggle & Latency/MEV badges, `ExecutionCandidatePacket` JSON Inspector, L1–L3 Mapping & Per-Chain Wallet Matrix).
     - `GET /api/v1/status`, `GET /api/v1/candidates/top`, `GET /api/v1/candidates/all`, `GET /api/v1/anomalies/recent`, `GET /api/v1/mappings/summary`.
   - CLI extensions in `main.py`: `--serve`, `--ui-only`, `--host` (`127.0.0.1`), `--port` (`8787`), `--print-table` (`rich`).

---

## 5. What Is Left to the Builder

- Exact HTML/CSS styling tweaks inside `src/arb_monitor/ui/templates.py` (must work completely offline without external CDN dependencies).
- Internal helper decomposition inside `path_graph.py` and `multihop_sim.py` as long as public Pydantic models, signatures, edge caching, hard latency gates, and unit test contracts in the implementation plan match verbatim.
