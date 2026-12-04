# Arbitrage Monitor — Opportunity Recognition V2: On-Chain Multiplier Parity, Phantom-Spread Guards, Route Dominance & Adversarial LLM Audit

**Date:** `2026-12-04`  
**Status:** Approved, Implemented & Verified (305/305 pytest, 13/13 black_swan)  
**Baseline:** `897910a` (Post Phase A–D cost model, 7%+ threshold lift, focused LLM audit, bounded DFS)  
**Trigger Incident:** Live alert on `XSTRC` (`okx` `$93.79` -> `raydium` `$104.21`, `+10.66%` net spread, `32m` duration, `slope -0.0001`, `$109` buy / `$1,458` sell 15m turnover, `MULTI_HOP` via `CBBTC -> Backpack` 84s, AI verdict `TIER_B 67.9分 / 建议试单 $500`). Forensic verification proved this was a **false arbitrage trap**: OKX Unified Tokenized Stocks trades in share-equivalent units (`On-chain STRCx = OKX Shares ÷ 1.10882`), so real gross spread was `+0.20%` and net PnL was `~-2.5%`.

---

## 1. Intent & Why Now

Phase A–D closed zero-cost phantom legs and lifted thresholds to `>= 7%`. However, the `XSTRC` false positive exposed **four structural recognition blind spots** that survive high-spread thresholds because fake unit/multiplier spreads often land squarely in the `7%–30%` band:

1. **Unit & Multiplier Parity Blindspot:** `VenueAssetMapping.unit_multiplier` only parses CEX lot-prefix multipliers (`1000PEPE`), and `DexQuoteCollector` only fetches Solana `decimals`. Neither inspects SPL Token-2022 `scaledUiAmountConfig` multipliers (`STRCx ≈ 1.10882`), EVM ERC-4626/rebase ratios, nor CEX share-vs-token conversion rules (OKX Unified Tokenized Stocks).
2. **Phantom Persistent Spreads & Asymmetric Thin Turnover Pass into `TIER_B`:** `scoring.py` flags `PERSISTENT_STATIC_DISLOCATION` (blocking `TIER_A`), yet still awards full `stability_score` (`20/20`) for a flat 32-minute gap and promotes it straight into `TIER_B_AI_AUDIT_FIRST`. Meanwhile, `liquidity_score` only checks sell-side 15m turnover (`bilateral_turnover_15m_usd[1]`), ignoring `$109` buy-side turnover against a `$5,000` optimal clip (`45.9x`).
3. **Dominated Multi-Hop Routes Waste Quotes & Inflate Leg Risk:** `path_graph.py` emitted `OKX -> Raydium(STRCX->CBBTC) -> Backpack(BTC/USDC)` (84s, 2nd CEX deposit lag) without comparing against a same-chain direct stablecoin exit (`Jupiter STRCx->USDC`).
4. **Stage 3 LLM Primed for Confirmation Bias:** `ai/prompts.py` tells the model *"The upstream deterministic engine has ALREADY verified spreads, costs, duration, turnover..."*, and `AIDiligenceResult.root_cause_category` lacks a `UNIT_OR_MULTIPLIER_MISMATCH` enum, causing the LLM to rationalize a 32m flat 10.66% gap as `NEW_LISTING_FRAGMENTATION` + `SPECULATIVE_OPPORTUNITY`.

---

## 2. Goals, Non-Goals & Anti-Goals

### Goals
- **G1 (Live Multiplier Calibration):** Fetch live on-chain scaling multipliers (Solana SPL Token-2022 `scaledUiAmountConfig` + EVM ERC-4626 `convertToAssets`), align with venue unit semantics (`VenueUnitBasisRegistry`), and compute **true parity-adjusted spreads** so genuine post-calibration opportunities remain capturable while unit illusions are eliminated.
- **G2 (Fail-Closed Parity Safety):** When an asset exhibits on-chain scaling/rebase/tokenized-stock characteristics and either the live multiplier probe fails or the CEX unit basis is unknown, **quarantine** (`QUARANTINE_UNIT_UNVERIFIED`) rather than guessing `1.0`.
- **G3 (Deterministic Microstructure Hard Gates):** Eliminate full stability scoring on frozen phantom spreads, enforce **bilateral** (`min(buy, sell)`) 15m turnover-to-clip constraints, and prune multi-hop exits dominated by same-chain direct stablecoin exits.
- **G4 (Adversarial Red-Team LLM Audit):** Transform Stage 3 AI from an opportunity explainer into a **falsification-first** auditor with a structured 5-axis falsification matrix, parity/microstructure context injection, targeted search guidance, and a deterministic post-LLM verdict clamp.
- **G5 (Industry-Benchmark Verification):** Extend `black_swan.py` with `S10–S13` offline deterministic scenarios and enforce strict benchmark KPIs during 24h `validation` soak.

### Non-Goals
- No trade execution, private key handling, signing, or automated withdrawals (strict read-only invariant preserved).
- No full-catalog 24h RPC scraping of all thousands of mapped tokens during mapping rebuilds (avoids public RPC `429` storms and stale ex-date multipliers).
- No LLM participation in arithmetic, slippage, or multiplier math.

### Anti-Goals (What Would Make This a Failure)
- Letting `XSTRC` (with live `1.10882` multiplier) still surface as positive net spread or `TIER_B` alert.
- Breaking deserialization of historical Parquet/JSON records (`paper_decisions.jsonl`, `latest_candidates.json`, `asset_mapping.parquet`).
- Adding >5s p95 cycle latency or public RPC `429` bursts during regular cycles.
- Allowing an LLM hallucination to override a deterministic `UNIT_UNVERIFIED` or `parity_adjusted_net_spread_pct <= 0` block into `"OPPORTUNITY"`.

---

## 3. Global Constraints

1. **Read-Only Boundary:** Zero private keys, zero order/withdrawal/transfer API calls.
2. **Backward-Compatible Schemas:** Every new field on `SecurityReport`, `RiskProfile`, `AIDiligenceResult`, `AnomalyCandidate`, `ExecutionCandidatePacket`, `ThresholdsConfig`, and `VenueAssetMapping` MUST have safe defaults.
3. **No Cost Double-Counting:** Preserve Phase B's rule that fees already netted into aggregator `amount_out` are recorded for reporting without double-subtraction.
4. **Zero New Runtime Dependencies:** Reuse `httpx`, `pydantic`, `structlog`, and existing `DEFAULT_PUBLIC_RPC_URLS` from `gas_oracle.py` (plus optional configurable RPC overrides in `settings.yaml`).
5. **Runtime & Test Discipline:** Python 3.11 (`alpha311`), TDD RED->GREEN, `pytest -q --basetemp=.pytest_tmp`, and `python -m arb_monitor.diagnostics.black_swan --json` passing `13/13` (`S1–S13`).

---

## 4. Approaches Considered & Selected

| Approach | Summary | Trade-offs | Decision |
| :--- | :--- | :--- | :--- |
| **A (Selected): On-Demand TTL Parity Engine + Deterministic Microstructure Gates + Route Dominance Pruning + Adversarial LLM v2** | On-demand 5m-TTL Solana Token-2022 / EVM ERC-4626 parity probe + `VenueUnitBasisRegistry` in Stage 1/2; bilateral turnover & persistent-spread gates in `scoring.py`; same-chain direct-exit dominance pruning in `path_graph.py`; adversarial 5-axis falsification LLM prompt & post-verdict clamp. | Captures real post-calibration arbs without RPC 429s or stale 24h multipliers; prunes dominated multi-hops before Stage 2; cleanly separates deterministic vs. LLM duties. Medium scope (6 TDD tasks). | **Selected** |
| **B: Stage 2 Post-Calc Only + Prompt Rewrite** | Keep Stage 1/DFS untouched; only recalibrate multiplier in `multihop_sim.py` and rewrite LLM prompt. | Smaller diff, but fake 10%+ tokenized stocks still flood Stage 1/DFS budget and dominated multi-hop routes waste aggregator quotes. | Rejected |
| **C: Full-Catalog Parity Scan in 24h Mapping Build** | Probe every mapped Solana/EVM contract during `mapping/builder.py` refresh and persist in Parquet. | 24h cache goes stale across ex-dividend multiplier updates (re-creating fake spreads) and batch-probing thousands of mints triggers public RPC `429` bans. | Rejected |

---

## 5. Detailed Architecture & Component Design

### 5.1 Programmatic Layer 1 — On-Chain Token Parity & Multiplier Engine

**New module:** `src/arb_monitor/collectors/token_parity.py`

1. **`TokenParitySnapshot` (Pydantic model):**
   - `chain_id: str`, `contract_address: str`
   - `token_standard: Literal["SPL", "SPL-Token-2022", "ERC-20", "ERC-4626", "UNKNOWN"] = "UNKNOWN"`
   - `effective_multiplier: float = 1.0` (on-chain UI/share units per 1 raw token; e.g., `1.10882` for `STRCx`)
   - `has_scaled_ui_amount: bool = False`
   - `has_interest_bearing: bool = False`
   - `transfer_fee_bps: float = 0.0`
   - `is_pausable: bool = False`
   - `is_paused: bool = False`
   - `has_permanent_delegate: bool = False`
   - `is_non_transferable: bool = False`
   - `has_transfer_hook: bool = False`
   - `probe_succeeded: bool = True`
   - `probe_error: str | None = None`
   - `fetched_at: datetime`

2. **On-Demand TTL Probing (`TokenParityCollector`):**
   - TTL cache default: `300s` (5 minutes), keyed by `(chain_id, normalized_contract)`. Deduplicates in-flight probes via `asyncio.Task` map (mirroring `DexQuoteCollector._decimals_inflight`).
   - **Solana (`solana:mainnet`):** Single JSON-RPC `getAccountInfo(mint, {"encoding": "jsonParsed"})`.
     - If `owner == "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"`, set `token_standard = "SPL-Token-2022"`.
     - Parse `value.data.parsed.info.extensions`:
       - `scaledUiAmountConfig`: read `state.multiplier`, `state.newMultiplier`, `state.newMultiplierEffectiveTimestamp`; compare against current UTC unix timestamp (with optional `Clock` offset) to pick active `effective_multiplier`.
       - `transferFeeConfig`: extract active `newerTransferFee` / `olderTransferFee` `transferFeeBasisPoints`.
       - `pausableConfig` / `pausable`: set `is_pausable = True`, `is_paused = bool(state.get("paused"))`.
       - `permanentDelegate`, `nonTransferable`, `transferHook`, `interestBearingConfig`: set corresponding booleans.
   - **EVM (`eip155:*`):** Only probed on demand for candidate tokens matching vault/rebase/tokenized-equity heuristics (or flagged `PERSISTENT_STATIC_DISLOCATION`), via `eth_call` to `convertToAssets(uint256)` (`0x07a2d13a` with `10**decimals`) to detect ERC-4626 share-to-asset ratio `!= 1.0`.
   - **Trigger scope:** Probed only for (a) symbols/canonical IDs tagged as tokenized stocks/RWA (`tokenized-stock`, `xstock`, or OKX `X*` UTS patterns), (b) Stage 1 coarse candidates passing coarse spread threshold before Stage 2 simulation. Keeps RPC volume tiny (<20 calls/cycle).

3. **Venue Unit Basis Registry (`VenueUnitBasisRegistry`):**
   - Determines whether a CEX trades an asset in `SHARE_EQUIVALENT`, `RAW_TOKEN`, or `UNKNOWN`:
     - `okx` + tokenized stock / UTS (`"tokenized-stock"` in `canonical_id` or `xstocks` / `X<TICKER>` mapping to `<TICKER>x` Solana mint): `SHARE_EQUIVALENT`.
     - `kraken` + xStocks (`*x` tokenized equities): `SHARE_EQUIVALENT`.
     - Standard crypto spots (non-scaled, `effective_multiplier == 1.0`): `RAW_TOKEN`.
     - Any other CEX trading a token with `has_scaled_ui_amount == True` or `abs(effective_multiplier - 1.0) > 1e-4`: `UNKNOWN` (triggers fail-closed quarantine).

4. **Calibration Math in `multihop_sim.py` & Stage 1 Coarse Normalization:**
   - Carry `token_parity: dict[tuple[str, str], TokenParitySnapshot]` and `cex_unit_basis: dict[tuple[str, str], str]` on `ResolvedEdgeData`.
   - **`ONCHAIN_WITHDRAW` (CEX `SHARE_EQUIVALENT` -> On-chain `RAW_TOKEN`):**
     `arrived_raw_tokens = (in_shares / effective_multiplier) - withdraw_fee_tokens`
     Record `guard_note = f"parity_withdraw_div:{effective_multiplier:.6f}"`.
   - **`ONCHAIN_DEPOSIT` (On-chain `RAW_TOKEN` -> CEX `SHARE_EQUIVALENT`):**
     `credited_shares = out_raw_tokens * effective_multiplier`
     Record `guard_note = f"parity_deposit_mul:{effective_multiplier:.6f}"`.
   - **Stage 1 Coarse Alignment (`pipeline.py`):** Before Stage 1 coarse graph discovery, if a CEX quote is `SHARE_EQUIVALENT` and a cached `TokenParitySnapshot` has `effective_multiplier != 1.0`, normalize the CEX coarse reference price for raw-token comparison (`raw_equiv_price = share_price * effective_multiplier`) so phantom 10% spreads do not pollute DFS.
   - **Fail-Closed Gate:** If `has_scaled_ui_amount` (or `abs(effective_multiplier - 1.0) > 1e-4`) AND (`not probe_succeeded` OR `cex_unit_basis == "UNKNOWN"`), emit dislocation flag `UNIT_PARITY_UNVERIFIED` -> routes straight to `QUARANTINED`.
   - Also propagate Token-2022 `transfer_fee_bps / 10_000.0` into `SecurityReport.transfer_fee` (`max(goplus_fee, onchain_fee)`) and `is_paused` / `is_non_transferable` into `SecurityReport.transfer_pausable = True`.

---

### 5.2 Programmatic Layer 2 — Phantom Spread, Bilateral Turnover & Scoring Gates

**Files:** `src/arb_monitor/engine/scoring.py`, `src/arb_monitor/engine/sanity_guard.py`, `src/arb_monitor/config.py`

1. **Bilateral 15m Turnover Gate (`ThresholdsConfig` + `scoring.py`):**
   - Add config defaults:
     - `min_bilateral_turnover_15m_usd: float = 500.0`
     - `max_clip_to_15m_turnover_ratio: float = 2.0` (warn/flag when `optimal_size_usd / min_15m_turnover > 2.0`, hard-cap `recommended_trial` / `liquidity_score`)
   - Compute `min_side_turnover = min(bilateral_turnover_15m_usd[0], bilateral_turnover_15m_usd[1])`.
   - Replace sell-only `turnover_coverage_ratio = sell_15m / optimal_size` with bilateral `min_side_turnover / optimal_size`.
   - Emit `LOW_BUY_TURNOVER` in `execution_risk_flags` when `buy_15m < min_bilateral_turnover_15m_usd` (mirroring `LOW_SELL_TURNOVER`), and `CLIP_EXCEEDS_TURNOVER` when `optimal_size_usd > max_clip_to_15m_turnover_ratio * max(min_side_turnover, 1.0)`.
   - In `TIER_B_AI_AUDIT_FIRST` classification: require `min_side_turnover >= thresholds.min_bilateral_turnover_15m_usd` (unless explicitly overridden in a black-swan profile); otherwise downgrade to `WATCHLIST`.

2. **Frozen Phantom Spread Scoring & Tier Gating (`scoring.py`):**
   - When `PERSISTENT_STATIC_DISLOCATION` is triggered (`duration >= persistent_dislocation_min_minutes`, `abs(slope) <= persistent_dislocation_max_abs_decay_slope`, `spread >= persistent_dislocation_min_spread_pct`):
     - **Stop rewarding flat frozen spreads:** Cap `stability_score` at `6.0` (instead of `20.0`) so phantom flat gaps cannot inflate total score into `TIER_B`.
     - If `unit_parity_verified` is not explicitly `True` for a tokenized/scaled asset, append `PHANTOM_PERSISTENT_SPREAD` to `dislocation_flags` -> `QUARANTINED`.
     - Even when parity is verified, `PERSISTENT_STATIC_DISLOCATION` forces `TIER_B_AI_AUDIT_FIRST` (never `TIER_A`) and sets `requires_adversarial_falsification = True` in the LLM payload.

---

### 5.3 Programmatic Layer 3 — Same-Chain Direct-Exit Route Dominance Pruning

**File:** `src/arb_monitor/engine/path_graph.py`

- After DFS collects candidate paths for a `(target_canonical_id, entry_venue)` group:
  - Identify any direct same-chain exit path ending in `DEX_SWAP -> USD_STABLE` (no trailing `ONCHAIN_DEPOSIT -> CEX_SPOT_SELL`).
  - For any `MULTI_HOP` path that shares the same `entry_venue` and `transfer_chain_id` but appends a trailing `ONCHAIN_DEPOSIT -> CEX_SPOT_SELL` (extra latency $\Delta t = t_{\text{multi}} - t_{\text{direct}} > 0$):
    - Compute required latency risk hurdle: $\text{hurdle} = \Delta t \times \text{dominance\_latency\_hurdle\_bps\_per\_s} / 10000$ (configurable default `1.0 bps/s`, e.g., +80s requires at least +0.80% extra coarse net spread).
    - If `multi.coarse_net_spread_pct <= direct.coarse_net_spread_pct + hurdle`, prune the dominated multi-hop path and increment cycle telemetry counter `pruned_dominated_multihop_count`.
  - This eliminates redundant routes like `OKX -> Raydium(STRCX->CBBTC) -> Backpack` whenever `OKX -> Jupiter(STRCX->USDC)` is economically superior after latency risk.

---

### 5.4 LLM Layer — Adversarial Red-Team Falsifier

**Files:** `src/arb_monitor/models/alert.py`, `src/arb_monitor/ai/prompts.py`, `src/arb_monitor/ai/analyst.py`, `src/arb_monitor/notifier/webhook.py`

1. **Schema Upgrades (`models/alert.py` — 100% backward-compatible):**
   - Extend `AIDiligenceResult.root_cause_category` literals with:
     - `"UNIT_OR_MULTIPLIER_MISMATCH"`
     - `"PHANTOM_LIQUIDITY_TRAP"`
     - `"DOMINATED_OR_STALE_ROUTE"`
   - Add `FalsificationAxisResult(status: Literal["PASS", "FAIL", "UNKNOWN"], evidence: str = "")` and `FalsificationMatrix`:
     - `U1_unit_parity: FalsificationAxisResult`
     - `U2_settlement_path: FalsificationAxisResult`
     - `U3_liquidity_reality: FalsificationAxisResult`
     - `U4_route_dominance: FalsificationAxisResult`
     - `U5_offchain_events: FalsificationAxisResult`
   - Add `falsification_matrix: FalsificationMatrix | None = None` on `AIDiligenceResult`.

2. **Structured Context Payload (`ai/prompts.py`):**
   - Add `token_parity` block to `build_analyst_user_payload`: `token_standard`, `effective_multiplier`, `cex_unit_basis`, `unit_parity_verified`, `onchain_extensions` (`has_scaled_ui_amount`, `transfer_fee_bps`, `is_pausable`, `has_permanent_delegate`).
   - Add `microstructure_checks` block: `min_15m_turnover_usd`, `clip_to_min_turnover_ratio`, `persistent_static_dislocation`, `direct_same_chain_exit_spread_pct` (if available).
   - Add `suggested_search_queries` (2 deterministic high-signal queries, e.g., `"{symbol} {buy_venue} withdrawal conversion ratio OR multiplier OR rebase"` and `"{symbol} {sell_venue} deposit status OR corporate action"`).

3. **Adversarial System Prompt Directive (`ai/prompts.py`):**
   - **Delete confirmation-bias premise** ("upstream engine has ALREADY verified...").
   - **Inject Falsification-First Mandate:**
     - Presume guilt (`LIKELY_TRAP`) for any `>= 3%` spread persisting `>= 10m` with near-zero slope or any tokenized-stock/RWA/Token-2022 asset until all 5 axes (`U1–U5`) are cleared with primary evidence.
     - Explicitly forbid using `NEW_LISTING_FRAGMENTATION` to rationalize `>= 5%` persistent flat spreads.
     - Require `U1_unit_parity` to verify 1:1 withdrawal/deposit unit equivalence (`On-chain qty vs CEX unit`).
     - Keep Phase C's 3 concise output modules (`venue_asset_risk`, `automation_complexity`, `trade_scale`) + new `falsification_matrix`.

4. **Deterministic Post-LLM Safety Clamp (`ai/analyst.py`):**
   - Update `map_diligence_to_verdict_label(result, candidate)` (preserving default `candidate=None` for backward compatibility):
     - If `candidate` has `UNIT_PARITY_UNVERIFIED` or `PHANTOM_PERSISTENT_SPREAD` in `dislocation_flags`, OR `trigger_net_spread_pct <= 0.0`, OR `result.falsification_matrix` has `U1_unit_parity.status == "FAIL"`, clamp verdict to `"TRAP"` regardless of LLM optimism.

5. **WeCom / Feishu / Telegram Card Enhancement (`notifier/webhook.py`):**
   - Display concise parity status (`乘数校准: 1.10882 已对齐` or `未验证`) and `U1–U5` summary when `falsification_matrix` is present.

---

### 5.5 Verification & Industry Benchmark Criteria

1. **Extend `src/arb_monitor/diagnostics/black_swan.py` (`S1–S13`):**
   - **`S10` (`xstrc_scaled_ui_multiplier_trap`):** Replay `XSTRC` (`OKX $93.79` share-equivalent vs `Raydium $104.21` raw, live Token-2022 `scaledUiAmountConfig.multiplier = 1.10882`) -> calibrated net spread `<= 0%`, classified `REJECTED` (must NOT reach `TIER_B`).
   - **`S11` (`persistent_flat_phantom_spread_gate`):** 32m flat `10.66%` spread (`slope = -0.0001`) -> `stability_score <= 6.0`, `TIER_A` blocked, and unverified tokenized asset routed to `QUARANTINED`.
   - **`S12` (`asymmetric_thin_buy_turnover_gate`):** `$109` buy 15m turnover / `$1,458` sell / `$5,000` clip -> `LOW_BUY_TURNOVER` + `CLIP_EXCEEDS_TURNOVER` flagged, downgraded from `TIER_B` to `WATCHLIST`.
   - **`S13` (`dominated_multihop_route_pruning`):** `OKX -> Raydium(STRCX->CBBTC) -> Backpack` (84s, 8.0%) vs `OKX -> Jupiter(STRCX->USDC)` (12s, 7.8%) -> dominated 84s multi-hop pruned (`+0.20%` edge < `+0.72%` latency hurdle).
2. **24h Validation Soak KPIs (Before `production.example.yaml` Promotion):**
   - Known unit/multiplier/rebase trap catch rate: **100%**.
   - `TIER_B` structural false-positive rate: **< 5%**.
   - Dominated trailing-CEX multi-hop leak rate: **0%**.
   - Public RPC `429` count from `token_parity`: **0** (or cleanly circuit-broken with fail-closed quarantine).

---

## 6. Builder Discretion (Explicitly Left to Implementation Plan)

- Exact helper method names inside `TokenParityCollector` and `VenueUnitBasisRegistry`.
- Exact LRU/max-entries cap for the 5m TTL parity cache (suggested default: `1024` entries).
- Exact Chinese wording of the 1-line parity badge in `notifier/webhook.py`.
