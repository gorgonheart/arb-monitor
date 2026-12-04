# Arbitrage Monitor — Opportunity Recognition V2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate false-positive arbitrage traps (such as `XSTRC +10.66%` Token-2022 multiplier illusions, frozen phantom spreads, single-side thin turnover, and dominated multi-hop routes) through live on-chain parity calibration, deterministic microstructure gates, route dominance pruning, and an adversarial falsification-first Stage 3 LLM auditor.

**Architecture:** Six incremental, backward-compatible TDD tasks across `collectors/token_parity.py`, `engine/multihop_sim.py`, `engine/scoring.py`, `engine/path_graph.py`, `models/alert.py`, `ai/prompts.py`, `ai/analyst.py`, `notifier/webhook.py`, `pipeline.py`, and `diagnostics/black_swan.py`. Deterministic code owns all unit math, parity safety, turnover bounds, and route pruning; Stage 3 LLM acts as a red-team falsifier clamped by post-LLM safety rules.

**Tech Stack:** Python 3.11 (`C:\Users\Administrator\miniconda3\envs\alpha311\python.exe`), Pydantic v2, asyncio, httpx, structlog, pytest.

**Spec:** `docs/superpowers/specs/2026-12-04-arb-monitor-opportunity-recognition-v2-design.md`

## Global Constraints

- Strict read-only boundary: zero private keys, zero order/withdrawal/transfer execution calls.
- Backward-compatible schemas: every new field on Pydantic models (`SecurityReport`, `RiskProfile`, `AIDiligenceResult`, `AnomalyCandidate`, `ThresholdsConfig`, `ResolvedEdgeData`) MUST carry a safe default so historical Parquet/JSON files deserialize cleanly.
- No cost double-counting: fees already netted into aggregator `amount_out` are logged for visibility without double-subtraction.
- Zero new runtime dependencies: reuse `httpx`, `pydantic`, `structlog`, and `DEFAULT_PUBLIC_RPC_URLS` from `gas_oracle.py`.
- All pytest runs on Windows use `C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest ... --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider` with `PYTHONPATH=E:/arbitrage/src`.

## Review Focus

1. **Future-dated `newMultiplierEffectiveTimestamp` on Solana `scaledUiAmountConfig`:** When `now_ts < newMultiplierEffectiveTimestamp`, `TokenParityCollector` MUST use `state.multiplier`, NOT `state.newMultiplier` (pinned in Task 1).
2. **RPC failure / timeout on a tokenized stock (`XSTRC`):** Probe failure MUST return `probe_succeeded=False` and trigger `UNIT_PARITY_UNVERIFIED` -> `QUARANTINED`, never silently assume `1.0` and promote into `TIER_A`/`TIER_B` (pinned in Task 1 & Task 2).
3. **Zero or missing buy-side 15m turnover (`$0` or `$109`):** Must not divide by zero when computing `clip_to_min_turnover_ratio` and must block `TIER_B` promotion (pinned in Task 3).
4. **Legitimate multi-hop route that genuinely beats direct DEX exit by more than the latency hurdle:** Dominance pruning MUST preserve a multi-hop route when `multi_spread > direct_spread + hurdle` (pinned in Task 4).
5. **Legacy LLM JSON payloads missing `falsification_matrix` & optimistic LLM overriding unverified parity:** Historical `AIDiligenceResult` JSON without `falsification_matrix` MUST still deserialize, and `map_diligence_to_verdict_label` MUST clamp optimistic LLM outputs to `"TRAP"` when `U1=FAIL` or `UNIT_PARITY_UNVERIFIED` is present (pinned in Task 5).

---

## File Structure

- Create: `src/arb_monitor/collectors/token_parity.py` — `TokenParitySnapshot`, `TokenParityCollector` (Solana Token-2022 + EVM ERC-4626 on-demand TTL prober), `resolve_venue_unit_basis`.
- Modify: `src/arb_monitor/config.py` — add `min_bilateral_turnover_15m_usd`, `max_clip_to_15m_turnover_ratio`, `dominance_latency_hurdle_bps_per_s`, `token_parity_cache_ttl_s`.
- Modify: `src/arb_monitor/engine/multihop_sim.py` — add `token_parity` & `cex_unit_basis` to `ResolvedEdgeData`; apply `÷ M` on `ONCHAIN_WITHDRAW` and `× M` on `ONCHAIN_DEPOSIT`.
- Modify: `src/arb_monitor/pipeline.py` — instantiate `TokenParityCollector`, probe candidate mints on demand, apply Stage 1 coarse alignment for cached `SHARE_EQUIVALENT` quotes, merge Token-2022 transfer fee / pause flags into `SecurityReport`, emit `UNIT_PARITY_UNVERIFIED` fail-closed dislocation flag.
- Modify: `src/arb_monitor/engine/scoring.py` — bilateral 15m turnover scoring/flags/gate, `PERSISTENT_STATIC_DISLOCATION` stability score cap (`<= 6.0`) and unverified tokenized quarantine.
- Modify: `src/arb_monitor/engine/path_graph.py` — `_prune_dominated_multihop_paths()` after DFS dedup.
- Modify: `src/arb_monitor/models/alert.py` — `FalsificationAxisResult`, `FalsificationMatrix`, expanded `root_cause_category`, optional `falsification_matrix` on `AIDiligenceResult`, optional `token_parity` dict on `AnomalyCandidate`.
- Modify: `src/arb_monitor/ai/prompts.py` — Falsification-First System Prompt + `token_parity`, `microstructure_checks`, `suggested_search_queries` payload blocks.
- Modify: `src/arb_monitor/ai/analyst.py` — deterministic safety clamp in `map_diligence_to_verdict_label(result, candidate=None)`.
- Modify: `src/arb_monitor/notifier/webhook.py` — concise parity badge & falsification summary in alert cards.
- Modify: `src/arb_monitor/diagnostics/black_swan.py` — add `S10–S13` offline regression scenarios.

---

### Task 1: On-Chain Token Parity Collector & Venue Unit Basis Registry

**Files:**
- Create: `src/arb_monitor/collectors/token_parity.py`
- Test: `tests/unit/test_token_parity.py`

**Interfaces:**
- Produces:
  - `TokenParitySnapshot(BaseModel)` with fields: `chain_id`, `contract_address`, `token_standard`, `effective_multiplier`, `has_scaled_ui_amount`, `has_interest_bearing`, `transfer_fee_bps`, `is_pausable`, `is_paused`, `has_permanent_delegate`, `is_non_transferable`, `has_transfer_hook`, `probe_succeeded`, `probe_error`, `fetched_at`.
  - `VenueUnitBasis = Literal["SHARE_EQUIVALENT", "RAW_TOKEN", "UNKNOWN"]`
  - `resolve_venue_unit_basis(venue_name: str, canonical_id: str, venue_symbol: str, parity: TokenParitySnapshot | None = None) -> VenueUnitBasis`
  - `TokenParityCollector(rpc_urls: Mapping[str, str] | None = None, *, ttl_s: float = 300.0, timeout_s: float = 5.0, client: httpx.AsyncClient | None = None)`
    - `async def get_parity(self, chain_id: str, contract_address: str, *, now_ts: float | None = None) -> TokenParitySnapshot`
    - `def get_cached(self, chain_id: str, contract_address: str, *, now_ts: float | None = None) -> TokenParitySnapshot | None`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_token_parity.py`**

```python
import pytest, httpx
from arb_monitor.collectors.token_parity import (
    TokenParityCollector,
    TokenParitySnapshot,
    resolve_venue_unit_basis,
)

@pytest.mark.asyncio
async def test_solana_scaled_ui_amount_active_and_future_timestamp():
    # Mock getAccountInfo jsonParsed with Token-2022 owner + scaledUiAmountConfig
    # multiplier="1.10882", newMultiplier="1.12000", newMultiplierEffectiveTimestamp=2_000_000_000
    # Assert now_ts=1_800_000_000 -> effective_multiplier == pytest.approx(1.10882), has_scaled_ui_amount is True
    # Assert now_ts=2_000_000_001 (new collector) -> effective_multiplier == pytest.approx(1.12)
    ...

@pytest.mark.asyncio
async def test_solana_token2022_transfer_fee_and_pausable_extensions():
    # Mock transferFeeConfig (newerTransferFee.transferFeeBasisPoints=50), pausableConfig (paused=True), permanentDelegate
    # Assert transfer_fee_bps == 50.0, is_pausable is True, is_paused is True, has_permanent_delegate is True
    ...

@pytest.mark.asyncio
async def test_evm_erc4626_convert_to_assets_multiplier():
    # Mock eth_call returning hex(int(1.15 * 10**18)) -> token_standard=="ERC-4626", effective_multiplier==pytest.approx(1.15)
    ...

@pytest.mark.asyncio
async def test_rpc_error_returns_fail_closed_snapshot():
    # Mock 500/timeout -> probe_succeeded is False, probe_error is not None
    ...

def test_resolve_venue_unit_basis_okx_kraken_and_unknown():
    scaled = TokenParitySnapshot(chain_id="solana:mainnet", contract_address="Xs78", has_scaled_ui_amount=True, effective_multiplier=1.10882)
    assert resolve_venue_unit_basis("okx", "strcx-tokenized-stock", "XSTRC", scaled) == "SHARE_EQUIVALENT"
    assert resolve_venue_unit_basis("kraken", "strcx-tokenized-stock", "STRCx", scaled) == "SHARE_EQUIVALENT"
    assert resolve_venue_unit_basis("bybit", "strcx-tokenized-stock", "STRCX", scaled) == "UNKNOWN"
    assert resolve_venue_unit_basis("okx", "solana", "SOL", None) == "RAW_TOKEN"
```

- [ ] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_token_parity.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: FAIL (`ModuleNotFoundError`)

- [ ] **Step 3: Implement `src/arb_monitor/collectors/token_parity.py`**
  - Reuse `DEFAULT_PUBLIC_RPC_URLS` from `arb_monitor.collectors.gas_oracle` and `normalize_contract_address` from `arb_monitor.mapping.chain_normalizer`.
  - Implement TTL cache (`ttl_s=300.0`, max `1024` entries) + in-flight `asyncio.Task` deduplication.
  - Implement Solana `getAccountInfo(mint, {"encoding": "jsonParsed"})` parser for `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb` extensions and EVM `eth_call` (`0x07a2d13a` + padded `10**18`) ERC-4626 probe.

- [ ] **Step 4: Run targeted tests and confirm GREEN**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_token_parity.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: PASS

- [ ] **Step 5: Commit Task 1**
  - `git -C E:\arbitrage add src/arb_monitor/collectors/token_parity.py tests/unit/test_token_parity.py && git -C E:\arbitrage commit -m "feat(collectors): add on-demand TokenParityCollector and VenueUnitBasisRegistry"`

---

### Task 2: Parity-Adjusted Multi-Hop Simulation & Stage 1/2 Pipeline Wiring

**Files:**
- Modify: `src/arb_monitor/engine/multihop_sim.py` (`ResolvedEdgeData`, `ONCHAIN_WITHDRAW`, `ONCHAIN_DEPOSIT`)
- Modify: `src/arb_monitor/pipeline.py` (`MonitorPipeline.__init__`, `_prefetch_edge_cache`, `_collect_stage1_quotes`, `_evaluate_candidate`, `run_cycle`)
- Test: `tests/unit/test_multihop_parity_calibration.py`

**Interfaces:**
- Consumes: `TokenParitySnapshot`, `TokenParityCollector`, `resolve_venue_unit_basis` from Task 1.
- Produces:
  - `ResolvedEdgeData.token_parity: dict[tuple[str, str], TokenParitySnapshot] = Field(default_factory=dict)`
  - `ResolvedEdgeData.cex_unit_basis: dict[tuple[str, str], str] = Field(default_factory=dict)` (keyed by `(venue_lower, canonical_id)`)
  - Dislocation flag `"UNIT_PARITY_UNVERIFIED"` emitted when a scaled/tokenized asset has `not probe_succeeded` or `cex_unit_basis == "UNKNOWN"`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_multihop_parity_calibration.py`**
  - `test_xstrc_withdraw_applies_scaled_multiplier_and_turns_spread_negative`: simulates `OKX XSTRC ($93.79)` -> `ONCHAIN_WITHDRAW` (with `SHARE_EQUIVALENT` + `effective_multiplier=1.10882`) -> `DEX_SWAP Raydium ($104.21)`; asserts `arrived_tokens == pytest.approx(shares / 1.10882, rel=1e-4)`, `guard_note` contains `"parity_withdraw_div:1.108820"`, and `net_spread_pct < 0.0`.
  - `test_deposit_applies_scaled_multiplier_inverse`: simulates `DEX -> ONCHAIN_DEPOSIT -> OKX` (`SHARE_EQUIVALENT` + `1.10882`); asserts `credited_shares == pytest.approx(raw_tokens * 1.10882, rel=1e-4)` and `guard_note` contains `"parity_deposit_mul:1.108820"`.
  - `test_unverified_parity_or_failed_probe_emits_quarantine_flag`: asserts `detect_parity_dislocation_flags(parity, basis)` returns `["UNIT_PARITY_UNVERIFIED"]` when `has_scaled_ui_amount=True` and `basis=="UNKNOWN"`, or when `is_tokenized_stock=True` and `probe_succeeded=False`.

- [ ] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_multihop_parity_calibration.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: FAIL

- [ ] **Step 3: Implement parity calibration in `src/arb_monitor/engine/multihop_sim.py` and wire `TokenParityCollector` in `src/arb_monitor/pipeline.py`**
  - In `multihop_sim.py`: extend `ResolvedEdgeData`; on `ONCHAIN_WITHDRAW`, if `(leg.venue.lower(), leg.in_asset_id)` has `SHARE_EQUIVALENT` and `(leg.chain_id, norm_contract)` has `effective_multiplier != 1.0`, divide `current_amount` by `effective_multiplier` before subtracting `fixed_fee_tokens` and record `guard_note`; on `ONCHAIN_DEPOSIT`, multiply `out_amount` by `effective_multiplier` and record `guard_note`.
  - In `pipeline.py`: instantiate `TokenParityCollector`, probe candidate mints on demand in `_prefetch_edge_cache` (and pre-align Stage 1 coarse quotes when cached `SHARE_EQUIVALENT` parity exists), merge Token-2022 `transfer_fee_bps / 10_000.0` and `is_paused`/`is_non_transferable` into `SecurityReport`, and append `"UNIT_PARITY_UNVERIFIED"` to `dislocation_flags` on fail-closed conditions.

- [ ] **Step 4: Run targeted & existing multihop tests and confirm GREEN**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_multihop_parity_calibration.py tests/unit/test_multihop_sim.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: PASS

- [ ] **Step 5: Commit Task 2**
  - `git -C E:\arbitrage add src/arb_monitor/engine/multihop_sim.py src/arb_monitor/pipeline.py tests/unit/test_multihop_parity_calibration.py && git -C E:\arbitrage commit -m "feat(engine,pipeline): calibrate Token-2022/ERC-4626 multipliers in simulation and Stage 1/2"`

---

### Task 3: Bilateral Turnover Gate & Frozen Phantom Spread Hardening

**Files:**
- Modify: `src/arb_monitor/config.py` (`ThresholdsConfig`)
- Modify: `src/arb_monitor/engine/scoring.py` (`score_and_classify_candidate`)
- Test: `tests/unit/test_scoring_recognition_v2.py`

**Interfaces:**
- Produces:
  - `ThresholdsConfig.min_bilateral_turnover_15m_usd: float = 500.0`
  - `ThresholdsConfig.max_clip_to_15m_turnover_ratio: float = 2.0`
  - `ThresholdsConfig.dominance_latency_hurdle_bps_per_s: float = 1.0`
  - `ThresholdsConfig.token_parity_cache_ttl_s: float = 300.0`
  - `score_and_classify_candidate(..., unit_parity_verified: bool = True)` (backward-compatible default) emitting `LOW_BUY_TURNOVER`, `CLIP_EXCEEDS_TURNOVER`, capped `stability_score <= 6.0` on `PERSISTENT_STATIC_DISLOCATION`, and `PHANTOM_PERSISTENT_SPREAD` quarantine when `not unit_parity_verified` on a persistent static dislocation.

- [ ] **Step 1: Write failing tests in `tests/unit/test_scoring_recognition_v2.py`**
  - `test_persistent_static_dislocation_caps_stability_score_and_quarantines_unverified`: 32m duration, `-0.0001` slope, `10.66%` spread -> `breakdown.stability_score <= 6.0`; when `unit_parity_verified=False`, `tier == "QUARANTINED"` and `"PHANTOM_PERSISTENT_SPREAD"` in `risk_profile.dislocation_flags`.
  - `test_asymmetric_thin_buy_turnover_blocks_tier_b_and_flags_clip_ratio`: `bilateral_turnover_15m_usd=(109.0, 1458.0)`, `optimal_size_usd=5000.0` -> `"LOW_BUY_TURNOVER"` and `"CLIP_EXCEEDS_TURNOVER"` in `execution_risk_flags`, `tier == "WATCHLIST"`.
  - `test_zero_buy_turnover_does_not_raise_zero_division`: `bilateral_turnover_15m_usd=(0.0, 2000.0)` -> safe finite score, `tier == "WATCHLIST"`.

- [ ] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_scoring_recognition_v2.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: FAIL

- [ ] **Step 3: Implement bilateral turnover & persistent-spread hardening in `src/arb_monitor/config.py` and `src/arb_monitor/engine/scoring.py`**
  - Add the 4 `ThresholdsConfig` fields with safe defaults.
  - In `scoring.py`: compute `min_side_turnover = min(buy_15m, sell_15m)`; base `liquidity_score` on `min_side_turnover / optimal_size_usd`; emit `LOW_BUY_TURNOVER` and `CLIP_EXCEEDS_TURNOVER`; require `min_side_turnover >= thresholds.min_bilateral_turnover_15m_usd` for `TIER_B`; cap `stability_score` at `6.0` when `PERSISTENT_STATIC_DISLOCATION` is active; add `PHANTOM_PERSISTENT_SPREAD` to `dislocation_list` when `PERSISTENT_STATIC_DISLOCATION` and `not unit_parity_verified`.

- [ ] **Step 4: Run targeted & existing scoring tests and confirm GREEN**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_scoring_recognition_v2.py tests/unit/test_cycle_stability_and_scoring.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: PASS

- [ ] **Step 5: Commit Task 3**
  - `git -C E:\arbitrage add src/arb_monitor/config.py src/arb_monitor/engine/scoring.py tests/unit/test_scoring_recognition_v2.py && git -C E:\arbitrage commit -m "feat(scoring): enforce bilateral 15m turnover gate and cap frozen phantom spread scores"`

---

### Task 4: Same-Chain Direct-Exit Route Dominance Pruning

**Files:**
- Modify: `src/arb_monitor/engine/path_graph.py` (`_prune_dominated_multihop_paths`, `discover_multihop_paths`)
- Test: `tests/unit/test_route_dominance_pruning.py`

**Interfaces:**
- Produces:
  - `prune_dominated_multihop_paths(paths: Sequence[CandidatePath], *, latency_hurdle_bps_per_s: float = 1.0) -> tuple[list[CandidatePath], int]`
  - Optional parameter `dominance_latency_hurdle_bps_per_s: float = 1.0` on `discover_multihop_paths()`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_route_dominance_pruning.py`**
  - `test_prunes_trailing_cex_multihop_dominated_by_same_chain_dex_exit`: `OKX -> Raydium(STRCX->CBBTC) -> Backpack` (84s, 8.0%) vs `OKX -> Jupiter(STRCX->USDC)` (12s, 7.8%) -> returns only the 12s direct exit and `pruned_count == 1`.
  - `test_keeps_multihop_when_edge_exceeds_latency_hurdle`: `84s, 10.5%` vs `12s, 7.8%` (`+2.7% > +0.72%` hurdle) -> both retained, `pruned_count == 0`.

- [ ] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_route_dominance_pruning.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: FAIL

- [ ] **Step 3: Implement `prune_dominated_multihop_paths` and wire into `discover_multihop_paths` in `src/arb_monitor/engine/path_graph.py`**
  - Group candidate paths by `(target_canonical_id, entry_venue, transfer_chain_id)`. Find best direct same-chain exit (ends with `DEX_SWAP` into a USD stablecoin, no trailing `ONCHAIN_DEPOSIT`/`CEX_SPOT_SELL`). Prune trailing-CEX multi-hop paths whose `coarse_net_spread_pct <= direct.coarse_net_spread_pct + max(0, multi_s - direct_s) * latency_hurdle_bps_per_s / 10_000.0`.

- [ ] **Step 4: Run targeted & existing path_graph tests and confirm GREEN**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_route_dominance_pruning.py tests/unit/test_path_graph.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: PASS

- [ ] **Step 5: Commit Task 4**
  - `git -C E:\arbitrage add src/arb_monitor/engine/path_graph.py tests/unit/test_route_dominance_pruning.py && git -C E:\arbitrage commit -m "feat(graph): prune multi-hop exits dominated by same-chain direct stablecoin swaps"`

---

### Task 5: Adversarial Red-Team LLM Audit, Context Contract & Post-Verdict Clamp

**Files:**
- Modify: `src/arb_monitor/models/alert.py` (`FalsificationAxisResult`, `FalsificationMatrix`, `AIDiligenceResult`, `AnomalyCandidate`)
- Modify: `src/arb_monitor/ai/prompts.py` (`SYSTEM_PROMPT_DIRECTIVE`, `build_analyst_user_payload`)
- Modify: `src/arb_monitor/ai/analyst.py` (`map_diligence_to_verdict_label`, `AIAnalyst.analyze`)
- Modify: `src/arb_monitor/notifier/webhook.py` (parity badge & falsification summary rendering)
- Test: `tests/unit/test_adversarial_llm_audit.py`

**Interfaces:**
- Produces:
  - `FalsificationAxisResult(status: Literal["PASS", "FAIL", "UNKNOWN"], evidence: str = "")`
  - `FalsificationMatrix(U1_unit_parity, U2_settlement_path, U3_liquidity_reality, U4_route_dominance, U5_offchain_events)`
  - `AIDiligenceResult.falsification_matrix: FalsificationMatrix | None = None` and new `root_cause_category` literals (`UNIT_OR_MULTIPLIER_MISMATCH`, `PHANTOM_LIQUIDITY_TRAP`, `DOMINATED_OR_STALE_ROUTE`).
  - `AnomalyCandidate.token_parity: dict[str, Any] | None = None`
  - `map_diligence_to_verdict_label(result: AIDiligenceResult, candidate: AnomalyCandidate | None = None) -> Literal["OPPORTUNITY", "TRAP"]`

- [ ] **Step 1: Write failing tests in `tests/unit/test_adversarial_llm_audit.py`**
  - `test_legacy_ai_diligence_json_without_falsification_matrix_still_validates`
  - `test_prompt_directive_removes_confirmation_bias_and_requires_five_axis_falsification`: asserts `"ALREADY verified"` NOT in `SYSTEM_PROMPT_DIRECTIVE` and `"U1_unit_parity"` in `SYSTEM_PROMPT_DIRECTIVE`.
  - `test_payload_includes_token_parity_microstructure_and_suggested_queries`
  - `test_post_llm_clamp_forces_trap_on_u1_fail_or_unverified_parity`: asserts optimistic `SPECULATIVE_OPPORTUNITY` is clamped to `"TRAP"` when `U1_unit_parity.status == "FAIL"` OR `"UNIT_PARITY_UNVERIFIED"` in `candidate.risk_profile.dislocation_flags` OR `candidate.trigger_net_spread_pct <= 0.0`.

- [ ] **Step 2: Run targeted tests and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_adversarial_llm_audit.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: FAIL

- [ ] **Step 3: Implement schema, adversarial prompt, post-LLM clamp, and webhook parity badge**
  - Update `models/alert.py`, `ai/prompts.py`, `ai/analyst.py`, and `notifier/webhook.py` per Spec Section 5.4.

- [ ] **Step 4: Run targeted & existing AI/notifier tests and confirm GREEN**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_adversarial_llm_audit.py tests/unit/test_ai_analyst.py tests/unit/test_webhook_notifier.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: PASS

- [ ] **Step 5: Commit Task 5**
  - `git -C E:\arbitrage add src/arb_monitor/models/alert.py src/arb_monitor/ai/prompts.py src/arb_monitor/ai/analyst.py src/arb_monitor/notifier/webhook.py tests/unit/test_adversarial_llm_audit.py && git -C E:\arbitrage commit -m "feat(ai,notifier): upgrade Stage 3 LLM to adversarial 5-axis falsifier with deterministic clamp"`

---

### Task 6: Black-Swan Regression Suite Expansion (`S10–S13`) & Full Gate Signoff

**Files:**
- Modify: `src/arb_monitor/diagnostics/black_swan.py`
- Test: `tests/unit/test_black_swan_v2.py`

**Interfaces:**
- Consumes: Task 1–5 public functions (`TokenParitySnapshot`, `simulate_multihop_path`, `score_and_classify_candidate`, `prune_dominated_multihop_paths`, `map_diligence_to_verdict_label`).
- Produces: `run_black_swan_suite()` returning `total_scenarios == 13` (`S1–S13`) with `passed == True`.

- [ ] **Step 1: Write failing test in `tests/unit/test_black_swan_v2.py`**
  - `test_black_swan_suite_passes_all_13_scenarios_including_s10_to_s13`: runs `run_black_swan_suite()` and asserts `report.passed is True`, `report.total_scenarios == 13`, and scenario IDs `S10`, `S11`, `S12`, `S13` are all `passed is True`.

- [ ] **Step 2: Run targeted test and confirm RED**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest tests/unit/test_black_swan_v2.py -v --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Expected: FAIL (`total_scenarios == 9`)

- [ ] **Step 3: Implement `S10–S13` in `src/arb_monitor/diagnostics/black_swan.py`**
  - `S10`: `XSTRC` `1.10882` Token-2022 multiplier replay -> calibrated net spread `<= 0%`, `REJECTED`.
  - `S11`: 32m flat `10.66%` phantom spread -> `stability_score <= 6.0`, unverified tokenized asset `QUARANTINED`.
  - `S12`: `$109` buy / `$1,458` sell vs `$5,000` clip -> `LOW_BUY_TURNOVER` + `CLIP_EXCEEDS_TURNOVER`, `WATCHLIST`.
  - `S13`: `OKX -> Raydium(STRCX->CBBTC) -> Backpack` (84s, 8.0%) vs `OKX -> Jupiter(STRCX->USDC)` (12s, 7.8%) -> dominated multi-hop pruned.

- [ ] **Step 4: Run full verification gate (`pytest` + `black_swan --json`)**
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m pytest -q --basetemp=E:/arbitrage/.pytest_tmp -p no:cacheprovider`
  - Run: `PYTHONPATH=E:/arbitrage/src C:\Users\Administrator\miniconda3\envs\alpha311\python.exe -m arb_monitor.diagnostics.black_swan --json`
  - Expected: All pytest tests PASS, `black_swan` reports `13/13` PASS.

- [ ] **Step 5: Commit Task 6**
  - `git -C E:\arbitrage add src/arb_monitor/diagnostics/black_swan.py tests/unit/test_black_swan_v2.py && git -C E:\arbitrage commit -m "test(black_swan): add S10-S13 Opportunity Recognition V2 regression scenarios"`
