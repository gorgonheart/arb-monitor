# Web3 Cross-Venue Multi-Hop Arbitrage Intelligence & AI Trial-Execution Handoff (Phase 2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.
> **Execution Split:** `agy-b` CLI (`--model gemini-4-hydrogen-high`) executes Tasks 1–6 via TDD in `conda alpha311`; the coordinating session performs per-task and final acceptance reviews.

**Goal:** Upgrade `arb-monitor` from Phase 1's 2-endpoint scanner into a dynamic L1–L3 cross-venue/cross-chain asset alignment engine, an extensible hub-constrained 2–4 hop arbitrage path finder & latency-gated flow simulator, a multi-factor `0–100` Actionability Scorer with two-layer on-chain risk tagging, and a dual-channel `ExecutionCandidatePacket` handoff + read-only `FastAPI` Web Console for downstream AI Analysis & `$100` Trial-Execution.

**Architecture:** Extends the existing hexagonal architecture in `src/arb_monitor/` without breaking Phase 1 schemas or CLI flags. Pure deterministic modules (`engine/sanity_guard.py`, `engine/path_graph.py`, `engine/multihop_sim.py`, `engine/scoring.py`) remain 100% I/O-free; Stage 0 adds per-network wallet backfill + 5-minute incremental `load_markets`/wallet overlay; Stage 2 shares orderbooks, generalized pair DEX ladders, LI.FI bridge quotes, and GoPlus reports via a per-cycle `Stage2EdgeCache` while hard-rejecting bridges `> 600s` or total path durations `> 900s`; outputs write atomically to `data/handoff/latest_candidates.json` + `candidate_packets` Hive Parquet and are served by a read-only `FastAPI` console.

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `pydantic 2.11`, `pydantic-settings`, `ccxt 4.5.53`, `httpx 0.27`, `polars 1.36`, `pyarrow 17.0`, `duckdb 2.0`, `fastapi`, `uvicorn`, `rich`, `structlog`, `pytest`, `pytest-asyncio`, `respx` (ALL pre-installed in `alpha311` — zero `pip install`).

**Spec:** [docs/superpowers/specs/2026-11-26-arb-monitor-phase2-design.md](../specs/2026-11-26-arb-monitor-phase2-design.md)

## Global Constraints

- **Observation-Only Invariant**: Zero private keys, zero trading/withdrawal write calls, zero MEV bundle submission inside `E:/arbitrage`. Read-only APIs and local read-only console only.
- **Deterministic Math Invariant**: All multi-hop graph discovery, flow simulation, latency gating, split/MEV heuristics, and `0–100` actionability scoring live exclusively in `src/arb_monitor/engine/` with zero network or disk I/O.
- **Repository & Environment Isolation**:
  - Working repository root: `E:/arbitrage` (independent Git repo; NEVER run `git` commands in or modify files outside `E:/arbitrage`).
  - Python interpreter: `C:/Users/Administrator/miniconda3/envs/alpha311/python.exe` (NEVER run `pip install` or modify environment packages).
  - Standard pytest command from `E:/arbitrage`:
    ```powershell
    $env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
    ```
- **Backward Compatibility**: All 40 existing Phase 1 tests MUST continue to pass; existing `coarse_quotes` and `verified_anomalies` Parquet schemas and CLI flags (`--once`, `--dry-run`, `--config`, `--max-cycles`, `--data-dir`, `--fixture-bundle`) MUST remain intact.
- **Address Casing & CAIP-2 Rule**: EVM (`eip155:*`) contract addresses MUST be normalized to lowercase `0x...`; Solana (`solana:mainnet`) mint addresses MUST preserve exact Base58 case.
- **Canonical Phase 2 Constants**:
  - Multi-hop bounds: `2 <= hop_count <= 4` (`max_transform_hops = 4`), `leg_count <= 6` (`max_total_legs = 6`), at most 1 non-hub target `canonical_id` per path.
  - Dynamic hub promotion floors: `hub_min_volume_24h_usd = 5_000_000.0`, `hub_min_dex_liquidity_usd = 500_000.0`, `max_dynamic_hubs = 20`.
  - Hard latency ceilings: `max_single_bridge_seconds = 600` (10m), `max_total_path_duration_s = 900` (15m), `min_projected_arrival_spread_pct = 0.05` (5%).
  - Actionability tiers: `TIER_A_TRIAL_EXEC` (`score >= 75.0`, `wallet_status_verified == True`, `net_spread >= 0.20`, `net_profit >= 35.0`, `consecutive_duration_min >= 2`, no soft security flags, no `LATENCY_DECAY_RISK`, no `low_sell_turnover_warning`); `TIER_B_AI_AUDIT_FIRST` (`score >= 60.0`, `net_spread >= 0.15`, `consecutive_duration_min >= 2`); `REJECTED` (`hard_reject` or latency exceeded or `optimal_size_usd <= 0` or `net_spread < 0.15` or `net_profit < 25.0`); `QUARANTINED` (`dislocation_flags` non-empty).
  - Trial execution defaults: `trial_capital_usd = 100.0`, `leg_slippage_guard_bps = 100` (1.0%), `max_ai_candidates_per_cycle = 5`, `max_cycle_gap_s = 180.0`.

## Review Focus

1. **Multi-Day / Slow Canonical Bridge Leakage** — A LI.FI quote returning a 7-day (`604800s`) or 30-minute (`1800s`) bridge route with a 40% net spread must NEVER pass as feasible; `simulate_multihop_path` must mark it `feasible=False, infeasible_reason="bridge_latency_exceeded"` (pinned in Task 3 tests).
2. **Non-USD Cross-Pair Orderbook Unit Mixing** — Walking a `TOKEN/ETH` or `TOKEN/SOL` CEX orderbook using USD-normalized prices instead of quote-asset (`ETH`/`SOL`) prices corrupts multi-hop quantities; `simulate_multihop_path` must consume quote-denominated `OrderBookSnapshot` for non-USD pairs and propagate exact `ETH`/`SOL` token quantities across legs (pinned in Task 2 & Task 3 tests).
3. **Soft Risk (`MINTABLE`) vs. Hard Risk (`HONEYPOT`) Confusion** — A legitimate bridged/RWA token with `is_mintable=True` must NOT be hard-rejected as `TRAP` (unlike `is_honeypot=True`), yet must NOT bypass AI audit into `TIER_A_TRIAL_EXEC`; it must land in `TIER_B_AI_AUDIT_FIRST` with `"MINTABLE"` in `risk_profile.soft_security_flags` and downstream checks populated (pinned in Task 4 tests).
4. **Discovery-Cycle Gap Resetting Persistence** — When Cycle 1 runs at `19:20:30` and Cycle 2 runs at `19:22:23` (skipping `19:21` due to a 95s discovery scan), `compute_stability_metrics` with `observed_buckets=[19:20, 19:22]` and `max_cycle_gap_s=180.0` must report `consecutive_duration_min == 2`, whereas if a `19:21` bucket WAS observed with spread `< 0.15`, it must reset to `1` (pinned in Task 4 tests).
5. **Empty / Missing Handoff Directory on `--ui-only` Cold Start** — Starting the FastAPI console against a fresh `data_dir` before any cycle has written `handoff/latest_candidates.json` or `asset_mapping.parquet` must return HTTP `200` with clean empty payloads on all `/api/v1/*` routes and render `GET /` without 500 errors (pinned in Task 6 tests).

---

## File Structure

- **Modify**: `config/chain_registry.yaml`, `config/settings.example.yaml`, `src/arb_monitor/config.py`
- **Modify**: `src/arb_monitor/models/__init__.py`, `src/arb_monitor/models/asset.py`, `src/arb_monitor/models/analysis.py`
- **Create**: `src/arb_monitor/models/path.py`, `src/arb_monitor/models/handoff.py`
- **Modify**: `src/arb_monitor/mapping/sources.py`, `src/arb_monitor/mapping/builder.py`, `src/arb_monitor/collectors/cex_ccxt.py`, `src/arb_monitor/collectors/dex_quote.py`
- **Create**: `src/arb_monitor/engine/sanity_guard.py`, `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/engine/multihop_sim.py`, `src/arb_monitor/engine/scoring.py`
- **Modify**: `src/arb_monitor/engine/__init__.py`, `src/arb_monitor/engine/stability_calc.py`
- **Modify**: `src/arb_monitor/storage/sink.py`, `src/arb_monitor/storage/repository.py`, `src/arb_monitor/ai/prompts.py`, `src/arb_monitor/pipeline.py`
- **Create**: `src/arb_monitor/ui/__init__.py`, `src/arb_monitor/ui/templates.py`, `src/arb_monitor/ui/server.py`
- **Modify**: `src/arb_monitor/main.py`, `README.md`
- **Create Tests & Fixtures**:
  - `tests/unit/test_phase2_models_and_config.py`
  - `tests/unit/test_dynamic_mapping_and_sanity_guard.py`
  - `tests/unit/test_multihop_graph_and_sim.py`
  - `tests/unit/test_cycle_stability_and_scoring.py`
  - `tests/integration/test_phase2_multihop_pipeline.py`
  - `tests/unit/test_console_api_and_cli.py`
  - `tests/fixtures/recorded_multihop_bundle.json`

---

### Pre-Flight Step (Before Task 1)

If Phase 1 P1–P5 tweaks (`config/settings.example.yaml`, `src/arb_monitor/{config,main,pipeline}.py`, `src/arb_monitor/mapping/sources.py`, `tests/unit/test_whitelist_and_runtime_fixes.py`) are uncommitted in `E:/arbitrage`, run pytest to verify baseline green (`40 passed`) and commit them as a clean Phase 1 checkpoint (`fix(phase1): adaptive dex whitelist, windows loop policy, proxy routing, and 429 retry`) before starting Task 1.

---

### Task 1: Config, Expanded Hub & Latency Chain Registry, and Phase 2 Domain Models

**Files:**
- Modify: `config/chain_registry.yaml`, `config/settings.example.yaml`, `src/arb_monitor/config.py`
- Modify: `src/arb_monitor/models/asset.py`, `src/arb_monitor/models/analysis.py`, `src/arb_monitor/models/__init__.py`
- Create: `src/arb_monitor/models/path.py`, `src/arb_monitor/models/handoff.py`
- Test: `tests/unit/test_phase2_models_and_config.py`

**Interfaces:**
- Produces in `models/asset.py`:
  - `ChainInfo` extended with `hub_tokens: dict[str, QuoteTokenInfo] = Field(default_factory=dict)`, `estimated_withdraw_s: int = 60`, `estimated_deposit_s: int = 90`, `estimated_swap_s: int = 10`, `mev_public_mempool: bool = False`.
- Produces in `models/analysis.py`:
  - `RouteType = Literal["CEX_CEX", "CEX_DEX", "DEX_CEX", "DEX_DEX_CROSSCHAIN", "MULTI_HOP"]`.
- Produces in `models/path.py`:
  - `LegKind = Literal["CEX_SPOT_BUY", "CEX_SPOT_SELL", "DEX_SWAP", "ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT", "ONCHAIN_TRANSFER", "CROSSCHAIN_BRIDGE"]`
  - `PathLegSpec(step: int, kind: LegKind, venue: str, chain_id: str | None = None, dest_chain_id: str | None = None, dest_venue: str | None = None, pair_or_route: str, in_asset_id: str, out_asset_id: str, in_symbol: str, out_symbol: str, in_contract: str | None = None, out_contract: str | None = None, in_decimals: int = 18, out_decimals: int = 18, coarse_rate: float = 1.0, fee_rate: float = 0.0, fixed_fee_tokens: float = 0.0, min_amount_tokens: float = 0.0, estimated_gas_usd: float = 0.0, estimated_seconds: int = 10, wallet_status_verified: bool = True, pool_liquidity_usd: float | None = None, vol_15m_usd: float = 0.0)`
  - `CandidatePath(ts: datetime, target_canonical_id: str, target_symbol: str, route_type: RouteType, path_signature: str, path_summary: str, legs: list[PathLegSpec], hop_count: int, leg_count: int, estimated_total_duration_s: int, coarse_net_spread_pct: float, raw_spread_pct: float, entry_venue: str, exit_venue: str)`
  - `SimulatedLegResult(step: int, kind: LegKind, venue: str, chain_id: str | None, pair_or_route: str, in_asset: str, out_asset: str, in_contract: str | None, out_contract: str | None, in_amount: float, out_amount: float, min_out_amount: float, fee_usd: float, estimated_seconds: int, price_impact_pct: float = 0.0, guard_note: str = "")`
  - `MultiHopSimulation(simulation: SpreadSimulation, leg_results: list[SimulatedLegResult], estimated_total_duration_s: int = 0, max_leg_price_impact_pct: float = 0.0)`
- Produces in `models/handoff.py`:
  - `HandoffTier = Literal["TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST", "WATCHLIST", "QUARANTINED", "REJECTED"]`
  - `MEVExposureLevel = Literal["NONE", "LOW", "MEDIUM", "HIGH"]`
  - `RiskProfile(hard_reject_passed: bool, hard_reject_reasons: list[str] = Field(default_factory=list), soft_security_flags: list[str] = Field(default_factory=list), dislocation_flags: list[str] = Field(default_factory=list), execution_risk_flags: list[str] = Field(default_factory=list), mev_exposure_level: MEVExposureLevel = "NONE", requires_mev_protection: bool = False, downstream_checks: list[str] = Field(default_factory=list))`
  - `ScoreBreakdown(profit_score: float, liquidity_score: float, stability_score: float, trust_score: float, timeliness_simplicity_score: float)`
  - `ExecutionLegSpec` (same fields as `SimulatedLegResult` with `expected_out_amount: float` alias/field)
  - `ExecutionCandidatePacket` (exact fields from Spec §4.4)
  - `HandoffCycleSnapshot` (exact fields from Spec §4.4)
- Produces in `config.py`:
  - `ConsoleConfig(enabled: bool = False, host: str = "127.0.0.1", port: int = 8787)`
  - `ThresholdsConfig` extended with `max_transform_hops: int = 4`, `max_total_legs: int = 6`, `multihop_coarse_spread_pct: float = 0.12`, `max_stage2_candidates_per_cycle: int = 25`, `max_single_bridge_seconds: int = 600`, `max_total_path_duration_s: int = 900`, `min_projected_arrival_spread_pct: float = 0.05`, `min_handoff_net_spread_pct: float = 0.15`, `min_net_profit_usd: float = 25.0`, `tier_a_min_profit_usd: float = 35.0`, `tier_a_min_score: float = 75.0`, `tier_b_min_score: float = 60.0`, `trial_capital_usd: float = 100.0`, `leg_slippage_guard_bps: int = 100`, `max_ai_candidates_per_cycle: int = 5`, `max_cycle_gap_s: float = 180.0`, `core_hub_symbols: list[str]` (expanded default: `["USDT", "USDC", "FDUSD", "DAI", "ETH", "WETH", "BTC", "WBTC", "CBBTC", "SOL", "WSOL", "BNB", "WBNB", "ARB", "AVAX", "POL"]`), `enable_dynamic_hubs: bool = True`, `hub_min_volume_24h_usd: float = 5_000_000.0`, `hub_min_dex_liquidity_usd: float = 500_000.0`, `max_dynamic_hubs: int = 20`.
  - `SchedulerConfig` extended with `incremental_mapping_refresh_s: float = 300.0`, `coingecko_max_ticker_pages: int = 10`.

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_phase2_models_and_config.py`**

```python
from datetime import datetime, timezone
from pathlib import Path
from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.models.handoff import ExecutionCandidatePacket, ExecutionLegSpec, RiskProfile, ScoreBreakdown
from arb_monitor.models.path import CandidatePath, PathLegSpec


def test_chain_registry_loads_expanded_hubs_and_latency_defaults():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    sol = reg.get_chain("solana:mainnet")
    base = reg.get_chain("eip155:8453")
    arb = reg.get_chain("eip155:42161")
    bsc = reg.get_chain("eip155:56")
    eth = reg.get_chain("eip155:1")
    assert sol is not None and "SOL" in sol.hub_tokens and "USDC" in sol.hub_tokens and "USDT" in sol.hub_tokens
    assert sol.hub_tokens["SOL"].address == "So11111111111111111111111111111111111111112"
    assert base is not None and "ETH" in base.hub_tokens and "cbBTC" in base.hub_tokens
    assert arb is not None and "ARB" in arb.hub_tokens and "WBTC" in arb.hub_tokens
    assert bsc is not None and "BNB" in bsc.hub_tokens and bsc.mev_public_mempool is True
    assert eth is not None and eth.estimated_deposit_s >= 180 and eth.mev_public_mempool is True


def test_settings_example_loads_phase2_latency_hub_and_scoring_defaults():
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    assert settings.thresholds.max_transform_hops == 4
    assert settings.thresholds.max_total_legs == 6
    assert settings.thresholds.max_single_bridge_seconds == 600
    assert settings.thresholds.max_total_path_duration_s == 900
    assert settings.thresholds.enable_dynamic_hubs is True
    assert len(settings.thresholds.core_hub_symbols) > 5
    assert settings.scheduler.incremental_mapping_refresh_s == 300.0
    assert settings.scheduler.coingecko_max_ticker_pages == 10
    assert settings.console.port == 8787


def test_execution_candidate_packet_roundtrip_json():
    now = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)
    leg = ExecutionLegSpec(
        step=1, kind="CEX_SPOT_BUY", venue="binance", chain_id=None,
        pair_or_route="SOL/USDT", in_asset="USDT", out_asset="SOL",
        in_contract=None, out_contract=None, in_amount=100.0,
        expected_out_amount=0.6889, min_out_amount=0.6820,
        fee_usd=0.1, estimated_seconds=2, guard_note="ok",
    )
    pkt = ExecutionCandidatePacket(
        candidate_id="cand_1", ts=now, rank=1, handoff_tier="TIER_A_TRIAL_EXEC",
        actionability_score=85.0,
        score_breakdown=ScoreBreakdown(profit_score=26.0, liquidity_score=22.0, stability_score=17.0, trust_score=13.0, timeliness_simplicity_score=7.0),
        target_canonical_id="popcat", target_symbol="POPCAT", route_type="MULTI_HOP",
        path_signature="sig_1", path_summary="USDT->SOL->POPCAT->USDT",
        hop_count=3, leg_count=4, estimated_total_duration_s=95,
        recommended_trial_capital_usd=100.0, optimal_capital_usd=1000.0, max_viable_capital_usd=2500.0,
        raw_spread_pct=0.26, net_spread_500_pct=0.24, expected_net_spread_pct=0.23, expected_net_profit_usd=230.0,
        projected_arrival_spread_pct=0.22,
        wallet_status_verified=True, risk_profile=RiskProfile(hard_reject_passed=True),
        legs=[leg], trial_legs=[leg],
    )
    restored = ExecutionCandidatePacket.model_validate_json(pkt.model_dump_json())
    assert restored.packet_version == "2.0"
    assert restored.legs[0].min_out_amount == 0.6820
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_phase2_models_and_config.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL (`ModuleNotFoundError` for `arb_monitor.models.handoff` / `path`)

- [ ] **Step 3: Implement `models/path.py`, `models/handoff.py`, and extend `models/asset.py`, `models/analysis.py`, `models/__init__.py`, `config.py`, `config/chain_registry.yaml`, `config/settings.example.yaml`**

- [ ] **Step 4: Run full unit test suite to verify GREEN and zero regressions**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: All existing 40 tests + new Task 1 tests PASS.

- [ ] **Step 5: Commit**

```bash
git add config/ src/arb_monitor/config.py src/arb_monitor/models/ tests/unit/test_phase2_models_and_config.py
git commit -m "feat(phase2): add expanded hub registry, latency configs, and multi-hop handoff models"
```

---

### Task 2: L1–L3 Dynamic Asset Alignment, Per-Chain Wallet Overlay & Sanity/MEV Guard

**Files:**
- Modify: `src/arb_monitor/mapping/sources.py`, `src/arb_monitor/mapping/builder.py`, `src/arb_monitor/collectors/cex_ccxt.py`
- Create: `src/arb_monitor/engine/sanity_guard.py`
- Modify: `src/arb_monitor/engine/__init__.py`
- Test: `tests/unit/test_dynamic_mapping_and_sanity_guard.py`

**Interfaces:**
- Consumes: `ChainInfo.hub_tokens`, `ChainRegistry` from Task 1.
- Produces in `mapping/sources.py`:
  - `fetch_coingecko_exchange_tickers(..., max_pages: int = 10, page_delay_s: float = 0.25)` with early stop after 2 consecutive zero-addition pages.
- Produces in `mapping/builder.py`:
  - `AssetMappingBuilder.build_mappings(...)` backfilling contract-less `RawCEXCurrencyNetwork` wallet status/fees onto CoinGecko-verified `(venue_name, coingecko_id, chain_id, norm_addr)` rows (`wallet_status_verified = True`) and ensuring `chain_registry.hub_tokens` deterministic DEX/onchain entries.
- Produces in `collectors/cex_ccxt.py`:
  - `WalletNetworkState(BaseModel)`: `deposit_enabled: bool | None`, `withdraw_enabled: bool | None`, `withdraw_fee_tokens: float | None`, `min_withdraw_tokens: float | None`, `verified: bool = True`.
  - `CEXCollector.get_wallet_network_states() -> dict[tuple[str, str | None], WalletNetworkState]`
  - `CEXCollector.fetch_raw_orderbook_and_vol15m(symbol: str, *, quote_usd_rate: float, unit_multiplier: Decimal = Decimal("1"), now_ts: datetime | None = None, limit: int = 50) -> tuple[OrderBookSnapshot | None, OrderBookSnapshot | None, float]` returning `(usd_book, raw_quote_book, vol_15m_usd)`.
- Produces in `engine/sanity_guard.py`:
  - `detect_price_dislocation_suspect(buy_price_usd: float, sell_price_usd: float, *, canonical_id: str, wallet_status_verified: bool, sell_vol_15m_usd: float) -> list[str]`
  - `estimate_mev_exposure(*, capital_usd: float, dex_pool_liquidity_usd: float | None, price_impact_pct: float, chain_public_mempool: bool, has_dex_leg: bool) -> tuple[MEVExposureLevel, list[str]]`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_dynamic_mapping_and_sanity_guard.py`**

```python
from pathlib import Path
from arb_monitor.engine.sanity_guard import detect_price_dislocation_suspect, estimate_mev_exposure
from arb_monitor.mapping.builder import AssetMappingBuilder
from arb_monitor.mapping.chain_normalizer import ChainRegistry
from arb_monitor.mapping.sources import RawCEXCurrencyNetwork, RawCoinGeckoCoin, RawCoinGeckoExchangeTicker


def test_wallet_backfill_merges_contractless_cex_network_onto_verified_cg_contract():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    builder = AssetMappingBuilder(reg, enabled_chains=["eip155:56"])
    cex_nets = [
        RawCEXCurrencyNetwork(
            venue_name="gate", currency_code="ACE", raw_network="BEP20", chain_id="eip155:56",
            contract_address=None, deposit_enabled=False, withdraw_enabled=True, withdraw_fee=1.5, min_withdraw=5.0,
        )
    ]
    cg_coins = [RawCoinGeckoCoin(id="endurance", symbol="ace", name="Endurance", platforms={"binance-smart-chain": "0xc27a719105a987b4c34116223cae8bd8f4b5def4"})]
    cg_tickers = [RawCoinGeckoExchangeTicker(venue_name="gate", base="ACE", target="USDT", coin_id="endurance")]

    mappings = builder.build_mappings(cex_nets, cg_coins, [], cg_tickers)
    gate_ace = next(m for m in mappings if m.venue_type == "CEX" and m.venue_name == "gate" and m.canonical_id == "endurance")
    assert gate_ace.wallet_status_verified is True
    assert gate_ace.deposit_enabled is False
    assert gate_ace.withdraw_fee_tokens == 1.5
    assert gate_ace.min_withdraw_tokens == 5.0


def test_split_dislocation_and_mev_exposure_guards():
    flags = detect_price_dislocation_suspect(
        60.25, 587.06, canonical_id="netflix-ondo-tokenized-stock", wallet_status_verified=False, sell_vol_15m_usd=1200.0
    )
    assert "CORP_ACTION_SPLIT_SUSPECT" in flags

    normal_flags = detect_price_dislocation_suspect(
        1.00, 1.25, canonical_id="popcat", wallet_status_verified=True, sell_vol_15m_usd=25000.0
    )
    assert normal_flags == []

    mev_lvl, mev_notes = estimate_mev_exposure(
        capital_usd=2500.0, dex_pool_liquidity_usd=20000.0, price_impact_pct=0.025, chain_public_mempool=True, has_dex_leg=True
    )
    assert mev_lvl == "HIGH"
    assert len(mev_notes) >= 1
```

Also add a test verifying `CEXCollector.get_wallet_network_states()` returns per-`(code, chain_id)` fees/flags and `fetch_raw_orderbook_and_vol15m()` preserves exact quote-asset (`ETH`) ask/bid prices alongside USD-normalized prices.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_dynamic_mapping_and_sanity_guard.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `engine/sanity_guard.py` and updates to `mapping/sources.py`, `mapping/builder.py`, `collectors/cex_ccxt.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_dynamic_mapping_and_sanity_guard.py tests/unit/test_mapping_builder.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/mapping/ src/arb_monitor/collectors/cex_ccxt.py src/arb_monitor/engine/sanity_guard.py src/arb_monitor/engine/__init__.py tests/unit/test_dynamic_mapping_and_sanity_guard.py
git commit -m "feat(phase2): add L1-L3 wallet backfill, raw cross-pair books, and split/MEV guards"
```

---

### Task 3: Extensible Hub-Constrained Multi-Hop Path Graph, Pair DEX Quotes & Latency-Gated Flow Simulator

**Files:**
- Modify: `src/arb_monitor/collectors/dex_quote.py`
- Create: `src/arb_monitor/engine/path_graph.py`, `src/arb_monitor/engine/multihop_sim.py`
- Modify: `src/arb_monitor/engine/__init__.py`
- Test: `tests/unit/test_multihop_graph_and_sim.py`

**Interfaces:**
- Consumes: `CandidatePath`, `PathLegSpec`, `MultiHopSimulation`, `SimulatedLegResult`, `ChainInfo` (Task 1); `OrderBookSnapshot`, `DexQuoteLadder`, `BridgeQuoteLadder`, `SecurityReport`.
- Produces in `collectors/dex_quote.py`:
  - `DexQuoteCollector.fetch_pair_ladder(chain_info: ChainInfo, *, from_token: str, from_decimals: int, to_token: str, to_decimals: int, anchor_inputs: Sequence[float], side: Literal["BUY", "SELL"] = "BUY") -> DexQuoteLadder | None`
- Produces in `engine/path_graph.py`:
  - `select_active_hub_ids(quotes: Sequence[CoarseQuote], mappings: Sequence[VenueAssetMapping], *, core_hub_symbols: Sequence[str], enable_dynamic_hubs: bool = True, hub_min_volume_24h_usd: float = 5_000_000.0, hub_min_dex_liquidity_usd: float = 500_000.0, max_dynamic_hubs: int = 20) -> set[str]`
  - `discover_multihop_paths(quotes: Sequence[CoarseQuote], mappings: Sequence[VenueAssetMapping], chain_registry: ChainRegistry, *, cex_taker_fees: dict[str, float], core_hub_symbols: Sequence[str], enable_dynamic_hubs: bool = True, hub_min_volume_24h_usd: float = 5_000_000.0, hub_min_dex_liquidity_usd: float = 500_000.0, max_dynamic_hubs: int = 20, max_transform_hops: int = 4, max_total_legs: int = 6, min_coarse_net_spread_pct: float = 0.12, min_dex_liquidity_usd: float = 5000.0, min_volume_24h_usd: float = 10000.0, max_total_path_duration_s: int = 900, max_paths: int = 25) -> list[CandidatePath]`
- Produces in `engine/multihop_sim.py`:
  - `ResolvedEdgeData(BaseModel)`: `cex_books_usd: dict[tuple[str, str], OrderBookSnapshot]`, `cex_books_raw: dict[tuple[str, str], OrderBookSnapshot]`, `dex_ladders: dict[tuple[str, str, str], DexQuoteLadder]`, `bridge_ladders: dict[tuple[str, str, str, str], BridgeQuoteLadder]`, `security_by_contract: dict[tuple[str, str], SecurityReport]`.
  - `simulate_multihop_path(capital_usd: float, path: CandidatePath, edge_data: ResolvedEdgeData, *, max_single_bridge_seconds: int = 600, max_total_path_duration_s: int = 900, leg_slippage_guard_bps: int = 100) -> MultiHopSimulation`
  - `simulate_multihop_ladder(path: CandidatePath, edge_data: ResolvedEdgeData, *, ladder_usd: Sequence[float] = (100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0), max_single_bridge_seconds: int = 600, max_total_path_duration_s: int = 900, leg_slippage_guard_bps: int = 100) -> list[MultiHopSimulation]`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_multihop_graph_and_sim.py`**

Include tests pinning:
1. `test_dynamic_hub_promotion_beyond_5_core_hubs`: A liquid token (`JITO` / `ARB` / `CAKE`) with `$8M` 24h volume and `$900k` DEX liquidity across 2 venues is auto-promoted into `select_active_hub_ids(...)`, while a `$50k` microcap is NOT promoted.
2. `test_discover_4_leg_crosschain_dex_bridge_cex_and_hub_bypass_paths`: Graph discovery finds BOTH (a) `DEX(Base) -> Bridge(Base->Arb) -> Deposit(OKX) -> Sell(OKX)` AND (b) `CEX(Binance USDT->SOL) -> Withdraw SOL -> DEX(Raydium SOL->POPCAT) -> Deposit(Gate) -> Sell(Gate POPCAT/USDT)` within `hop_count <= 4, leg_count <= 6`.
3. `test_simulate_multihop_rejects_slow_canonical_bridge_and_total_latency`: A `BridgeQuoteLadder` tier with `estimated_seconds=1800` (30m) or `604800` (7 days) returns `feasible=False, infeasible_reason="bridge_latency_exceeded"`; a path whose summed leg durations exceed `max_total_path_duration_s=900` returns `feasible=False, infeasible_reason="path_latency_exceeded"`.
4. `test_simulate_multihop_non_usd_cross_pair_exact_quote_book`: `USDT -> ETH (Binance ETH/USDT) -> TOKEN (Binance TOKEN/ETH raw quote book) -> Withdraw -> DEX Sell TOKEN->USDC` propagates exact `ETH` quantities without USD-rounding corruption and applies `leg_slippage_guard_bps=100` (`min_out_amount == out_amount * 0.99`) on trade/swap legs.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_multihop_graph_and_sim.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `DexQuoteCollector.fetch_pair_ladder`, `engine/path_graph.py`, and `engine/multihop_sim.py`**

Key algorithm notes:
- In `discover_multihop_paths`, group quotes by `(location_key, canonical_id)`, build adjacency edges for `CEX_SPOT_BUY`/`CEX_SPOT_SELL`, `DEX_SWAP`, `ONCHAIN_WITHDRAW`, `ONCHAIN_DEPOSIT`, `ONCHAIN_TRANSFER`, and `CROSSCHAIN_BRIDGE` (only between enabled chains for the same `canonical_id` where both chains have verified mappings), and run bounded DFS from `("ANCHOR", "USD")` back to `("ANCHOR", "USD")` with strict pruning (`hop_count <= max_transform_hops`, `leg_count <= max_total_legs`, `<= 1` non-hub `canonical_id`, `cumulative_duration_s <= max_total_path_duration_s`).
- In `simulate_multihop_path`, walk legs sequentially; for `CEX_SPOT_BUY` on a non-USD quote pair (`TOKEN/ETH`), walk `cex_books_raw[(venue, pair)].asks` spending `current_amount` of `ETH`; for `CEX_SPOT_SELL` on a non-USD quote pair, walk `cex_books_raw[(venue, pair)].bids` selling `current_amount` of `TOKEN`.

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_multihop_graph_and_sim.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/collectors/dex_quote.py src/arb_monitor/engine/path_graph.py src/arb_monitor/engine/multihop_sim.py src/arb_monitor/engine/__init__.py tests/unit/test_multihop_graph_and_sim.py
git commit -m "feat(phase2): add extensible hub multi-hop graph engine and latency-gated flow simulator"
```

---

### Task 4: Cycle-Aware Stability, Two-Layer Risk Profiling & Actionability Scoring

**Files:**
- Modify: `src/arb_monitor/engine/stability_calc.py`, `src/arb_monitor/storage/repository.py`
- Create: `src/arb_monitor/engine/scoring.py`
- Modify: `src/arb_monitor/engine/__init__.py`
- Test: `tests/unit/test_cycle_stability_and_scoring.py`

**Interfaces:**
- Consumes: `CandidatePath`, `MultiHopSimulation`, `CapacityProfile`, `StabilityMetrics`, `SecurityReport`, `HandoffTier`, `RiskProfile`, `ScoreBreakdown`, `ExecutionCandidatePacket`.
- Produces in `engine/stability_calc.py`:
  - `compute_stability_metrics(..., observed_buckets: Sequence[datetime] | None = None, max_cycle_gap_s: float = 180.0) -> StabilityMetrics`
- Produces in `storage/repository.py`:
  - `DuckDBRepository.query_route_stability(..., max_cycle_gap_s: float = 180.0) -> StabilityMetrics` passing global observed cycle buckets from `coarse_quotes` into `compute_stability_metrics`.
- Produces in `engine/scoring.py`:
  - `score_and_classify_candidate(*, path: CandidatePath, capacity: CapacityProfile, stability: StabilityMetrics, security: SecurityReport | None, trigger_net_spread_pct: float, wallet_status_verified: bool, estimated_total_duration_s: int, max_leg_price_impact_pct: float, dex_pool_liquidity_usd: float | None, chain_public_mempool: bool, dislocation_flags: Sequence[str], thresholds: ThresholdsConfig, latency_rejected_reason: str | None = None) -> tuple[float, ScoreBreakdown, HandoffTier, RiskProfile, float]` (last return is `projected_arrival_spread_pct`).
  - `build_execution_candidate_packet(*, ts: datetime, rank: int, path: CandidatePath, capacity: CapacityProfile, optimal_sim: MultiHopSimulation | None, trial_sim: MultiHopSimulation | None, stability: StabilityMetrics, score: float, score_breakdown: ScoreBreakdown, handoff_tier: HandoffTier, risk_profile: RiskProfile, trigger_net_spread_pct: float, projected_arrival_spread_pct: float, wallet_status_verified: bool, ai_verdict: AIVerdictLabel = "SKIPPED", ai_diligence: AIDiligenceResult | None = None, thresholds: ThresholdsConfig) -> ExecutionCandidatePacket`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_cycle_stability_and_scoring.py`**

Pin all 4 core behaviors:
1. `test_cycle_aware_stability_bridges_discovery_scan_gap_and_resets_on_missing_route`: `observed_buckets=[19:20, 19:22]` (95s discovery gap `<= 180s`) gives `consecutive_duration_min == 2`; adding an observed `19:21` cycle where the route had spread `0.05` resets `consecutive_duration_min == 1`.
2. `test_soft_risk_mintable_vs_hard_reject_honeypot`: `is_mintable=True` lands in `TIER_B_AI_AUDIT_FIRST` (with `"MINTABLE"` in `risk_profile.soft_security_flags` and downstream verification check), whereas `is_honeypot=True` lands in `REJECTED` with `hard_reject_passed=False`.
3. `test_decay_vs_latency_downgrades_fast_closing_slow_route`: A `22%` spread with `decay_slope_10m = -0.04` (`-4%/min`) and `estimated_total_duration_s = 300s` (`5m`) projects arrival spread `2% < 5%`, adds `"LATENCY_DECAY_RISK"`, and caps tier at `TIER_B_AI_AUDIT_FIRST`.
4. `test_broken_pool_and_split_suspect_outranked_by_clean_tier_a`: A clean 24% `$1,000` verified route scores `>= 75` (`TIER_A_TRIAL_EXEC`) and outranks a 874% unverified `NFLXON` split suspect (`QUARANTINED`) and a `3.8e16` infeasible broken pool (`REJECTED`).

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_cycle_stability_and_scoring.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `stability_calc.py` + `repository.py` cycle-aware update and `engine/scoring.py`**

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_cycle_stability_and_scoring.py tests/unit/test_engine_math.py tests/unit/test_storage_and_collectors.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/engine/stability_calc.py src/arb_monitor/engine/scoring.py src/arb_monitor/engine/__init__.py src/arb_monitor/storage/repository.py tests/unit/test_cycle_stability_and_scoring.py
git commit -m "feat(phase2): add cycle-aware stability, two-layer risk profiling, and actionability scoring"
```

---

### Task 5: Pipeline Integration (L2 Incremental Sync, Stage 2 Edge Cache, Top-K Stage 3 & Dual-Channel Handoff Sink)

**Files:**
- Modify: `src/arb_monitor/storage/sink.py`, `src/arb_monitor/storage/repository.py`, `src/arb_monitor/ai/prompts.py`, `src/arb_monitor/pipeline.py`
- Create: `tests/fixtures/recorded_multihop_bundle.json`
- Test: `tests/integration/test_phase2_multihop_pipeline.py`

**Interfaces:**
- Consumes: Task 1–4 interfaces.
- Produces in `storage/sink.py`:
  - `CANDIDATE_PACKETS_ARROW_SCHEMA`
  - `BufferedParquetSink.enqueue_candidate_packets(packets: Sequence[ExecutionCandidatePacket]) -> None`
  - `BufferedParquetSink.peek_candidate_packets() -> list[dict[str, Any]]`
  - `write_handoff_snapshot(base_dir: Path, snapshot: HandoffCycleSnapshot) -> Path` (atomic `.tmp -> os.replace` to `{base_dir}/handoff/latest_candidates.json`).
- Produces in `pipeline.py`:
  - `Stage2EdgeCache` (per-cycle memoization of CEX books, DEX pair ladders, LI.FI bridge ladders, GoPlus reports).
  - `MonitorPipeline.refresh_incremental_if_due(now_ts: datetime) -> bool` (5-minute per-chain wallet overlay + `load_markets` new-listing diff).
  - `CycleSummary` extended with `top_candidates_count: int = 0`, `quarantined_count: int = 0`, `handoff_snapshot_path: str | None = None`, `top_packets: list[ExecutionCandidatePacket] = Field(default_factory=list)`.

- [ ] **Step 1: Create `tests/fixtures/recorded_multihop_bundle.json` and failing integration test `tests/integration/test_phase2_multihop_pipeline.py`**

Fixture bundle covers 2 consecutive cycles (with a 95s discovery gap between Cycle 1 and Cycle 2) containing:
- A 4-step multi-hop `USDT -> SOL (Binance) -> Withdraw SOL -> Swap SOL->POPCAT (Raydium) -> Deposit & Sell POPCAT/USDT (Gate)` opportunity (`TIER_A_TRIAL_EXEC`);
- A slow 30-minute cross-chain bridge route (`REJECTED` with `bridge_latency_exceeded`);
- An unverified `10x` split mismatch (`QUARANTINED` with `CORP_ACTION_SPLIT_SUSPECT`);
- Verify: `Stage2EdgeCache` fetches shared `Binance SOL/USDT` orderbook only once per cycle; `data/handoff/latest_candidates.json` and `candidate_packets` Parquet are written atomically; Top-K ranking puts the clean multi-hop opportunity at `#1`; Stage 3 AI receives multi-hop `legs` + `risk_profile`; all existing Phase 1 integration tests still pass.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/integration/test_phase2_multihop_pipeline.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `storage/sink.py`, `ai/prompts.py`, and `pipeline.py` Phase 2 integration**

Ensure `FixturePipelineFactory` supports both Phase 1 `recorded_market_bundle.json` (100% backward compatible) and Phase 2 `recorded_multihop_bundle.json` (including raw non-USD orderbooks and pair DEX quotes).

- [ ] **Step 4: Run full test suite to verify GREEN**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: All Phase 1 + Phase 2 unit & integration tests PASS.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/storage/ src/arb_monitor/ai/prompts.py src/arb_monitor/pipeline.py tests/fixtures/recorded_multihop_bundle.json tests/integration/test_phase2_multihop_pipeline.py
git commit -m "feat(phase2): integrate L2 incremental sync, edge-cached multi-hop Stage 2, and handoff snapshots"
```

---

### Task 6: Read-Only FastAPI Web Console, Downstream REST API, Rich CLI & Docs

**Files:**
- Create: `src/arb_monitor/ui/__init__.py`, `src/arb_monitor/ui/templates.py`, `src/arb_monitor/ui/server.py`
- Modify: `src/arb_monitor/main.py`, `README.md`
- Test: `tests/unit/test_console_api_and_cli.py`

**Interfaces:**
- Consumes: `HandoffCycleSnapshot`, `ExecutionCandidatePacket`, `DuckDBRepository`, `load_mapping_parquet`.
- Produces in `ui/server.py`:
  - `create_console_app(data_dir: Path, repo: DuckDBRepository | None = None) -> FastAPI`
    - `GET /` (HTML 4-tab console: Top-K Board + Quarantined Drawer, Multi-Hop Step Visualizer with `$100` Trial / Optimal toggle & Latency/MEV badges, JSON Handoff Inspector, L1–L3 Mapping/Wallet Matrix; zero external CDN dependencies)
    - `GET /api/v1/status`
    - `GET /api/v1/candidates/top?tiers=TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST&min_score=0&limit=10`
    - `GET /api/v1/candidates/all`
    - `GET /api/v1/anomalies/recent?limit=100`
    - `GET /api/v1/mappings/summary`
- Produces in `main.py`:
  - CLI flags `--serve`, `--ui-only`, `--host` (default `127.0.0.1`), `--port` (default `8787`), `--print-table` (`rich` table renderer).

- [ ] **Step 1: Write failing tests in `tests/unit/test_console_api_and_cli.py`**

Test using `httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")`:
1. Cold-start empty `data_dir`: `GET /`, `/api/v1/status`, `/api/v1/candidates/top`, `/api/v1/anomalies/recent`, `/api/v1/mappings/summary` all return HTTP `200` with clean empty JSON / HTML.
2. Populated `data_dir` (from `write_handoff_snapshot` + `save_mapping_parquet`): `/api/v1/candidates/top?tiers=TIER_A_TRIAL_EXEC&min_score=75` returns only `TIER_A` packets ordered by rank; `/api/v1/mappings/summary` reports per-venue verified counts.
3. CLI parser accepts `--serve`, `--ui-only`, `--host`, `--port`, `--print-table`, and `--once --dry-run --print-table` executes cleanly.

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="E:/arbitrage/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_console_api_and_cli.py -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest`
Expected: FAIL

- [ ] **Step 3: Implement `ui/templates.py`, `ui/server.py`, `main.py` extensions, and update `README.md`**

- [ ] **Step 4: Run full verification suite & dry-run smoke check**

Run:
```powershell
$env:PYTHONPATH="E:/arbitrage/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --print-table --data-dir .tmp-pytest/phase2_dryrun
```
Expected: All tests PASS; CLI prints ranked multi-hop table and writes `.tmp-pytest/phase2_dryrun/handoff/latest_candidates.json`.

- [ ] **Step 5: Commit**

```bash
git add src/arb_monitor/ui/ src/arb_monitor/main.py README.md tests/unit/test_console_api_and_cli.py
git commit -m "feat(phase2): add read-only FastAPI console, downstream handoff API, rich CLI, and docs"
```
