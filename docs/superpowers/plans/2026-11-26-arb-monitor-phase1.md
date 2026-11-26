# Web3 Cross-Venue Arbitrage Monitor & AI Anomaly Analyst (Phase 1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a read-only, deterministic minute-level Web3 cross-venue arbitrage monitor (`arb-monitor` Phase 1) across CEXs, multi-chain DEXs, and cross-chain bridges that logs coarse quotes and verified Stage 2 spread simulations to Hive-partitioned Parquet, filters honeypots/traps via GoPlus + cooldown-gated LLM due diligence, and dispatches structured Telegram/Feishu alerts for net spreads >= 20% ($100–$5,000 capital).

**Architecture:** Hexagonal two-stage funnel in Python 3.11 (`conda alpha311`). Stage 0 aligns CEX/DEX/bridge tokens by verified on-chain contracts using CAIP-2 IDs into `asset_mapping.parquet`. Every 60s, Stage 1 runs fault-isolated bulk CEX/DexScreener scans into a single-writer `BufferedParquetSink` and filters raw spreads >= 15%; Stage 2 runs targeted L2 orderbook / DEX aggregator / LI.FI bridge / GoPlus checks, pure flow-based net spread & ladder capacity calculations, and DuckDB 60m rolling stability queries (unioning flushed Parquet + active buffer), persisting ALL Stage 2 evaluations (`OPPORTUNITY`, `TRAP`, `UNCERTAIN`, `SKIPPED`) before Stage 3 gates LLM attribution and webhook dispatch via `AnomalyFSM`.

**Tech Stack:** Python `3.11.11` (`C:/Users/Administrator/miniconda3/envs/alpha311/python.exe`), `pydantic 2.11`, `pydantic-settings`, `ccxt 4.5.53` (`async_support`), `httpx 0.27` + `socksio`/`aiohttp-socks`, `tenacity`, `aiolimiter`, `polars 1.36`, `pyarrow 17.0`, `duckdb 2.0`, `structlog`, `pytest`, `pytest-asyncio`, `respx`.

**Spec:** [docs/SPEC.md](../../SPEC.md) and [docs/superpowers/specs/2026-11-26-arb-monitor-phase1-design.md](../specs/2026-11-26-arb-monitor-phase1-design.md)

## Global Constraints

- **Observation-Only Invariant**: Zero private keys, zero trading/withdrawal write calls, read-only endpoints only.
- **Deterministic Math Invariant**: All spread, slippage, fee, tax, capacity, and stability calculations live exclusively in `src/arb_monitor/engine/` with zero network or disk I/O; LLM never computes spreads.
- **Repository & Environment Isolation**:
  - Working repository root: `d:/alphaonline/arb-monitor` (independent Git repo; NEVER run `git` commands in or modify files outside `d:/alphaonline/arb-monitor`).
  - Python interpreter: `C:/Users/Administrator/miniconda3/envs/alpha311/python.exe` (NEVER run `pip install` or modify environment packages during tasks).
  - Standard pytest command from `d:/alphaonline/arb-monitor`:
    ```powershell
    $env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest
    ```
- **Address Casing & CAIP-2 Rule**: EVM (`eip155:*`) contract addresses MUST be normalized to lowercase `0x...`; Solana (`solana:mainnet`) mint addresses MUST preserve exact Base58 case.
- **Canonical Constants**:
  - Coarse spread filter: `0.15` (15%); Net spread alert threshold: `0.20` (20%); Capacity marginal floor: `0.05` (5%).
  - Standard ladder sizes USD: `[100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0]`; DEX/Bridge anchor quote sizes default: `[100.0, 500.0, 5000.0]`.
  - GoPlus hard-reject condition: `is_honeypot == True` OR `transfer_pausable == True` OR `(buy_tax + sell_tax) > 0.15`.
  - `route_type` literals: `"CEX_CEX" | "CEX_DEX" | "DEX_CEX" | "DEX_DEX_CROSSCHAIN"`.
  - `verified_anomalies.ai_verdict` literals: `"OPPORTUNITY" | "TRAP" | "UNCERTAIN" | "SKIPPED"`.
  - Initial default config (`config/settings.example.yaml`): 4 CEXs (`binance`, `okx`, `gate`, `mexc`) + 4 active chains (`solana:mainnet`, `eip155:8453`, `eip155:42161`, `eip155:56`), with `eip155:1` also present in `config/chain_registry.yaml`.

## Review Focus

1. **Solana Base58 Mint Corruption on Normalization** — Lowercasing a Solana mint (`EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v`) destroys Base58 validity and causes 100% Stage 0/Stage 2 lookup misses on Solana; `normalize_contract_address` must lowercase `eip155:*` only and preserve `solana:mainnet` case verbatim (pinned in Task 1 & Task 3 tests).
2. **Orderbook Depth Exhaustion Silent Extrapolation** — When a thin CEX ask/bid book holds only `$800` of liquidity and `$2,500` or `$5,000` is simulated, extrapolating at the top/bottom level fabricates phantom capacity; `spread_calc` must mark that tier `feasible=False` with `"insufficient_buy_liquidity"` / `"insufficient_sell_liquidity"` (pinned in Task 2 tests).
3. **DuckDB Empty Parquet Directory / Unflushed First-Cycles Crash** — On startup (minutes 1–4 before the 5-minute disk flush), `data/timeseries/coarse_quotes` has zero `.parquet` files on disk; `DuckDBRepository` must not fail with `No files found` and must seamlessly union any existing Hive Parquet files with an Arrow snapshot of `BufferedParquetSink`'s in-memory rows so `consecutive_duration_min >= 2` works on Minute 2 without per-minute disk flush (pinned in Task 4 tests).
4. **Persistent Honeypot / Paused-Wallet Trap LLM Storm** — If `TRAP` verdicts from the LLM did not transition `AnomalyFSM` into `COOLDOWN`, or if `TRAP`s triggered user webhooks, a 3-hour suspended CEX wallet would either burn 180 LLM calls or spam alerts; `TRAP` must suppress webhook push by default while still entering 30-minute `COOLDOWN` and writing to `verified_anomalies` (pinned in Task 5 & Task 6 tests).
5. **Malformed / Non-JSON / Truncated LLM Output in Stage 3** — Real LLMs occasionally return markdown fences, extra prose, out-of-range `risk_score`, or HTTP 504 timeouts; `AIAnalyst.analyze` must strip optional JSON code fences, validate strictly via `AIDiligenceResult`, and on any error return a deterministic fallback (`ai_verdict="UNCERTAIN"`) without crashing the 60s loop (pinned in Task 5 tests).

---

## File Structure

- `pyproject.toml`, `.gitignore` — package metadata, pytest settings (`asyncio_mode = "auto"`, `pythonpath = ["src"]`), git ignores (`data/`, `.tmp-pytest/`, `.superpowers/`, `__pycache__/`)
- `config/chain_registry.yaml` — CAIP-2 definitions (`eip155:1`, `eip155:56`, `eip155:42161`, `eip155:8453`, `solana:mainnet`), vendor network aliases, canonical quote stablecoin metadata
- `config/settings.example.yaml` — 4 CEXs (`binance`, `okx`, `gate`, `mexc`) + 4 low-gas chains, proxy routing table, rate limits, thresholds, LLM & webhook settings
- `src/arb_monitor/config.py` — `AppSettings` (`pydantic-settings` + YAML loader)
- `src/arb_monitor/models/{asset,market,analysis,alert}.py` — strict `Pydantic v2` domain models
- `src/arb_monitor/mapping/{chain_normalizer,sources,builder}.py` — CAIP-2/address normalization, CCXT + CoinGecko + LI.FI metadata loaders, anti-scam `asset_mapping.parquet` builder
- `src/arb_monitor/engine/{normalizer,coarse_scanner,spread_calc,capacity_calc,stability_calc}.py` — zero-I/O deterministic quantitative functions
- `src/arb_monitor/collectors/{base,cex_ccxt,dex_screener,dex_quote,bridge_lifi,security_goplus}.py` — fault-isolated async HTTP/CCXT adapters with rate-limiting, timeouts, circuit breakers, and per-venue proxies
- `src/arb_monitor/storage/{sink,repository}.py` — atomic Hive-partitioned `BufferedParquetSink` and hybrid Parquet+Buffer `DuckDBRepository`
- `src/arb_monitor/state/anomaly_fsm.py` — `(canonical_id, buy_venue, sell_venue)` lifecycle & cooldown manager
- `src/arb_monitor/ai/{prompts,analyst}.py` — skeptical risk-auditor prompt, OpenAI/Anthropic `httpx` client + optional Tavily search tool + fallback
- `src/arb_monitor/notifier/webhook.py` — Telegram & Feishu alert card builders and async sender
- `src/arb_monitor/{pipeline,main}.py` — Stage 0–3 cycle orchestrator, dry-run fixture adapter, 60s scheduler & CLI (`--once`, `--dry-run`, `--config`)
- `tests/fixtures/*.json`, `tests/unit/test_*.py`, `tests/integration/test_*.py`, `README.md`

---

### Task 1: Project Scaffold, Config, Chain Normalizer & Pydantic v2 Contracts (Milestone 1A)

**Files:**
- Create: `.gitignore`, `pyproject.toml`
- Create: `config/chain_registry.yaml`, `config/settings.example.yaml`
- Create: `src/arb_monitor/__init__.py`, `src/arb_monitor/config.py`
- Create: `src/arb_monitor/models/__init__.py`, `src/arb_monitor/models/asset.py`, `src/arb_monitor/models/market.py`, `src/arb_monitor/models/analysis.py`, `src/arb_monitor/models/alert.py`
- Create: `src/arb_monitor/mapping/__init__.py`, `src/arb_monitor/mapping/chain_normalizer.py`
- Test: `tests/unit/test_models_and_chain_normalizer.py`

**Interfaces:**
- Produces in `mapping/chain_normalizer.py`:
  - `ChainRegistry.from_yaml(path: Path) -> ChainRegistry`
  - `ChainRegistry.normalize_chain(raw_network: str) -> str | None` (returns CAIP-2 ID e.g. `"eip155:56"`, `"solana:mainnet"`, or `None` if unknown)
  - `normalize_contract_address(chain_id: str, address: str) -> str` (strips whitespace; lowercases `eip155:*`; preserves exact case for `solana:mainnet`)
  - `parse_multiplier_symbol(raw_symbol: str) -> tuple[Decimal, str]` (e.g. `"1000PEPE" -> (Decimal("1000"), "PEPE")`, `"PEPE" -> (Decimal("1"), "PEPE")`)
- Produces in `config.py`:
  - `CEXVenueConfig(id: str, ccxt_id: str, enabled: bool = True, taker_fee: float = 0.001, api_key: str | None = None, api_secret: str | None = None, password: str | None = None, proxy: str | None = None, rate_limit_rps: float = 5.0, timeout_s: float = 10.0)`
  - `ThresholdsConfig`, `StorageConfig`, `LLMConfig`, `WebhookConfig`, `AppSettings.from_yaml(path: Path) -> AppSettings`
- Produces in `models/`:
  - `asset.py`: `QuoteTokenInfo`, `ChainInfo`, `VenueAssetMapping`, `CanonicalAsset`
  - `market.py`: `OrderBookLevel(price_usd: float, qty: float)`, `CoarseQuote`, `OrderBookSnapshot`, `DexQuoteTier`, `DexQuoteLadder`, `BridgeQuoteTier`, `BridgeQuoteLadder`
  - `analysis.py`: `RouteType = Literal["CEX_CEX", "CEX_DEX", "DEX_CEX", "DEX_DEX_CROSSCHAIN"]`, `RawSpreadCandidate`, `SpreadSimulation`, `CapacityProfile`, `StabilityMetrics`, `VerifiedSpreadRecord`
  - `alert.py`: `SecurityReport` (with `@property def hard_reject(self) -> bool` and `@property def risk_flags(self) -> list[str]`), `AIDiligenceResult` (exact fields & constraints from `SPEC.md` §7), `AnomalyCandidate`

- [ ] **Step 1: Create `.gitignore` and `pyproject.toml`, then write failing unit tests in `tests/unit/test_models_and_chain_normalizer.py`**

```python
from decimal import Decimal
from pathlib import Path
import pytest
from pydantic import ValidationError

from arb_monitor.config import AppSettings
from arb_monitor.mapping.chain_normalizer import (
    ChainRegistry,
    normalize_contract_address,
    parse_multiplier_symbol,
)
from arb_monitor.models.alert import AIDiligenceResult, SecurityReport


def test_chain_normalizer_aliases_and_address_casing():
    reg = ChainRegistry.from_yaml(Path("config/chain_registry.yaml"))
    assert reg.normalize_chain("BEP20") == "eip155:56"
    assert reg.normalize_chain("BNB Smart Chain") == "eip155:56"
    assert reg.normalize_chain("ARBONE") == "eip155:42161"
    assert reg.normalize_chain("ERC20") == "eip155:1"
    assert reg.normalize_chain("Base Mainnet") == "eip155:8453"
    assert reg.normalize_chain("SPL") == "solana:mainnet"
    assert reg.normalize_chain("UNKNOWN_CHAIN") is None

    assert (
        normalize_contract_address("eip155:1", "0x6982508145454Ce325dDbE47a25d4ec3d2311933")
        == "0x6982508145454ce325ddbe47a25d4ec3d2311933"
    )
    sol_mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
    assert normalize_contract_address("solana:mainnet", sol_mint) == sol_mint


def test_parse_multiplier_symbol():
    assert parse_multiplier_symbol("1000PEPE") == (Decimal("1000"), "PEPE")
    assert parse_multiplier_symbol("1000000MOG") == (Decimal("1000000"), "MOG")
    assert parse_multiplier_symbol("PEPE") == (Decimal("1"), "PEPE")
    assert parse_multiplier_symbol("1INCH") == (Decimal("1"), "1INCH")


def test_security_report_hard_reject_and_ai_schema_bounds():
    safe = SecurityReport(chain_id="eip155:8453", contract_address="0xabc", buy_tax=0.02, sell_tax=0.03)
    assert safe.hard_reject is False

    high_tax = SecurityReport(chain_id="eip155:8453", contract_address="0xabc", buy_tax=0.08, sell_tax=0.09)
    assert high_tax.hard_reject is True
    assert "HIGH_COMBINED_TAX" in high_tax.risk_flags

    honeypot = SecurityReport(chain_id="eip155:56", contract_address="0xdef", is_honeypot=True)
    assert honeypot.hard_reject is True
    assert "HONEYPOT" in honeypot.risk_flags

    with pytest.raises(ValidationError):
        AIDiligenceResult(
            verdict="LIKELY_TRAP",
            risk_score=11,
            root_cause_category="UNKNOWN",
            recommended_max_capital_usd=0.0,
            stability_assessment="ok",
            red_flags=[],
            evidence_summary="ok",
            verification_checklist_for_human=[],
        )


def test_settings_example_loads_initial_4_cexs_and_4_chains():
    settings = AppSettings.from_yaml(Path("config/settings.example.yaml"))
    cex_ids = [c.id for c in settings.cexs if c.enabled]
    assert cex_ids == ["binance", "okx", "gate", "mexc"]
    gate_cfg = next(c for c in settings.cexs if c.id == "gate")
    assert gate_cfg.ccxt_id == "gateio"
    assert settings.enabled_chains == [
        "solana:mainnet",
        "eip155:8453",
        "eip155:42161",
        "eip155:56",
    ]
```

- [ ] **Step 2: Run pytest to verify RED failure**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_models_and_chain_normalizer.py -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: FAIL with `ModuleNotFoundError: No module named 'arb_monitor'`

- [ ] **Step 3: Implement `config/*.yaml`, `config.py`, `models/*.py`, and `mapping/chain_normalizer.py`**

Key requirements:
- `parse_multiplier_symbol`: only treat leading power-of-ten `^(10{3,})([A-Z0-9]{2,})$` (`>= 1000`, i.e. `1000`, `10000`, `1000000`) as multiplier so `"1INCH"` or `"10SET"` stays `(Decimal("1"), raw_symbol)`.
- `chain_registry.yaml`: include all 5 chains (`eip155:1`, `eip155:56`, `eip155:42161`, `eip155:8453`, `solana:mainnet`) with `dexscreener_id` (`ethereum`, `bsc`, `arbitrum`, `base`, `solana`), `geckoterminal_id` (`eth`, `bsc`, `arbitrum`, `base`, `solana`), `goplus_chain_id` (`"1"`, `"56"`, `"42161"`, `"8453"`, `"solana"`), `lifi_chain_id` (`1`, `56`, `42161`, `8453`, `1151111081099710`), and canonical USD `quote_token` (`symbol`, `address`, `decimals`).
- `SecurityReport`: include `transfer_fee: float = 0.0` (Solana Token-2022) and fold `max(transfer_tax, transfer_fee)` into `effective_transfer_tax: float`; `hard_reject` triggers when `is_honeypot` or `transfer_pausable` or `(buy_tax + sell_tax + effective_transfer_tax) > 0.15`.

- [ ] **Step 4: Run pytest to verify GREEN**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: PASS (`4 passed`)

- [ ] **Step 5: Commit Task 1**

```powershell
git -C d:/alphaonline/arb-monitor add .gitignore pyproject.toml config/ src/arb_monitor/ tests/unit/test_models_and_chain_normalizer.py
git -C d:/alphaonline/arb-monitor commit -m "feat(models): add config, chain normalizer, and Pydantic v2 domain contracts"
```

---

### Task 2: Pure Quantitative Engine — Normalizer, Coarse Scanner, Spread, Capacity & Stability (Milestone 1B)

**Files:**
- Create: `src/arb_monitor/engine/__init__.py`
- Create: `src/arb_monitor/engine/normalizer.py`
- Create: `src/arb_monitor/engine/coarse_scanner.py`
- Create: `src/arb_monitor/engine/spread_calc.py`
- Create: `src/arb_monitor/engine/capacity_calc.py`
- Create: `src/arb_monitor/engine/stability_calc.py`
- Test: `tests/unit/test_engine_math.py`

**Interfaces:**
- Consumes: `CoarseQuote`, `OrderBookSnapshot`, `OrderBookLevel`, `DexQuoteLadder`, `BridgeQuoteLadder`, `VenueAssetMapping`, `RawSpreadCandidate`, `SpreadSimulation`, `CapacityProfile`, `StabilityMetrics`, `SecurityReport` from `arb_monitor.models`
- Produces:
  - `normalizer.py`:
    - `normalize_cex_ticker_to_coarse_quote(..., quote_usd_rates: dict[str, float], unit_multiplier: Decimal) -> CoarseQuote | None`
    - `normalize_orderbook_snapshot(raw_bids: list[tuple[float, float]], raw_asks: list[tuple[float, float]], quote_usd_rate: float, unit_multiplier: Decimal, venue_name: str, symbol: str, ts: datetime) -> OrderBookSnapshot`
  - `coarse_scanner.py`:
    - `scan_coarse_candidates(quotes: list[CoarseQuote], mappings: list[VenueAssetMapping], min_raw_spread_pct: float = 0.15, min_dex_liquidity_usd: float = 5000.0, min_volume_24h_usd: float = 10000.0) -> list[RawSpreadCandidate]`
  - `spread_calc.py`:
    - `ExecutionContext` (dataclass/BaseModel holding buy/sell `OrderBookSnapshot | DexQuoteLadder`, optional `BridgeQuoteLadder`, `buy_fee_rate: float`, `sell_fee_rate: float`, `withdraw_fee_tokens: float`, `min_withdraw_tokens: float`, `buy_gas_usd: float`, `transfer_gas_usd: float`, `sell_gas_usd: float`, `security: SecurityReport | None`, `is_cex_buy: bool`, `is_cross_chain: bool`)
    - `simulate_net_spread(capital_usd: float, ctx: ExecutionContext) -> SpreadSimulation`
    - `simulate_ladder(ctx: ExecutionContext, ladder_usd: Sequence[float] = (100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0)) -> list[SpreadSimulation]`
  - `capacity_calc.py`:
    - `compute_capacity_profile(simulations: Sequence[SpreadSimulation], min_marginal_spread_pct: float = 0.05) -> CapacityProfile`
  - `stability_calc.py`:
    - `compute_stability_metrics(spread_series: Sequence[tuple[datetime, float]], now_ts: datetime, buy_vol_15m_usd: float, sell_vol_15m_usd: float, optimal_size_usd: float, coarse_threshold_pct: float = 0.15) -> StabilityMetrics`

- [ ] **Step 1: Write failing pure-math unit tests in `tests/unit/test_engine_math.py`**

Cover all Milestone 1 acceptance cases + Review Focus #2:
1. `test_normalizer_1000pepe_scales_price_down_and_book_qty_up`: `1000PEPE/USDT` ask `0.010` (`unit_multiplier=1000`) -> `price_usd == 0.000010`, lot qty `50_000` -> `50_000_000` canonical tokens.
2. `test_coarse_scanner_enforces_wallet_flags_and_shared_chain_for_cex_dex`: CEX buy with `withdraw_enabled=False` is skipped; same-chain `DEX_DEX` is skipped; `DEX_DEX_CROSSCHAIN` across Base and Solana with `>=15%` raw spread emits `RawSpreadCandidate(route_type="DEX_DEX_CROSSCHAIN")`.
3. `test_spread_calc_fixed_withdraw_fee_kills_100_tier_while_1000_tier_profits`: Token `$1.00` on CEX (`taker_fee=0.001`, `withdraw_fee=25` tokens, `min_withdraw=10` tokens) -> `$1.30` on DEX (`sell_tax=0.02`, `sell_gas_usd=0.50`). Verify `$100` tier has negative `net_profit_usd` (`~ -$5.91`), while `$1,000` tier clears `> 20%` (`net_spread_pct > 0.23`).
4. `test_spread_calc_below_min_withdraw_and_transfer_tax`: If `min_withdraw_tokens = 150` at `$1.00`, `$100` tier sets `feasible=False, infeasible_reason="below_min_withdraw"`; with `transfer_tax = 0.05`, `q_arrived` equals `(q_bought - withdraw_fee) * 0.95`.
5. `test_spread_calc_orderbook_exhaustion_marks_infeasible`: CEX ask book has total notional `$800`; `$500` tier is `feasible=True`, `$1,000` tier is `feasible=False, infeasible_reason="insufficient_buy_liquidity"`. Same check on CEX bid book for `"insufficient_sell_liquidity"`.
6. `test_capacity_profile_sweet_spot_and_stability_metrics`: Verify `optimal_size_usd`, `max_viable_capital_usd`, `sweet_spot_label` (`MICRO` / `SMALL` / `MEDIUM` / `NONE`), contiguous `consecutive_duration_min` (gap breaks streak), negative OLS `decay_slope_10m`, and `low_sell_turnover_warning == True` when `sell_vol_15m_usd < optimal_size_usd`.

- [ ] **Step 2: Run pytest to verify RED**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_engine_math.py -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `normalizer.py`, `coarse_scanner.py`, `spread_calc.py`, `capacity_calc.py`, and `stability_calc.py`**

Key implementation details:
- `coarse_scanner.py`: Collapse multiple pairs/pools per `(canonical_id, venue_key)` first (CEX `venue_key = venue_name` picking max `volume_24h_usd`; DEX `venue_key = f"{venue_name}:{chain_id}"` picking max `liquidity_usd`). Pair `buy` (`ask_usd or price_usd`) against `sell` (`bid_usd or price_usd`). Determine `route_type` and verify transfer route feasibility (shared enabled `(chain_id, contract_address)` for `CEX_CEX`, `CEX_DEX`, `DEX_CEX`; distinct `chain_id`s for `DEX_DEX_CROSSCHAIN`).
- `DexQuoteLadder` / `BridgeQuoteLadder` interpolation: sort anchor tiers by input amount; for exact match return tier directly; for intermediate inputs interpolate effective output-per-input ratio linearly between bracketing anchors; if input exceeds max anchor return `None` (`insufficient_dex_quote_range`).

- [ ] **Step 4: Run full pytest suite to verify GREEN**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit Task 2**

```powershell
git -C d:/alphaonline/arb-monitor add src/arb_monitor/engine/ tests/unit/test_engine_math.py
git -C d:/alphaonline/arb-monitor commit -m "feat(engine): implement pure USD normalizer, coarse scanner, flow spread, capacity, and stability math"
```

---

### Task 3: Stage 0 Cross-Venue & Cross-Chain Asset Mapping Builder (Milestone 2)

**Files:**
- Create: `src/arb_monitor/mapping/sources.py`
- Create: `src/arb_monitor/mapping/builder.py`
- Test: `tests/unit/test_mapping_builder.py`

**Interfaces:**
- Consumes: `ChainRegistry`, `normalize_contract_address`, `parse_multiplier_symbol`, `VenueAssetMapping`, `CanonicalAsset`, `AppSettings`
- Produces:
  - `sources.py`:
    - `RawCEXCurrencyNetwork`, `RawCoinGeckoCoin`, `RawCoinGeckoExchangeTicker`, `RawLifiToken`
    - `parse_ccxt_currencies(exchange_id: str, payload: dict, chain_registry: ChainRegistry) -> list[RawCEXCurrencyNetwork]`
    - `fetch_coingecko_coins_list(client: httpx.AsyncClient, base_url: str = "https://api.coingecko.com/api/v3") -> list[RawCoinGeckoCoin]`
    - `fetch_coingecko_exchange_tickers(client: httpx.AsyncClient, cg_exchange_id: str, base_url: str = "https://api.coingecko.com/api/v3") -> list[RawCoinGeckoExchangeTicker]`
    - `fetch_lifi_tokens(client: httpx.AsyncClient, chain_ids: Sequence[int | str], base_url: str = "https://li.quest/v1") -> list[RawLifiToken]`
  - `builder.py`:
    - `AssetMappingBuilder(chain_registry: ChainRegistry)`
    - `build_mappings(cex_networks: Sequence[RawCEXCurrencyNetwork], cg_coins: Sequence[RawCoinGeckoCoin], lifi_tokens: Sequence[RawLifiToken], cg_exchange_tickers: Sequence[RawCoinGeckoExchangeTicker] = ()) -> list[VenueAssetMapping]`
    - `save_mapping_parquet(mappings: Sequence[VenueAssetMapping], path: Path) -> pl.DataFrame`
    - `load_mapping_parquet(path: Path) -> list[VenueAssetMapping]`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_mapping_builder.py`**

Must verify:
1. `test_anti_scam_fake_bsc_pepe_never_joins_ethereum_pepe`: Real ETH PEPE (`0x6982508145454ce325ddbe47a25d4ec3d2311933` on `eip155:1`, `coingecko_id="pepe"`) on Binance + DEX vs fake BSC PEPE (`0xdeadbeef00000000000000000000000000009999` on `eip155:56`, symbol `"PEPE"`). Fake BSC PEPE gets a separate fallback `canonical_id = "contract:eip155:56:0xdeadbeef..."` (or is excluded from `"pepe"`), NEVER sharing `canonical_id == "pepe"`.
2. `test_bridged_usdc_e_vs_native_usdc_stay_distinct_on_arbitrum`: `0xaf88...5831` (`usd-coin`) vs `0xff97...5cc8` (`usd-coin-ethereum-bridged`) produce distinct `canonical_id`s.
3. `test_1000pepe_cex_symbol_records_multiplier_and_joins_via_contract`: CEX currency `"1000PEPE"` with ETH contract `0x6982...1933` maps to `canonical_id == "pepe"` with `unit_multiplier == Decimal("1000")` and normalized `withdraw_fee_tokens` / `min_withdraw_tokens` multiplied by `1000`.
4. `test_coingecko_exchange_ticker_fallback_when_cex_omits_contract`: OKX currency/ticker without `contractAddress` resolves via `RawCoinGeckoExchangeTicker(exchange_id="okx", base="JUP", target="USDT", coin_id="jupiter-exchange-solana")` to Solana mint `JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN` (preserving Base58 case!) with `wallet_status_verified=False` if currency wallet entry was absent.
5. `test_parquet_roundtrip`: `save_mapping_parquet` -> `load_mapping_parquet` preserves all fields and `Decimal` `unit_multiplier`.

- [ ] **Step 2: Run pytest to verify RED**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_mapping_builder.py -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `mapping/sources.py` and `mapping/builder.py`**

Key implementation details:
- Build index `(chain_id, normalized_contract) -> coingecko_id` from `cg_coins` (`platforms` dict mapped via `chain_registry.normalize_chain`).
- Fallback `canonical_id` when a verified contract has no `coingecko_id`: deterministic `f"caip19:{chain_id}/{normalized_contract}"` (collision-free, human-debuggable, deterministic hash/identifier of `(chain_id, contract_address)`).
- Never create a `VenueAssetMapping` without at least one verified `(chain_id, contract_address)` from CEX `fetch_currencies`, CoinGecko `coin_id` platform map, or LI.FI verified token list.

- [ ] **Step 4: Run full pytest suite to verify GREEN**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit Task 3**

```powershell
git -C d:/alphaonline/arb-monitor add src/arb_monitor/mapping/ tests/unit/test_mapping_builder.py
git -C d:/alphaonline/arb-monitor commit -m "feat(mapping): implement anti-scam cross-venue asset mapping builder and Parquet persistence"
```

---

### Task 4: Fault-Isolated Async Collectors, Buffered Parquet Sink & DuckDB Repository (Milestone 3)

**Files:**
- Create: `src/arb_monitor/collectors/__init__.py`
- Create: `src/arb_monitor/collectors/base.py`
- Create: `src/arb_monitor/collectors/cex_ccxt.py`
- Create: `src/arb_monitor/collectors/dex_screener.py`
- Create: `src/arb_monitor/collectors/dex_quote.py`
- Create: `src/arb_monitor/collectors/bridge_lifi.py`
- Create: `src/arb_monitor/collectors/security_goplus.py`
- Create: `src/arb_monitor/storage/__init__.py`
- Create: `src/arb_monitor/storage/sink.py`
- Create: `src/arb_monitor/storage/repository.py`
- Test: `tests/unit/test_collectors_and_storage.py`

**Interfaces:**
- Produces in `collectors/base.py`:
  - `CircuitBreaker(failure_threshold: int = 3, recovery_timeout_s: float = 60.0)`
  - `CollectorHttpError(status_code: int, message: str)`
  - `AbstractBaseCollector(name: str, rate_limit_rps: float = 5.0, timeout_s: float = 10.0, max_retries: int = 2, proxy: str | None = None, failure_threshold: int = 3, recovery_timeout_s: float = 60.0)`:
    - `async _call_with_guards(coro_factory: Callable[[], Awaitable[T]]) -> T | None` (enforces circuit breaker check -> `AsyncLimiter` -> `asyncio.wait_for(timeout_s)` -> bounded `tenacity` retry on 429/5xx/timeout -> records success/failure on breaker; logs via `structlog` and returns `None` on terminal failure so callers NEVER crash)
- Produces in `collectors/`:
  - `CEXCollector`: `fetch_coarse_quotes(mappings) -> list[CoarseQuote]`, `fetch_orderbook_and_vol15m(symbol, quote_usd_rate, unit_multiplier) -> tuple[OrderBookSnapshot | None, float]`
  - `DexScreenerCollector`: `fetch_pool_quotes(chain_id, dexscreener_chain_id, token_mappings) -> list[CoarseQuote]` (batches of 30 addresses; also extracts estimated 15m USD volume `m5 * 3` / `h1 / 4` onto `CoarseQuote.vol_15m_usd`)
  - `DexQuoteCollector`: `fetch_buy_ladder(chain_info, token_address, token_decimals, anchor_sizes_usd) -> DexQuoteLadder | None`, `fetch_sell_ladder(chain_info, token_address, token_decimals, token_amounts) -> DexQuoteLadder | None` (Jupiter v6 for `solana:mainnet`; 0x v2 / 1inch v6 / keyless LI.FI same-chain `/v1/quote` for `eip155:*`)
  - `LifiBridgeCollector`: `fetch_bridge_ladder(from_chain_lifi_id, to_chain_lifi_id, from_token, to_token, from_decimals, to_decimals, token_amounts) -> BridgeQuoteLadder | None`
  - `GoPlusSecurityCollector`: `fetch_security_report(chain_id, goplus_chain_id, contract_address) -> SecurityReport | None` (supports EVM `/api/v1/token_security/{chain}` and Solana `/api/v1/solana/token_security` including Token-2022 `transfer_fee`)
- Produces in `storage/`:
  - `BufferedParquetSink(base_dir: Path, max_rows: int = 5000, flush_interval_s: float = 300.0)`:
    - `async enqueue_coarse_quotes(rows: Sequence[CoarseQuote]) -> None`
    - `async enqueue_verified_anomaly(row: VerifiedSpreadRecord) -> None`
    - `peek_coarse_quotes() -> list[dict]` (thread/coroutine-safe shallow copy of unflushed rows)
    - `async flush_all() -> list[Path]` (writes `data/timeseries/{table}/dt=YYYY-MM-DD/part-{epoch_ms}-{seq}.parquet` via `.tmp` + `os.replace`)
  - `DuckDBRepository(base_dir: Path, sink: BufferedParquetSink | None = None)`:
    - `query_route_stability(canonical_id: str, buy_venue: str, sell_venue: str, now_ts: datetime, optimal_size_usd: float, coarse_threshold_pct: float = 0.15) -> StabilityMetrics`
    - `query_recent_price_trajectory(canonical_id: str, buy_venue: str, sell_venue: str, now_ts: datetime, window_minutes: int = 15) -> list[dict]`
    - `query_verified_anomalies(limit: int = 100) -> pl.DataFrame`

- [ ] **Step 1: Write failing async collector & storage tests in `tests/unit/test_collectors_and_storage.py`**

Must verify Milestone 3 acceptance criteria + Review Focus #3:
1. `test_fault_isolated_cycle_with_timeout_and_429_completes_fast_and_flushes`: Run concurrent Stage 1 collection across 4 mocked venues: Venue 1 succeeds, Venue 2 hangs (simulated `asyncio.sleep(30)` bounded by `timeout_s=0.3`), Venue 3 returns HTTP `429` (`respx`), Venue 4 DexScreener returns valid pools across 35 addresses (verifying 2 batch requests of 30 + 5). Assert total wall time `< 3.0s` (well under 15s SLA), valid quotes flush to `data/timeseries/coarse_quotes/dt=YYYY-MM-DD/part-*.parquet`, and circuit breaker trips after `failure_threshold` failures.
2. `test_duckdb_repository_empty_dir_and_hybrid_flushed_plus_buffer_stability`: Flush minutes `t-4, t-3, t-2` to Hive Parquet and keep `t-1, t` in `BufferedParquetSink` memory without flushing. Assert `DuckDBRepository.query_route_stability` returns `consecutive_duration_min == 5`, accurate negative `decay_slope_10m`, and `low_sell_turnover_warning`; also assert calling `query_route_stability` on a brand-new empty directory returns `consecutive_duration_min == 0` without raising `duckdb.IOException`.
3. `test_goplus_evm_and_solana_token2022_parsing` & `test_dex_quote_jupiter_and_lifi_samechain_parsing` via `respx` mocks.

- [ ] **Step 2: Run pytest to verify RED**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_collectors_and_storage.py -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `collectors/*` and `storage/*`**

Key implementation details:
- Ensure explicit PyArrow schemas (`COARSE_QUOTES_ARROW_SCHEMA`, `VERIFIED_ANOMALIES_ARROW_SCHEMA`) matching `SPEC.md` §6 SQL columns (`ts`, `canonical_id`, `symbol`, `venue_type`, `venue_name`, `chain_id`, `pool_or_pair`, `price_usd`, `bid_usd`, `ask_usd`, `volume_24h_usd`, `liquidity_usd`, `deposit_ok`, `withdraw_ok` — plus `venue_key` and `vol_15m_usd` metadata columns for exact route history & 15m turnover!).
- In `DuckDBRepository`: discover `list((base_dir / "coarse_quotes").rglob("*.parquet"))`; build an Arrow table from `sink.peek_coarse_quotes()` using `COARSE_QUOTES_ARROW_SCHEMA`; union both sources in `:memory:` DuckDB, bucket timestamps to 1-minute resolution (`date_trunc('minute', ts)`), compute raw spread `(sell_bid - buy_ask) / buy_ask` per minute bucket, and feed the resulting series into `engine.stability_calc.compute_stability_metrics`!

- [ ] **Step 4: Run full pytest suite to verify GREEN**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit Task 4**

```powershell
git -C d:/alphaonline/arb-monitor add src/arb_monitor/collectors/ src/arb_monitor/storage/ tests/unit/test_collectors_and_storage.py
git -C d:/alphaonline/arb-monitor commit -m "feat(io): add fault-isolated async collectors, buffered Hive Parquet sink, and DuckDB repository"
```

---

### Task 5: Anomaly State Machine, AI Analyst & Webhook Notifier (Milestone 4)

**Files:**
- Create: `src/arb_monitor/state/__init__.py`
- Create: `src/arb_monitor/state/anomaly_fsm.py`
- Create: `src/arb_monitor/ai/__init__.py`
- Create: `src/arb_monitor/ai/prompts.py`
- Create: `src/arb_monitor/ai/analyst.py`
- Create: `src/arb_monitor/notifier/__init__.py`
- Create: `src/arb_monitor/notifier/webhook.py`
- Test: `tests/unit/test_fsm_ai_and_webhook.py`

**Interfaces:**
- Produces in `state/anomaly_fsm.py`:
  - `AnomalyState(StrEnum)`: `NEW`, `VERIFYING`, `AI_PENDING`, `ACTIVE`, `COOLDOWN`, `RESOLVED`
  - `FSMDecision(should_invoke_ai: bool, state: AnomalyState, reason: str)`
  - `AnomalyFSM(cooldown_minutes: float = 30.0, uncertain_cooldown_minutes: float = 10.0, spread_jump_threshold: float = 0.10, resolve_after_minutes: float = 5.0)`:
    - `evaluate_candidate(key: tuple[str, str, str], current_net_spread_pct: float, now_ts: datetime) -> FSMDecision`
    - `record_ai_outcome(key: tuple[str, str, str], ai_verdict: Literal["OPPORTUNITY", "TRAP", "UNCERTAIN"], current_net_spread_pct: float, now_ts: datetime) -> AnomalyState`
    - `mark_missing_resolved(seen_keys: set[tuple[str, str, str]], now_ts: datetime) -> list[tuple[str, str, str]]`
- Produces in `ai/`:
  - `prompts.py`: `SYSTEM_PROMPT_DIRECTIVE` (verbatim from `SPEC.md` §7), `build_analyst_user_payload(candidate: AnomalyCandidate) -> dict`
  - `analyst.py`: `AIAnalyst(config: LLMConfig)` with `async analyze(candidate: AnomalyCandidate) -> tuple[Literal["OPPORTUNITY", "TRAP", "UNCERTAIN"], AIDiligenceResult | None, str]` (supports `provider="openai_compatible"` and `provider="anthropic"`, optional `web_search` tool loop via Tavily HTTP endpoint up to 2 tool turns, markdown JSON fence stripping, `AIDiligenceResult.model_validate_json`, and non-throwing `UNCERTAIN` fallback)
- Produces in `notifier/webhook.py`:
  - `format_telegram_markdown(candidate: AnomalyCandidate, ai_verdict: str, diligence: AIDiligenceResult | None) -> str`
  - `format_feishu_card(candidate: AnomalyCandidate, ai_verdict: str, diligence: AIDiligenceResult | None) -> dict`
  - `WebhookNotifier(config: WebhookConfig)`: `should_notify(ai_verdict: str) -> bool`, `async dispatch(candidate: AnomalyCandidate, ai_verdict: str, diligence: AIDiligenceResult | None) -> list[bool]`

- [ ] **Step 1: Write failing unit tests in `tests/unit/test_fsm_ai_and_webhook.py`**

Must verify Milestone 4 acceptance criteria + Review Focus #4 & #5:
1. `test_fsm_10_consecutive_cycles_triggers_ai_once_until_cooldown_or_10pct_shift`: Over 10 consecutive 1-minute cycles at `25%` spread, `evaluate_candidate` returns `should_invoke_ai=True` on cycle 1 only (`COOLDOWN` on cycles 2–10); at `t + 15m` a jump to `36%` (`+11% >= 10%`) re-triggers `should_invoke_ai=True`; at `t + 31m` after cooldown expiry it re-triggers; missing for `>= 5m` transitions to `RESOLVED`.
2. `test_fsm_trap_enters_cooldown_and_webhook_suppresses_trap`: Recording `ai_verdict="TRAP"` enters 30m `COOLDOWN`, while `WebhookNotifier.should_notify("TRAP")` is `False`, `should_notify("OPPORTUNITY")` is `True`, and `should_notify("UNCERTAIN")` respects `alert_on_uncertain=True` with 10m cooldown.
3. `test_ai_analyst_validates_schema_supports_tool_call_and_falls_back_on_malformed_llm`: Mock OpenAI-compatible `/v1/chat/completions` (`respx`) for (a) valid `AIDiligenceResult` (wrapped in ````json ... ```` fences), (b) 1-round `web_search` tool call followed by final JSON verdict, and (c) HTTP 500 / malformed JSON `{bad` returning `("UNCERTAIN", None, fallback_json)` without raising.
4. `test_webhook_formats_telegram_and_feishu_cards_and_posts`: Verify formatted card contains route, net spread, optimal size, duration, GoPlus flags, AI verdict & human checklist, and dispatches cleanly via `respx`.

- [ ] **Step 2: Run pytest to verify RED**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/unit/test_fsm_ai_and_webhook.py -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: FAIL with `ModuleNotFoundError`

- [ ] **Step 3: Implement `state/anomaly_fsm.py`, `ai/prompts.py`, `ai/analyst.py`, and `notifier/webhook.py`**

- [ ] **Step 4: Run full pytest suite to verify GREEN**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: PASS

- [ ] **Step 5: Commit Task 5**

```powershell
git -C d:/alphaonline/arb-monitor add src/arb_monitor/state/ src/arb_monitor/ai/ src/arb_monitor/notifier/ tests/unit/test_fsm_ai_and_webhook.py
git -C d:/alphaonline/arb-monitor commit -m "feat(stage3): add anomaly cooldown FSM, LLM due-diligence analyst, and Telegram/Feishu webhooks"
```

---

### Task 6: End-to-End Pipeline Orchestrator, Dry-Run Fixture Suite, CLI Scheduler & README (Milestone 5)

**Files:**
- Create: `tests/fixtures/recorded_market_bundle.json`
- Create: `src/arb_monitor/pipeline.py`
- Create: `src/arb_monitor/main.py`
- Create: `README.md`
- Test: `tests/integration/test_end_to_end_pipeline.py`

**Interfaces:**
- Consumes: All Stage 0–3 modules (`config`, `mapping`, `collectors`, `engine`, `storage`, `state`, `ai`, `notifier`)
- Produces:
  - `tests/fixtures/recorded_market_bundle.json`: Deterministic multi-minute recorded market scenario containing 5 representative assets:
    1. `NORMAL_ARB` (`ARB` across Binance & Arbitrum Uniswap v3: `~1.2%` spread -> filtered in Stage 1)
    2. `FAKE_PEPE_BSC` (unverified contract sharing `"PEPE"` ticker -> blocked by Stage 0 anti-scam mapping)
    3. `PAUSED_WALLET_COIN` (`40%` apparent spread on OKX with `withdraw_enabled=False` -> filtered in Stage 1)
    4. `HONEYPOT_MEME` (`35%` raw spread passing Stage 1, GoPlus `is_honeypot=True` / `sell_tax=0.25` -> Stage 2 hard-rejected and persisted to `verified_anomalies` with `ai_verdict="TRAP"`)
    5. `REAL_JUP_DISLOCATION` (verified `JUP` across `binance` and `raydium:solana:mainnet` / `uniswap` across 3 consecutive minutes with `> 26%` net spread at `$500` after fees/withdraw/slippage, safe GoPlus report -> triggers Stage 3 AI Analyst -> `OPPORTUNITY` -> outputs formatted alert card!)
  - `pipeline.py`:
    - `MonitorPipeline` orchestrating Stage 0 -> Stage 1 -> Stage 2 -> Stage 3 for a single cycle (`async run_cycle(now_ts: datetime | None = None) -> CycleSummary`), plus `FixturePipelineFactory.from_bundle(bundle_path: Path, work_dir: Path) -> MonitorPipeline` for `--dry-run` mode
  - `main.py`:
    - `parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace` (`--config`, `--once`, `--dry-run`, `--fixture-bundle`, `--max-cycles`)
    - `async async_main(args: argparse.Namespace) -> int` (runs Stage 0 refresh every 24h + bounded 60s polling loop with graceful `SIGINT`/`SIGTERM` shutdown and final `sink.flush_all()`; in `--dry-run --once` replays the recorded multi-minute bundle, flushes Parquet, prints structured alert card(s) to stdout, and exits `0`)

- [ ] **Step 1: Create `tests/fixtures/recorded_market_bundle.json` and write failing integration tests in `tests/integration/test_end_to_end_pipeline.py`**

Must verify Milestone 5 acceptance criteria + Section 四 Item 3:
1. `test_cli_once_dry_run_executes_stage0_to_stage3_and_outputs_alert_card(tmp_path, capsys)`: Invoke `await async_main(parse_args(["--once", "--dry-run", ...]))` (and subprocess `python -m arb_monitor.main --once --dry-run ...`). Verify exit code `0`, structured alert card printed for `REAL_JUP_DISLOCATION`, `asset_mapping.parquet` created without `FAKE_PEPE_BSC` false join, AND `verified_anomalies` Parquet contains BOTH the `HONEYPOT_MEME` (`ai_verdict == "TRAP"`) row and the `REAL_JUP_DISLOCATION` (`ai_verdict == "OPPORTUNITY"`) row!
2. `test_scheduler_runs_10_consecutive_cycles_cleanly_with_single_ai_call_and_bounded_state(tmp_path)`: Run 10 consecutive cycles (`--max-cycles 10` with `poll_interval_s=0.01` in test config) including one injected collector exception on cycle 4; verify 0 unhandled exceptions, AI Analyst invoked only once for the persistent opportunity (`COOLDOWN` suppresses cycles 3–10), and all Parquet buffers flushed cleanly on exit.

- [ ] **Step 2: Run pytest to verify RED**

Run: `$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"; & "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest tests/integration/test_end_to_end_pipeline.py -q -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest`
Expected: FAIL with `ModuleNotFoundError: No module named 'arb_monitor.main'`

- [ ] **Step 3: Implement `pipeline.py`, `main.py`, and `README.md`**

- [ ] **Step 4: Run full pytest suite + CLI `--once --dry-run` smoke command to verify GREEN**

Run:
```powershell
$env:PYTHONPATH="d:/alphaonline/arb-monitor/src"
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -v -p no:cacheprovider --basetemp=d:/alphaonline/arb-monitor/.tmp-pytest
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --config d:/alphaonline/arb-monitor/config/settings.example.yaml
```
Expected: All unit & integration tests PASS; CLI exits `0` and prints structured alert card.

- [ ] **Step 5: Commit Task 6**

```powershell
git -C d:/alphaonline/arb-monitor add src/arb_monitor/pipeline.py src/arb_monitor/main.py tests/fixtures/ tests/integration/ README.md
git -C d:/alphaonline/arb-monitor commit -m "feat(cli): add end-to-end Stage 0-3 orchestrator, dry-run fixtures, scheduler CLI, and docs"
```
