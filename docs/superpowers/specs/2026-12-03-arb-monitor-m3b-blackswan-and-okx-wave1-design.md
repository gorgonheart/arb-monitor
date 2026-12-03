# Web3 Cross-Venue Arbitrage Monitor — M3-B Black-Swan Replay Suite & OKX Wave 1 Expansion Design

> **Date**: `2026-12-03`
> **Repository**: `gorgonheart/arb-monitor`
> **Baseline**: Post-M3-A WeCom UX & Window Audit (`7c714bb` + `m3a_wecom_and_window_audit`)
> **Related Plan**: [docs/superpowers/plans/2026-12-03-arb-monitor-m3b-blackswan-and-okx-wave1.md](../plans/2026-12-03-arb-monitor-m3b-blackswan-and-okx-wave1.md)

---

## 1. Intent, Code Audit Findings & Locked Rulings

With M3-A stability proven across 10h+ (`0` errors, `p95 = 53.3s`, `0` infeasible exits, WeCom delivery active, decision funnel verified), the primary bottleneck to real multi-venue opportunity coverage is single-CEX supply (`0.39` trades/h on Binance alone). Before expanding to OKX (Wave 1) and switching production to 20% black-swan watch, static code inspection uncovered **3 real OKX integration bugs** that would silently break OKX wallet verification and Stage 0 mapping on Day 1:

1. **OKX `<COIN>-<CHAIN>` Network Names Fail `normalize_chain()`**:
   - CCXT `okx.fetch_currencies()` emits network keys/names like `APE-ERC20`, `USDT-TRC20`, `USDC-Solana`, `UNI-Arbitrum One`, `DEGEN-Base`, `CAKE-BSC`.
   - `ChainRegistry.normalize_chain()` only matches full strings; every OKX token except `ETH-ERC20` returns `None` and is silently dropped from Stage 0 mapping and live wallet caches.
2. **OKX `ctAddr` Truncated 6-Char Suffix Poisons Contract Joins**:
   - OKX `/api/v5/asset/currencies` returns only the last 6 characters of a token contract in `info.ctAddr` (e.g., `"594381"`). `_extract_contract_address()` currently accepts any non-empty string, preventing `AssetMappingBuilder` from joining OKX onto the full verified CoinGecko/LI.FI contract.
3. **OKX `info.minFee` Withdrawal Fee Omitted**:
   - Both `mapping/sources.py` and `collectors/cex_ccxt.py` check `fee` / `wdFee` / `withdrawFee`, omitting OKX's `info.minFee`.

### Locked User Rulings (`2026-12-03`)

- **Ruling #1 (OKX Wave 1 Validation-First Rollout)**: Fix all 3 OKX adapters (`chain_normalizer.py`, `mapping/sources.py`, `collectors/cex_ccxt.py`), enable `okx` (`enabled: true`) in `config/profiles/validation.example.yaml` for a 24h shadow/validation gate (`p95 < 90s`, OKX verified wallet coverage `> 0`, `0` fake mappings), while keeping `production.example.yaml` at `enabled: false` until the 24h gate passes.
- **Ruling #2 (M3-B Black-Swan Suite S1–S9 + Signoff CLI)**: Extend M3-B offline deterministic replay coverage from S1–S5 to **S1–S9** (adding S6 Binance↔OKX 25%+ CEX-CEX gap, S7 OKX withdraw/deposit suspension trap, S8 MEME 105% stale 2.05× DEX pool under 20% production config, S9 production-profile thin-pool `$5,000 → $1,000` optimal downsizing), and provide a one-command signoff CLI `python -m arb_monitor.diagnostics.black_swan [--json] [--output <md>]`.

---

## 2. Detailed Component Contracts

### 2.1 OKX Network, Contract & Fee Adapters
- **`src/arb_monitor/mapping/chain_normalizer.py`**:
  - In `ChainRegistry.normalize_chain(raw_network)`: if full exact/collapsed lookup misses and `raw_network` contains `"-"`, split on the first `"-"` (`_, suffix = raw_network.split("-", 1)`) and retry exact/collapsed lookup on `suffix.strip()`. This resolves `APE-ERC20 → eip155:1`, `USDT-TRC20 → tron:mainnet`, `USDC-Solana → solana:mainnet`, `UNI-Arbitrum One → eip155:42161`, `DEGEN-Base → eip155:8453`, `CAKE-BSC → eip155:56` without polluting `chain_registry.yaml`.
- **`src/arb_monitor/mapping/sources.py`**:
  - Add `_is_full_contract_address(chain_id: str, addr: str) -> bool`:
    - `eip155:*`: starts with `0x` and `len == 42` with valid hex digits.
    - `solana:*`: `32 <= len <= 44` Base58 characters.
    - `tron:*`: starts with `T` and `len == 34` (after `normalize_contract_address`).
  - `_extract_contract_address()` ignores truncated suffixes (e.g. OKX 6-char `ctAddr`), returning `None` so `AssetMappingBuilder` merges OKX live wallet/fee states onto verified CoinGecko/LI.FI full contracts.
  - Add `info.get("minFee")` to `withdraw_fee` extraction candidates.
- **`src/arb_monitor/collectors/cex_ccxt.py`**:
  - Add `info.get("minFee")` to `fee_val` extraction candidates in `refresh_wallet_status()`.
- **`config/profiles/validation.example.yaml`**:
  - Set `okx` `enabled: true` (keeping `production.example.yaml` `okx` `enabled: false`).

### 2.2 M3-B Black-Swan Suite S1–S9 & Signoff CLI (`diagnostics/black_swan.py`)
- **`src/arb_monitor/diagnostics/black_swan.py`**:
  - Defines `BlackSwanScenarioResult(scenario_id, name, category, passed, detail)` and `BlackSwanSignoffReport(generated_at, config_path, total_scenarios, passed_scenarios, passed, scenarios)`.
  - Runs deterministic offline verification under `config/profiles/production.example.yaml` (20% production thresholds) across all 9 scenarios:
    - **S1**: Real 36% CEX↔DEX dislocation (POPCAT) → `TIER_A_TRIAL_EXEC`
    - **S2**: LUNA death-spiral negative decay (`-0.08/min`, `300s`) → `LATENCY_DECAY_RISK` + blocked from `TIER_A` (`TIER_B_AI_AUDIT_FIRST`)
    - **S3**: Contract security traps (`TRANSFER_PAUSABLE` / `HONEYPOT`) → `REJECTED`
    - **S4**: Bridge/path latency congestion (`950s > 900s`) → `REJECTED` (`path_latency_exceeded`)
    - **S5**: 8× tokenized-stock split (APPLX) & thin-pool V-bounce (RIVER) → `QUARANTINED`
    - **S6**: Binance ↔ OKX 28% verified CEX-CEX dislocation → `TIER_A_TRIAL_EXEC`
    - **S7**: OKX withdraw/deposit suspended mid-event on 30% gap → blocked (`REJECTED` / not `TIER_A`)
    - **S8**: MEME 105% stale 2.05× DEX pool under 20% production config → `QUARANTINED` (`EXTREME_DEX_DISLOCATION_SUSPECT`)
    - **S9**: Production-profile (`marginal=5%`) thin-pool `$5,000` optimal paper execution → live exit precheck downsizes `$5,000 → $1,000` (`ADMITTED_DOWNSIZED`)
  - CLI entrypoint `python -m arb_monitor.diagnostics.black_swan [--json] [--output reports/m3b_black_swan_signoff.md]` returning exit code `0` iff `report.passed` is `True`.

---

## 3. Verification & 24h OKX Wave 1 Gate
1. All new unit/integration tests in `tests/unit/test_m3b_okx_wave1_and_blackswan_cli.py` and existing `tests/integration/test_black_swan_replay.py` pass with 0 failures.
2. `python -m arb_monitor.diagnostics.black_swan --output reports/m3b_black_swan_signoff.md` exits `0` with `9/9 PASS`.
3. On `43.173.122.28`: add read-only `ARB_MONITOR__CEXS__OKX__API_KEY`, `API_SECRET`, `PASSWORD` to `.env`, run `python -m arb_monitor.diagnostics.preflight --config config/settings.validation.yaml --required-venues binance,okx --strict`, then run a 24h validation window verifying `regular p95 < 90s`, OKX verified wallet coverage `> 0`, and `0` fake mappings.
