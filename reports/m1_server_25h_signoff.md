# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-12-01T15:10:19.397721+00:00`
- **Data Directory**: `data`
- **Window**: `25.0h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 1500 |
| Observed Span (hours) | 24.99 |
| Regular Cycle p50 (s) | 8.6915 |
| Regular Cycle p95 (s) | 26.2120 |
| Regular Cycle p95 Limit (s) | 120.0 |
| Discovery Cycle Max (s) | 79.6021 |
| Avg Stage2EdgeCache Hit Rate | 46.20% |
| Stage 1 Noise Pools Filtered | 6294 |
| Total Collector Errors | 0 |
| Error Cycles (collector_error_count > 0) | 0 / 1500 (0.0%) |
| Total Collector 429s / Cooldowns | 26 / 0 |
| Rate-Limited Cycles | 26 / 1500 (1.7%) |

## 2. Wallet Verification Coverage

| Venue | Class | Quoted | Quoted Verified | Executability | All Mapped | Verified | Map Coverage |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| aster | HYBRID_DEX | 57 | 0 | 0.00% | 77 | 0 | 0.00% |
| backpack | HYBRID_DEX | 44 | 44 | 100.00% | 1279 | 1279 | 100.00% |
| binance | CEX | 634 | 614 | 96.85% | 1355 | 1306 | 96.38% |
| hyperliquid | HYBRID_DEX | 149 | 149 | 100.00% | 205 | 205 | 100.00% |

_`Executability` = verified CEX mappings / assets the venue actually quoted in the window (the M1 gate basis). `Map Coverage` = verified / all mapped rows, which is diluted by CoinGecko fallback rows that never enter a candidate path._

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 480, "REJECTED": 5035, "WATCHLIST": 781}`
- **Top Hard Reject Reasons**: `{"TRANSFER_PAUSABLE": 205, "bridge_latency_exceeded": 8, "insufficient_buy_liquidity": 41, "insufficient_dex_liquidity": 209, "insufficient_liquidity": 4480, "insufficient_sell_liquidity": 152, "no_bridge_route": 45, "wave_a_probe_rejected": 29}`
- **Top Dislocation Flags**: `{"CORP_ACTION_SPLIT_SUSPECT": 911, "EXTREME_PRICE_DISLOCATION": 186, "EXTREME_UNVERIFIED_OUTLIER": 3, "TOKENIZED_STOCK_UNIT_MISMATCH": 441}`
- **AI Verdict Distribution**: `{"SKIPPED": 6091, "TRAP": 205}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Calibration Basis**: `781` actionable packet(s) (TIER_A / TIER_B / WATCHLIST); `480` quarantined trap packet(s) excluded from all quantiles below.
- **Score Quantiles (actionable)**: `{"p25": 22.1278, "p50": 25.7278, "p75": 27.6111, "p90": 27.6111}`
- **Expected Net Profit Quantiles USD (actionable)**: `{"p25": 0.4659, "p50": 2.6594, "p75": 8.1033, "p90": 19.7325}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | RIVER | WATCHLIST | DEX_DEX_CROSSCHAIN | 74.67 | 14.40% | $110.37 | 13 | SKIPPED |
| 2 | VANA | WATCHLIST | MULTI_HOP | 60.48 | 10.78% | $92.65 | 114 | SKIPPED |
| 3 | VANA | WATCHLIST | MULTI_HOP | 60.46 | 10.75% | $92.31 | 114 | SKIPPED |
| 4 | VANA | WATCHLIST | MULTI_HOP | 60.37 | 10.73% | $92.37 | 129 | SKIPPED |
| 5 | VANA | WATCHLIST | MULTI_HOP | 60.26 | 10.41% | $90.27 | 114 | SKIPPED |
| 6 | VANA | WATCHLIST | MULTI_HOP | 60.26 | 10.41% | $90.16 | 114 | SKIPPED |
| 7 | VANA | WATCHLIST | MULTI_HOP | 60.16 | 10.36% | $90.13 | 129 | SKIPPED |
| 8 | VANA | WATCHLIST | MULTI_HOP | 57.02 | 8.65% | $76.51 | 499 | SKIPPED |
| 9 | VANA | WATCHLIST | MULTI_HOP | 57.02 | 8.65% | $76.51 | 499 | SKIPPED |
| 10 | VANA | WATCHLIST | MULTI_HOP | 50.68 | 7.31% | $36.54 | 379 | SKIPPED |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `True`
- **Span >= 24h**: `True`
- **Regular Cycle p95 < 120s**: `True`
- **Required CEX Coverage (binance)**: `True`
- **Error Cycle Budget <= 2.0%**: `True`

### Gate Reasons
- All Milestone 1 Exit Criteria satisfied.

### Calibration Recommendations
- Zero TIER_A candidates observed; actionable p75 score=27.6 and p75 profit=$8.10 — consider tuning tier_a_min_score / tier_a_min_profit_usd.
