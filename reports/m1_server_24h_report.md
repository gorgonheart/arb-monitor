# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-12-01T13:14:01.404016+00:00`
- **Data Directory**: `data`
- **Window**: `24.0h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 1440 |
| Observed Span (hours) | 23.99 |
| Regular Cycle p50 (s) | 9.9839 |
| Regular Cycle p95 (s) | 26.7056 |
| Regular Cycle p95 Limit (s) | 120.0 |
| Discovery Cycle Max (s) | 79.6021 |
| Avg Stage2EdgeCache Hit Rate | 48.12% |
| Stage 1 Noise Pools Filtered | 6133 |
| Total Collector Errors | 0 |
| Error Cycles (collector_error_count > 0) | 0 / 1440 (0.0%) |
| Total Collector 429s / Cooldowns | 26 / 0 |
| Rate-Limited Cycles | 26 / 1440 (1.8%) |

## 2. Wallet Verification Coverage

| Venue | Class | Quoted | Quoted Verified | Executability | All Mapped | Verified | Map Coverage |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| aster | HYBRID_DEX | 57 | 0 | 0.00% | 77 | 0 | 0.00% |
| backpack | HYBRID_DEX | 44 | 44 | 100.00% | 1279 | 1279 | 100.00% |
| binance | CEX | 633 | 613 | 96.84% | 1345 | 1296 | 96.36% |
| hyperliquid | HYBRID_DEX | 149 | 149 | 100.00% | 205 | 205 | 100.00% |

_`Executability` = verified CEX mappings / assets the venue actually quoted in the window (the M1 gate basis). `Map Coverage` = verified / all mapped rows, which is diluted by CoinGecko fallback rows that never enter a candidate path._

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 561, "REJECTED": 5267, "WATCHLIST": 926}`
- **Top Hard Reject Reasons**: `{"TRANSFER_PAUSABLE": 202, "bridge_latency_exceeded": 23, "insufficient_buy_liquidity": 48, "insufficient_dex_liquidity": 197, "insufficient_liquidity": 4696, "insufficient_sell_liquidity": 154, "no_bridge_route": 35, "wave_a_probe_rejected": 29}`
- **Top Dislocation Flags**: `{"CORP_ACTION_SPLIT_SUSPECT": 1060, "EXTREME_PRICE_DISLOCATION": 186, "EXTREME_UNVERIFIED_OUTLIER": 3, "TOKENIZED_STOCK_UNIT_MISMATCH": 474}`
- **AI Verdict Distribution**: `{"SKIPPED": 6552, "TRAP": 202}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Calibration Basis**: `926` actionable packet(s) (TIER_A / TIER_B / WATCHLIST); `561` quarantined trap packet(s) excluded from all quantiles below.
- **Score Quantiles (actionable)**: `{"p25": 22.3319, "p50": 25.7278, "p75": 27.6111, "p90": 27.95}`
- **Expected Net Profit Quantiles USD (actionable)**: `{"p25": 0.8307, "p50": 3.8224, "p75": 10.058, "p90": 22.6437}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | RIVER | WATCHLIST | DEX_DEX_CROSSCHAIN | 74.67 | 14.40% | $110.37 | 13 | SKIPPED |
| 2 | VANA | WATCHLIST | MULTI_HOP | 60.48 | 10.78% | $92.65 | 114 | SKIPPED |
| 3 | VANA | WATCHLIST | MULTI_HOP | 60.46 | 10.75% | $92.31 | 114 | SKIPPED |
| 4 | VANA | WATCHLIST | MULTI_HOP | 60.37 | 10.73% | $92.37 | 129 | SKIPPED |
| 5 | VANA | WATCHLIST | MULTI_HOP | 60.26 | 10.41% | $90.27 | 114 | SKIPPED |
| 6 | VANA | WATCHLIST | MULTI_HOP | 60.26 | 10.41% | $90.16 | 114 | SKIPPED |
| 7 | VANA | WATCHLIST | MULTI_HOP | 60.16 | 10.36% | $90.13 | 129 | SKIPPED |
| 8 | VANA | WATCHLIST | DEX_CEX | 59.36 | 5.03% | $5.03 | 67 | SKIPPED |
| 9 | VANA | WATCHLIST | MULTI_HOP | 57.02 | 8.65% | $76.51 | 499 | SKIPPED |
| 10 | VANA | WATCHLIST | MULTI_HOP | 57.02 | 8.65% | $76.51 | 499 | SKIPPED |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `False`
- **Span >= 24h**: `False`
- **Regular Cycle p95 < 120s**: `True`
- **Required CEX Coverage (binance)**: `True`
- **Error Cycle Budget <= 2.0%**: `True`

### Gate Reasons
- Observed span 23.99h < required 24.0h.

### Calibration Recommendations
- Zero TIER_A candidates observed; actionable p75 score=27.6 and p75 profit=$10.06 — consider tuning tier_a_min_score / tier_a_min_profit_usd.
