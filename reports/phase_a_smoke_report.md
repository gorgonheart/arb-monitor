# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-11-30T13:55:25.387488+00:00`
- **Data Directory**: `data`
- **Window**: `2.0h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 120 |
| Observed Span (hours) | 1.99 |
| Regular Cycle p50 (s) | 20.4192 |
| Regular Cycle p95 (s) | 30.9647 |
| Regular Cycle p95 Limit (s) | 120.0 |
| Discovery Cycle Max (s) | 71.6733 |
| Avg Stage2EdgeCache Hit Rate | 74.81% |
| Stage 1 Noise Pools Filtered | 421 |
| Total Collector Errors | 0 |
| Error Cycles (collector_error_count > 0) | 0 / 120 (0.0%) |
| Total Collector 429s / Cooldowns | 0 / 0 |
| Rate-Limited Cycles | 0 / 120 (0.0%) |

## 2. Wallet Verification Coverage

| Venue | Class | Quoted | Quoted Verified | Executability | All Mapped | Verified | Map Coverage |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| aster | HYBRID_DEX | 57 | 0 | 0.00% | 77 | 0 | 0.00% |
| backpack | HYBRID_DEX | 45 | 45 | 100.00% | 1279 | 1279 | 100.00% |
| binance | CEX | 633 | 613 | 96.84% | 1345 | 1296 | 96.36% |
| hyperliquid | HYBRID_DEX | 149 | 149 | 100.00% | 205 | 205 | 100.00% |

_`Executability` = verified CEX mappings / assets the venue actually quoted in the window (the M1 gate basis). `Map Coverage` = verified / all mapped rows, which is diluted by CoinGecko fallback rows that never enter a candidate path._

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 325, "REJECTED": 1394, "WATCHLIST": 149}`
- **Top Hard Reject Reasons**: `{"TRANSFER_PAUSABLE": 5, "bridge_latency_exceeded": 61, "insufficient_buy_liquidity": 14, "insufficient_dex_liquidity": 4, "insufficient_liquidity": 1261, "insufficient_sell_liquidity": 54, "no_bridge_route": 1}`
- **Top Dislocation Flags**: `{"CORP_ACTION_SPLIT_SUSPECT": 486, "TOKENIZED_STOCK_UNIT_MISMATCH": 288}`
- **AI Verdict Distribution**: `{"SKIPPED": 1863, "TRAP": 5}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Calibration Basis**: `149` actionable packet(s) (TIER_A / TIER_B / WATCHLIST); `325` quarantined trap packet(s) excluded from all quantiles below.
- **Score Quantiles (actionable)**: `{"p25": 23.5722, "p50": 27.95, "p75": 27.95, "p90": 29.6278}`
- **Expected Net Profit Quantiles USD (actionable)**: `{"p25": 4.2763, "p50": 8.4409, "p75": 17.7413, "p90": 27.6306}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | VANA | WATCHLIST | DEX_CEX | 59.36 | 5.03% | $5.03 | 67 | SKIPPED |
| 2 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.39% | $18.95 | 37 | SKIPPED |
| 3 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.34% | $15.90 | 37 | SKIPPED |
| 4 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.39% | $13.08 | 37 | SKIPPED |
| 5 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.36% | $9.86 | 37 | SKIPPED |
| 6 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.44% | $9.38 | 37 | SKIPPED |
| 7 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.37% | $8.06 | 37 | SKIPPED |
| 8 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.34% | $7.10 | 37 | SKIPPED |
| 9 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.22% | $4.55 | 37 | SKIPPED |
| 10 | SKHY.US | WATCHLIST | CEX_DEX | 29.79 | 0.21% | $4.28 | 37 | SKIPPED |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `False`
- **Span >= 24h**: `False`
- **Regular Cycle p95 < 120s**: `True`
- **Required CEX Coverage (binance)**: `True`
- **Error Cycle Budget <= 2.0%**: `True`

### Gate Reasons
- Observed span 1.99h < required 24.0h.

### Calibration Recommendations
- Zero TIER_A candidates observed; actionable p75 score=27.9 and p75 profit=$17.74 — consider tuning tier_a_min_score / tier_a_min_profit_usd.
