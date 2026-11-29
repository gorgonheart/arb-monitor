# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-11-29T17:11:53.076972+00:00`
- **Data Directory**: `data\m1_24h_v3_preflight`
- **Window**: `1.1h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 57 |
| Observed Span (hours) | 0.98 |
| Regular Cycle p50 (s) | 22.8590 |
| Regular Cycle p95 (s) | 39.6526 |
| Regular Cycle p95 Limit (s) | 120.0 |
| Discovery Cycle Max (s) | 233.1880 |
| Avg Stage2EdgeCache Hit Rate | 74.75% |
| Stage 1 Noise Pools Filtered | 112 |
| Total Collector Errors | 0 |
| Error Cycles (collector_error_count > 0) | 0 / 57 (0.0%) |

## 2. Wallet Verification Coverage

| Venue | Class | Quoted | Quoted Verified | Executability | All Mapped | Verified | Map Coverage |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| aster | HYBRID_DEX | 57 | 0 | 0.00% | 77 | 0 | 0.00% |
| backpack | HYBRID_DEX | 45 | 45 | 100.00% | 1279 | 1279 | 100.00% |
| binance | CEX | 632 | 612 | 96.84% | 1161 | 1118 | 96.30% |
| hyperliquid | HYBRID_DEX | 148 | 148 | 100.00% | 205 | 205 | 100.00% |

_`Executability` = verified CEX mappings / assets the venue actually quoted in the window (the M1 gate basis). `Map Coverage` = verified / all mapped rows, which is diluted by CoinGecko fallback rows that never enter a candidate path._

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 380, "REJECTED": 737}`
- **Top Hard Reject Reasons**: `{"TRANSFER_PAUSABLE": 216, "bridge_latency_exceeded": 15, "insufficient_buy_liquidity": 2, "insufficient_liquidity": 673, "insufficient_sell_liquidity": 2, "no_bridge_route": 52}`
- **Top Dislocation Flags**: `{"CORP_ACTION_SPLIT_SUSPECT": 435, "TOKENIZED_STOCK_UNIT_MISMATCH": 183}`
- **AI Verdict Distribution**: `{"SKIPPED": 901, "TRAP": 216}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Calibration Basis**: `0` actionable packet(s) (TIER_A / TIER_B / WATCHLIST); `380` quarantined trap packet(s) excluded from all quantiles below.
- **Score Quantiles (actionable)**: `{}`
- **Expected Net Profit Quantiles USD (actionable)**: `{}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | SNDKB | QUARANTINED | MULTI_HOP | 97.61 | 689.84% | $6832.71 | 160 | SKIPPED |
| 2 | SNDKB | QUARANTINED | MULTI_HOP | 97.61 | 688.39% | $6810.74 | 160 | SKIPPED |
| 3 | SNDKB | QUARANTINED | MULTI_HOP | 97.61 | 678.44% | $6670.24 | 160 | SKIPPED |
| 4 | SNDKB | QUARANTINED | MULTI_HOP | 97.61 | 665.41% | $6512.17 | 160 | SKIPPED |
| 5 | SNDKB | QUARANTINED | MULTI_HOP | 88.36 | 664.03% | $6498.73 | 160 | SKIPPED |
| 6 | SNDKB | QUARANTINED | CEX_DEX | 88.25 | 693.90% | $33694.17 | 68 | SKIPPED |
| 7 | SNDKB | QUARANTINED | CEX_DEX | 88.12 | 695.25% | $33763.12 | 68 | SKIPPED |
| 8 | SNDKB | QUARANTINED | CEX_DEX | 88.12 | 694.59% | $33732.27 | 68 | SKIPPED |
| 9 | SNDKB | QUARANTINED | CEX_DEX | 87.94 | 692.80% | $33640.66 | 68 | SKIPPED |
| 10 | SNDKB | QUARANTINED | CEX_DEX | 87.10 | 693.28% | $33667.99 | 68 | SKIPPED |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `False`
- **Span >= 24h**: `False`
- **Regular Cycle p95 < 120s**: `True`
- **Required CEX Coverage (binance)**: `True`
- **Error Cycle Budget <= 2.0%**: `True`

### Gate Reasons
- Observed span 0.98h < required 24.0h.

### Calibration Recommendations
- Zero actionable candidates: all 380 non-rejected packets were QUARANTINED (inspect CORP_ACTION_SPLIT_SUSPECT / TOKENIZED_STOCK_UNIT_MISMATCH flags and the quarantined symbols before anything else) — tier_a_min_score / tier_a_min_profit_usd calibration is withheld so tier gates are not fitted to trap spreads.
