# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-11-27T09:05:47.544907+00:00`
- **Data Directory**: `data`
- **Window**: `1.1h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 49 |
| Observed Span (hours) | 0.99 |
| Regular Cycle p50 (s) | 66.1015 |
| Regular Cycle p95 (s) | 95.4921 |
| Regular Cycle p95 Limit (s) | 120.0 |
| Discovery Cycle Max (s) | 136.0630 |
| Avg Stage2EdgeCache Hit Rate | 75.03% |
| Stage 1 Noise Pools Filtered | 252 |
| Total Collector Errors | 0 |

## 2. Wallet Verification Coverage

| Venue | Class | Verified | Total | Coverage |
| :--- | :--- | ---: | ---: | ---: |
| aster | HYBRID_DEX | 0 | 64 | 0.00% |
| backpack | HYBRID_DEX | 1260 | 1260 | 100.00% |
| binance | CEX | 479 | 797 | 60.10% |
| gate | CEX | 392 | 1048 | 37.40% |
| hyperliquid | HYBRID_DEX | 202 | 202 | 100.00% |
| okx | CEX | 0 | 516 | 0.00% |

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 240, "REJECTED": 64, "TIER_A_TRIAL_EXEC": 78, "TIER_B_AI_AUDIT_FIRST": 104, "WATCHLIST": 4}`
- **Top Hard Reject Reasons**: `{"insufficient_liquidity": 64}`
- **Top Dislocation Flags**: `{"EXTREME_UNVERIFIED_OUTLIER": 263}`
- **AI Verdict Distribution**: `{"SKIPPED": 470, "UNCERTAIN": 20}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Score Quantiles (non-rejected)**: `{"p25": 76.5752, "p50": 77.713, "p75": 85.1775, "p90": 87.5086}`
- **Expected Net Profit Quantiles USD (non-rejected)**: `{"p25": 32389.1267, "p50": 33125.5289, "p75": 33542.2355, "p90": 33622.5317}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 95.35 | 690.22% | $6872.92 | 160 | UNCERTAIN |
| 2 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.15 | 690.52% | $6875.25 | 160 | SKIPPED |
| 3 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.15 | 686.24% | $6831.17 | 160 | SKIPPED |
| 4 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 688.08% | $6851.63 | 160 | SKIPPED |
| 5 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 691.34% | $3456.69 | 74 | SKIPPED |
| 6 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 690.76% | $3453.81 | 74 | SKIPPED |
| 7 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 690.54% | $3452.69 | 74 | SKIPPED |
| 8 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 690.17% | $3450.84 | 74 | UNCERTAIN |
| 9 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 690.16% | $3450.79 | 74 | SKIPPED |
| 10 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 689.80% | $3449.00 | 74 | SKIPPED |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `False`
- **Span >= 24h**: `False`
- **Regular Cycle p95 < 120s**: `True`
- **>= 3 CEXs >= 80% Verified**: `False`
- **Zero Fatal Errors**: `True`

### Gate Reasons
- Observed span 0.99h < required 24.0h.
- CEX venues >= 80% wallet-verified: 0 < 3.

### Calibration Recommendations
- Configure read-only ARB_MONITOR_CEX_{VENUE}_API_KEY/API_SECRET env vars and verify via preflight CLI to achieve >=80% wallet verification on >=3 CEXs.
- Calibrate tier_a_min_score (observed p50=77.7, p75=85.2) and tier_a_min_profit_usd (p75=$33542.24) against M3 paper-execution drift.
