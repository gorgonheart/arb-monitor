# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-11-27T05:47:21.257531+00:00`
- **Data Directory**: `data`
- **Window**: `72.0h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 22 |
| Observed Span (hours) | 0.51 |
| Regular Cycle p50 (s) | 37.7970 |
| Regular Cycle p95 (s) | 59.4915 |
| Discovery Cycle Max (s) | 217.5150 |
| Avg Stage2EdgeCache Hit Rate | 73.10% |
| Stage 1 Noise Pools Filtered | 133 |
| Total Collector Errors | 0 |

## 2. Wallet Verification Coverage

| Venue | Class | Verified | Total | Coverage |
| :--- | :--- | ---: | ---: | ---: |
| aster | HYBRID_DEX | 0 | 64 | 0.00% |
| backpack | HYBRID_DEX | 1260 | 1260 | 100.00% |
| binance | CEX | 0 | 797 | 0.00% |
| gate | CEX | 392 | 1048 | 37.40% |
| hyperliquid | HYBRID_DEX | 202 | 202 | 100.00% |
| okx | CEX | 0 | 516 | 0.00% |

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 163, "REJECTED": 83}`
- **Top Hard Reject Reasons**: `{"insufficient_liquidity": 83}`
- **Top Dislocation Flags**: `{"EXTREME_UNVERIFIED_OUTLIER": 208}`
- **AI Verdict Distribution**: `{"SKIPPED": 246}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Score Quantiles (non-rejected)**: `{"p25": 73.5017, "p50": 76.6816, "p75": 80.3601, "p90": 81.5752}`
- **Expected Net Profit Quantiles USD (non-rejected)**: `{"p25": 3444.449, "p50": 16678.7031, "p75": 33104.3473, "p90": 33606.1627}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | SNDKB | QUARANTINED | MULTI_HOP | 86.09 | 689.01% | $3445.04 | 74 | SKIPPED |
| 2 | SNDKB | QUARANTINED | MULTI_HOP | 86.09 | 688.77% | $3443.83 | 74 | SKIPPED |
| 3 | SNDKB | QUARANTINED | MULTI_HOP | 86.09 | 688.19% | $3440.94 | 74 | SKIPPED |
| 4 | SNDKB | QUARANTINED | MULTI_HOP | 84.34 | 689.06% | $6860.44 | 160 | SKIPPED |
| 5 | SNDKB | QUARANTINED | MULTI_HOP | 82.73 | 688.81% | $3444.05 | 74 | SKIPPED |
| 6 | SNDKB | QUARANTINED | MULTI_HOP | 82.73 | 686.39% | $3431.97 | 74 | SKIPPED |
| 7 | SNDKB | QUARANTINED | MULTI_HOP | 82.73 | 682.63% | $3413.17 | 74 | SKIPPED |
| 8 | SNDKB | QUARANTINED | MULTI_HOP | 81.79 | 690.30% | $3451.52 | 74 | SKIPPED |
| 9 | SNDKB | QUARANTINED | MULTI_HOP | 81.79 | 689.79% | $3448.97 | 74 | SKIPPED |
| 10 | SNDKB | QUARANTINED | MULTI_HOP | 81.79 | 689.61% | $3448.05 | 74 | SKIPPED |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `False`
- **Span >= 24h**: `False`
- **Regular Cycle p95 < 15s**: `False`
- **>= 3 CEXs >= 80% Verified**: `False`
- **Zero Fatal Errors**: `True`

### Gate Reasons
- Observed span 0.51h < required 24.0h.
- Regular cycle p95 59.49s >= limit 15.0s (or 0 cycles).
- CEX venues >= 80% wallet-verified: 0 < 3.

### Calibration Recommendations
- Lower thresholds.max_stage2_candidates_per_cycle or raise thresholds.multihop_coarse_spread_pct to bring regular cycle p95 below 15s.
- Configure read-only ARB_MONITOR_CEX_{VENUE}_API_KEY/API_SECRET env vars and verify via preflight CLI to achieve >=80% wallet verification on >=3 CEXs.
- Zero TIER_A candidates observed; non-rejected p75 score=80.4 and p75 profit=$33104.35 — consider tuning tier_a_min_score / tier_a_min_profit_usd.
