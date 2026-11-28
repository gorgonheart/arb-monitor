# Milestone 1 Shadow-Run Calibration Report

- **Generated At (UTC)**: `2026-11-28T00:27:33.311545+00:00`
- **Data Directory**: `data\m1_8h`
- **Window**: `8.1h`

## 1. Runtime & Latency Summary

| Metric | Value |
| :--- | ---: |
| Total Cycles | 466 |
| Observed Span (hours) | 8.00 |
| Regular Cycle p50 (s) | 39.2575 |
| Regular Cycle p95 (s) | 72.5018 |
| Regular Cycle p95 Limit (s) | 120.0 |
| Discovery Cycle Max (s) | 237.8600 |
| Avg Stage2EdgeCache Hit Rate | 33.16% |
| Stage 1 Noise Pools Filtered | 1713 |
| Total Collector Errors | 0 |

## 2. Wallet Verification Coverage

| Venue | Class | Quoted | Quoted Verified | Executability | All Mapped | Verified | Map Coverage |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| aster | HYBRID_DEX | 35 | 0 | 0.00% | 40 | 0 | 0.00% |
| backpack | HYBRID_DEX | 29 | 29 | 100.00% | 1244 | 1244 | 100.00% |
| binance | CEX | 475 | 475 | 100.00% | 774 | 774 | 100.00% |
| hyperliquid | HYBRID_DEX | 2 | 2 | 100.00% | 199 | 199 | 100.00% |

_`Executability` = verified CEX mappings / assets the venue actually quoted in the window (the M1 gate basis). `Map Coverage` = verified / all mapped rows, which is diluted by CoinGecko fallback rows that never enter a candidate path._

## 3. Funnel, Tier & Trap Attribution

- **Tier Counts**: `{"QUARANTINED": 11, "REJECTED": 1608, "TIER_A_TRIAL_EXEC": 18, "TIER_B_AI_AUDIT_FIRST": 4}`
- **Top Hard Reject Reasons**: `{"insufficient_liquidity": 1608}`
- **Top Dislocation Flags**: `{"CORP_ACTION_SPLIT_SUSPECT": 456, "EXTREME_UNVERIFIED_OUTLIER": 460}`
- **AI Verdict Distribution**: `{"SKIPPED": 1637, "UNCERTAIN": 4}`

## 4. Top Multi-Hop Candidates & Score/Profit Quantiles

- **Score Quantiles (non-rejected)**: `{"p25": 83.2951, "p50": 87.5723, "p75": 90.2328, "p90": 92.3097}`
- **Expected Net Profit Quantiles USD (non-rejected)**: `{"p25": 33258.5803, "p50": 33524.7461, "p75": 33654.219, "p90": 33764.4912}`

| # | Symbol | Tier | Route | Score | Net Spread | Net Profit (USD) | Dur(s) | AI |
| ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 1 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 696.76% | $3483.82 | 74 | SKIPPED |
| 2 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 93.09 | 693.96% | $3469.78 | 74 | SKIPPED |
| 3 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 92.61 | 685.12% | $3425.59 | 160 | SKIPPED |
| 4 | SNDKB | TIER_A_TRIAL_EXEC | CEX_DEX | 92.35 | 695.44% | $33716.26 | 68 | SKIPPED |
| 5 | SNDKB | TIER_A_TRIAL_EXEC | CEX_DEX | 92.14 | 692.97% | $33618.13 | 68 | UNCERTAIN |
| 6 | SNDKB | TIER_A_TRIAL_EXEC | CEX_DEX | 90.94 | 697.52% | $33835.47 | 68 | SKIPPED |
| 7 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 90.34 | 696.69% | $33768.77 | 160 | SKIPPED |
| 8 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 90.34 | 696.21% | $33737.13 | 160 | SKIPPED |
| 9 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 90.23 | 689.86% | $3449.30 | 74 | SKIPPED |
| 10 | SNDKB | TIER_A_TRIAL_EXEC | MULTI_HOP | 90.13 | 694.57% | $33691.24 | 160 | UNCERTAIN |

## 5. Calibration Recommendations & M1 Exit Gate Verdict

- **Exit Gate Passed**: `False`
- **Span >= 24h**: `False`
- **Regular Cycle p95 < 120s**: `True`
- **>= 3 CEXs >= 80% Verified**: `False`
- **Zero Fatal Errors**: `True`

### Gate Reasons
- Observed span 8.00h < required 24.0h.
- CEX venues with >= 80% quoted-asset executability: 1 < 3.

### Calibration Recommendations
- Configure read-only ARB_MONITOR_CEX_{VENUE}_API_KEY/API_SECRET env vars and verify via preflight CLI to achieve >=80% wallet verification on >=3 CEXs.
- Calibrate tier_a_min_score (observed p50=87.6, p75=90.2) and tier_a_min_profit_usd (p75=$33654.22) against M3 paper-execution drift.
