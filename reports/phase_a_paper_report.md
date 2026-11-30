# M3 Paper-Execution Drift Report

- **Generated At (UTC)**: `2026-11-30T13:55:26.821368+00:00`
- **Data Directory**: `data`
- **Window**: `2.0h`

## 1. Execution Drift & Win-Rate Summary

| Metric | Value |
| :--- | ---: |
| Total Paper Trades | 23 |
| Multi-Hop Trades | 17 |
| Feasible Exits | 23 |
| Win Count / Rate | 20 (86.96%) |
| Mean Predicted Profit (USD) | $1.7919 |
| Mean Realized Profit (USD) | $-2.4974 |
| Cumulative Realized Profit (USD) | $-57.4398 |
| Mean Drift (bps) | -102.93 |
| Median Drift (bps) | -0.92 |
| p10 Drift (bps) | -621.49 |
| p90 Drift (bps) | 5.63 |

## 2. Breakdown by Route Type

| Route Type | Trades | Wins | Win Rate | Mean Realized Profit (USD) | Mean Drift (bps) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| CEX_DEX | 6 | 5 | 83.33% | $-2.1598 | -133.99 |
| MULTI_HOP | 17 | 15 | 88.24% | $-2.6165 | -91.96 |

## 3. Exit Failure Attribution & M3 Exit Gate

- **Exit Failure Counts**: `{}`
- **Min Trades OK**: `False`
- **Positive Expectancy OK**: `False`
- **Exit Gate Passed**: `False`
