# M3 Paper-Execution Drift Report

- **Generated At (UTC)**: `2026-12-01T15:09:46.396563+00:00`
- **Data Directory**: `data`
- **Window**: `168.0h`

## 1. Execution Drift & Win-Rate Summary

| Metric | Value |
| :--- | ---: |
| Total Paper Trades | 24 |
| Multi-Hop Trades | 18 |
| Feasible Exits | 24 |
| Win Count / Rate | 21 (87.50%) |
| Mean Predicted Profit (USD) | $1.9263 |
| Mean Realized Profit (USD) | $-2.1880 |
| Cumulative Realized Profit (USD) | $-52.5124 |
| Mean Drift (bps) | -98.71 |
| Median Drift (bps) | -1.37 |
| p10 Drift (bps) | -545.70 |
| p90 Drift (bps) | 5.63 |

## 2. Breakdown by Route Type

| Route Type | Trades | Wins | Win Rate | Mean Realized Profit (USD) | Mean Drift (bps) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| CEX_DEX | 6 | 5 | 83.33% | $-2.1598 | -133.99 |
| MULTI_HOP | 18 | 16 | 88.89% | $-2.1974 | -86.96 |

## 3. Exit Failure Attribution & M3 Exit Gate

- **Exit Failure Counts**: `{}`
- **Min Trades OK**: `False`
- **Positive Expectancy OK**: `False`
- **Exit Gate Passed**: `False`
