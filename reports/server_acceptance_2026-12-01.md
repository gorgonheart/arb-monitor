# 服务器运行验收检查 — 43.173.122.28

- 检查时间：2026-12-01 21:10–21:20 (CST) / 13:10–13:20 (UTC)
- 观测窗口：**Phase B 起点 2026-11-30T21:56:43+08 → 2026-12-01 21:11:09**，共 **23.24 h / 1,395 轮**
- 部署构建：`2b2abc2`（main），`config/settings.yaml` = Phase B 生产阈值（`net_spread_pct 0.20`、`min_handoff_net_spread_pct 0.15`、`coarse_spread_pct 0.15`、`multihop_coarse_spread_pct 0.12`）
- 进程：pm2 `arb-monitor`(id 4) + `arb-paper`(id 6)，均 online，`dump.pm2` 21:56 已保存

## 结论（两把尺子分开看）

| 验收维度 | 判定 | 说明 |
| --- | --- | --- |
| **运行时/工程验收（M1）** | **可以验收**（只差一个报告口径项） | 24h 内 0 错误周期、p95 26.7s、0 次非计划重启、无缺口、宿主负载正常。唯一未过项是 `Observed Span 23.99h < 24h`，且这是**报告命令的窗口截断缺陷**，不是运行问题 |
| **业务/策略验收（M3）** | **不能验收，且当前配置下永远过不了** | 23.24h 内 TIER_A=0、TIER_B=0；paper 近 23h 0 笔成交；M3 门禁要求 ≥30 笔 + 正期望，结构上不可能达成 |

## 1. 运行态实测（Phase B 窗口）

| 指标 | 实测 | 门限 | 判定 |
| --- | --- | --- | --- |
| 连续运行 | 23.24 h，1,395 轮 | — | 正常 |
| 周期缺口 | max 79.6 s，>120s 缺口 0 次 | — | 无断档 |
| regular p50 / p95 / max | 9.39 s / **26.9 s** / 55.4 s | p95 < 120 s | PASS |
| discovery p50 / p95 / max | 25.2 s / 53.5 s / 79.6 s | — | 正常 |
| 错误周期 | **0 / 1,395**（`collector_error_count` 全 0） | ≤ 2% | PASS |
| HTTP 429 | 26 次（分散在 9 个小时，1–5 次/小时） | 有界 | 良性 |
| 限流冷却 / 熔断 | `collector_rate_limit_cooldown` 0 次、`circuit_open=True` 0 次 | 0 | PASS |
| pm2 重启 | restarts=2（均为部署/切换手动重启），unstable **0**；`error.log` **0 字节** | 0 崩溃 | PASS |
| 资源 | monitor RSS 736 MB / paper 297 MB；宿主 load 0.13、内存 1.5 G/7.7 G、磁盘 68% | — | 充足 |
| paper 轮询活性 | `/proc/<pid>/io` 20 s 内 rchar +1,568 B（= 2×784 B handoff，10 s 一次），26 线程、0 报错 | 活着 | PASS |
| CEX 可执行率 | binance **96.84%**、backpack 100%、hyperliquid 100%、aster **0%** | binance 必需 | PASS（aster 非门禁） |

## 2. M1 门禁（`reports/m1_server_24h_report.md`）

| 门禁项 | 结果 |
| --- | --- |
| Span ≥ 24h | **False**（23.99h） |
| regular p95 < 120s | True（26.71s） |
| binance CEX 覆盖 | True（96.84%） |
| 错误周期预算 ≤ 2% | True（0.0%） |

**这不是运行缺陷。** `diagnostics/report.py:270` 把窗口截断为 `max(ts) - hours`，再取窗内 span，所以 `--hours 24` 数学上永远得到 23.99h。
计划里的签收命令 `--hours 24` 必然失败；应改成 `--hours 25`（≥25h uptime 后运行），或把 span 判定改成 `min(hours, uptime)`。

建议签收时间：**今晚 22:56 之后**（25h uptime），命令：

```bash
cd ~/apps/arb-monitor && PYTHONPATH=src ./.venv/bin/python -m arb_monitor.diagnostics.report \
  --data-dir data --hours 25 --max-regular-p95-s 120 \
  --required-cex-venues binance --min-cex-verified-ratio 0.0 \
  --max-error-cycle-ratio 0.02 --output reports/m1_server_25h_signoff.md
```

## 3. M3 门禁（`reports/m3_paper_report.md`）

| 指标 | 实测 |
| --- | --- |
| Paper trades（168h 窗口） | 24 笔，**全部落在 11-30 21:45–21:55（Phase A 冒烟）**，Phase B 内 **0 笔** |
| Exit feasible | 24 / 24（100%） |
| Win rate | 21 / 24（87.5%） |
| Mean drift | **−98.7 bps**（p10 −545.7 / p90 +5.6） |
| 累计已实现 | **−$52.51** |
| 门禁 | Min Trades ≥30 **False**；正期望 **False** |

**结构性原因（不是运行问题）：** `arb-paper` 启动参数是 `--tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST`，而 Phase B 的 15%/20% 阈值下这两档 23h 内一次都没产生（实测 WATCHLIST 上限 14.4%，中位 0.13%）。paper 永远订阅不到候选 → 永远 0 笔 → M3 门禁无法推进。

## 4. 两个必须处理的风险发现

### 4.1 排名第一的"机会"是薄池噪声，且离 TIER_A 只差 0.33 分

24h 内最高候选 RIVER（DEX_DEX_CROSSCHAIN，14.40% 净价差、$110 预期利润、score **74.67**，`tier_a_min_score=75`）。溯源到粗报价：

| 时间 | pancakeswap:8453 (Base) | pancakeswap:56 (BSC) |
| --- | --- | --- |
| 17:00:08 | **0.5584**（liq $8.8k） | 0.9613（liq $143k） |
| 17:01:08 | **0.7891** | 0.9653 |
| 16:59:08 | 0.9891 | 0.9582 |

Base 侧同一池子 3 分钟内 0.99 → 0.56 → 0.79，是典型薄池脏报价；`min_dex_liquidity_usd = 5000` 让 $8.8k 的池子通过，且跨链 DEX-DEX 路径没有"价格稳定性"校验（现有的 `max_stage1_dex_cex_price_ratio` 只比 DEX vs CEX，这条路径没有 CEX 腿）。
**风险：**只要 score 多 0.33 分（或阈值稍放宽），它就会变成 TIER_A 被 paper 成交，记一笔虚假 +11% 收益，直接把 M3 漂移统计往正方向污染。

### 4.2 VANA 的 CEX-DEX 偏离是**持续性**偏离，不是错价

| 时间 | binance | uniswap:1 | aerodrome:8453 |
| --- | --- | --- | --- |
| 19:51 | 0.749 | 0.684 | 0.6958 |
| 19:52 | 0.798 | 0.7041 | 0.6979 |
| 19:53 | 0.828 | 0.7308 | 0.7275 |

Binance 恒高于 DEX 8–14%，且持续数小时。持续偏离 = 资产不是同一个（同名 ticker 映射错误）或不可转账，**不是**可套利错价。24h 里 >1% 的候选只有 3 个 symbol：RIVER(2 条)、VANA(9 条)、ZRO(2 条，1.5%)，WATCHLIST 全部只有 **15 个 symbol / 762 条**——证据面很薄。

## 5. 待办（按优先级）

1. **P0｜签收 M1**：22:56 后用 `--hours 25` 出正式报告（现有命令必然卡在 23.99h）。
2. **P0｜决定 M3 怎么走**：要么把 `WATCHLIST` 加回 `arb-paper --tiers`（生产阈值照旧用于分档），换取 drift 样本；要么明确接受 M3 门禁在 Phase B 下不推进。
3. **P1｜假信号治理**（放宽阈值前必做）：
   - 跨链 DEX-DEX 路径加"同池价格跨 N 轮稳定"校验 + 提升薄池下限（$5k → $50k 量级）；
   - 核查 VANA 的 CEX↔DEX 映射（同名不同合约），必要时按 `(chain, contract)` 严格化。
4. **P2｜杂项**：aster 可执行率 0%（非门禁但用 aster 腿不可执行）；`ai_calls_count=0`（LLM key 未配，verdict 全 SKIPPED，13 个 TRAP 来自确定性标记）；`collector_429_count` 早期分区为 NULL（`union_by_name` 已兼容，读数时注意）。
