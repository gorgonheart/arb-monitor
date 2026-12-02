# M3-A 验证 Run 状态巡检（43.173.122.28）

- 巡检时间：2026-12-02 12:05 CST（窗口起点 2026-12-02 00:26:22 CST）
- 部署版本：`74f5419`（服务器目录非 git 仓库，为 rsync 部署）
- 运行时长：11.65h / 642 轮（last cycle 620）
- 配置：`config/settings.validation.yaml`（coarse 1.5% / net 2% / tier_a 65 分 / tier_b 50 分 / trial $500 / `canonical_id_denylist: [vana]`）

## 1. 进程与宿主

| 进程 | id | uptime | restarts | status | RSS |
| :--- | ---: | ---: | ---: | :--- | ---: |
| arb-monitor-validation | 8 | 11h | 2 | online | 985 MB |
| arb-paper-trial | 9 | 11h | 2 | online | 350 MB |
| arb-paper-optimal | 10 | 11h | 2 | online | 354 MB |
| gemini-bridge | 11 | 11h | 0 | online | 20 MB |

- restarts=2 均为 00:26/00:51 配置切换时的主动重启，非崩溃；三份 `-error.log` 只有部署时的 `KeyboardInterrupt`。
- 宿主：load 1.4%、内存 2.2/7.7 GB、磁盘 68%（115G/178G）。pm2 save 已持久化。

## 2. 遥测（11.65h / 642 轮）

| 指标 | 值 | 对比 M1 窗口 |
| :--- | ---: | ---: |
| 错误周期 | 0 / 642（0%） | 0 / 1500 |
| regular p50 | 33.05s | 9.39s |
| regular p95 | **112.57s**（门限 120） | 26.21s |
| discovery max | 152.5s | 79.6s |
| 最大轮间缺口 | 154s | 79.6s |
| 429 / cooldown / call_failed | 235 / 2387 / 235 | 26 / 0 / 未计 |
| rate-limited cycles | 137 / 642（22.6%） | — |
| Stage2 缓存命中率 | 81.19% | — |

逐小时（p95 / 429）：

| 时段 | 轮数 | p50 | p95 | 429 |
| :--- | ---: | ---: | ---: | ---: |
| 00 | 31 | 30.4 | 92.5 | 1 |
| 01 | 59 | 40.1 | 64.4 | 7 |
| 02 | 57 | 55.2 | 86.8 | 26 |
| 03 | 42 | 72.0 | **140.7** | 30 |
| 04 | 32 | 121.5 | **147.7** | 44 |
| 05 | 58 | 33.6 | 79.8 | 11 |
| 06–07 | 118 | 32–44 | 62–68 | 2 |
| 08 | 60 | 31.0 | 51.3 | 43 |
| 09 | 60 | 31.7 | 52.8 | 52 |
| 10–12 | 125 | 27–39 | 39–58 | 24 |

**结论**：全窗口 p95 达标靠 05:00 后恢复拉回；03:00–04:59 两个整点小时 p95 已实际超 120s 门限。

## 3. 漏斗与分档

- Tier：`QUARANTINED 25 / REJECTED 17133 / TIER_B_AI_AUDIT_FIRST 4 / WATCHLIST 2859`；**TIER_A 仍为 0**。
- 主要 reject 原因：`insufficient_liquidity 7947`、`bridge_latency_exceeded 6529`、`TRANSFER_PAUSABLE 1976`、`no_bridge_route 1528`、`insufficient_dex_liquidity 1076`。
- 分数：actionable 2863 条，p50 13.6 / p75 29.6 / p90 47.0；最高分 BRKBB 73.01（净利 $13.12）。
- **分档卡点不是分数**：BRKBB 73.01 ≥ tier_a_min_score 65、利润 $13.12 ≥ $5、钱包已验证，但 `trigger_net_spread_pct` 仅 0.56–0.64% < `net_spread_pct=0.02`，按 `engine/scoring.py:233` 落到 WATCHLIST。真实门槛是 2% 净价差。
- 4 条 TIER_B 全部集中在 SPK/BRKBB（净价差 1.3–1.6%）。

## 4. 告警

- `alerts_dispatched = 0`；3 条 AI=OPPORTUNITY（05:00 SPK ×2、07:38 BRKBB）本应触发卡片。
- 根因：`config/settings.validation.yaml` 的 `webhook.telegram_bot_token` / `telegram_chat_id` / `feishu_webhook_url` **三项全为 null**，`dispatch` 空目标返回空列表且不打日志。
- 门禁 2（卡片送达）仍未验证。

## 5. Paper 双档（各 4 笔）

| 指标 | paper_trial | paper_optimal |
| :--- | ---: | ---: |
| 成交数 / 胜率 | 4 / 100% | 4 / 100% |
| 累计实现利润 | +$6.41 | +$6.44 |
| 平均预测 / 实现 | $3.55 / $1.60 | $3.55 / $1.61 |
| mean drift | −77.9 bps | −77.6 bps |
| MULTI_HOP drift（3 笔） | −99.4 bps | −99.2 bps |
| CEX_DEX drift（1 笔） | −13.2 bps | −12.7 bps |

- 明细：05:01 SPK ×3（CEX_DEX 1 + MULTI_HOP 2）、07:39 BRKBB ×1，全部 `TIER_B_AI_AUDIT_FIRST`、`exit_feasible=True`、钱包已验证。
- 门禁：`min_trades 30` 未达（4/30），`Positive Expectancy=True`，exit_gate 未过。
- 按 0.34 笔/h 计，补满 30 笔约需再跑 76h。

## 6. 发现（按优先级）

1. **P1 — kyberswap BSC 单点 429 打满延迟**：235 次 429 全部是 `kyberswap:eip155:56`，`tokenIn` 恒为 XAUT `0x21caef8a…a3bf`（caster 成 hub 后被反复请求），并产生 2387 次 cooldown；03–05 点 p95 因此冲到 140–148s。`rate_limited_edge_count` 仅 15，说明不是信号被拦，而是纯延迟税。
2. **P1 — webhook 全 null**：3 张 OPPORTUNITY 卡片零送达，M3-A 门禁 2 无法签收。
3. **P2 — 同 cycle 同标的重复下单**：05:00 三条 SPK 包（1 条 CEX_DEX + 2 条 MULTI_HOP，净价差 1.63%/1.62% 几乎相同）同时成交，等价 3× 同向敞口；缺 per-canonical 并发额度或去重。
4. **P2 — AI 未审计也成交**：4 笔中 BRKBB 那条包 `ai_verdict=SKIPPED`（当轮 ai_calls=0/1，FSM 冷却跳过审计）仍进 paper，与 `TIER_B_AI_AUDIT_FIRST` 语义不一致。
5. **P2 — 双轨无区分度**：4 条包的 `optimal_capital_usd` 全被容量阶梯压到 $250，trial/optimal 两档成交价量一致，$5000 档实际未被验证（非代码 bug，是容量上限）。
6. **P3 — 分档门槛错位**：分数已能到 73，真正拦住 TIER_A 的是 2% 净价差；若目标是 30 笔，应评估 `net_spread_pct` 与 `min_handoff_net_spread_pct` 的标定，而不是继续调 score。
7. **P3 — error 口径仍漏 call_failed**：`collector_error_count=0` 但 119 轮有 call_failed（19.6%），D6 现象复现。
8. aster 可执行率仍 0.00%（quoted 57 / verified 0），binance 97.01%，backpack/hyperliquid 100%。

## 7. 建议动作

| 优先级 | 动作 | 影响 |
| :--- | :--- | :--- |
| P1 | 对 `kyberswap:eip155:56` + XAUT hub 加 per-partition 指数退避（或临时 denylist 该 tokenIn 作为 in-asset） | 直接消除 429 与 p95 超标风险 |
| P1 | 配 telegram_chat_id 或 feishu_webhook_url 后重启 monitor | 解锁门禁 2 |
| P2 | 同 cycle 同 canonical_id 只保留最高分 1 条进 paper | 避免敞口放大、漂移样本被重复计入 |
| P2 | 明确 SKIPPED 包是否允许成交；不允许则在 paper 入口加 ai_verdict 过滤 | 保持 AI_AUDIT_FIRST 语义 |
| P3 | 评估把 `net_spread_pct` 降到 1.5% 或延长观察窗口，二者取一 | 30 笔目标可达性 |

**总体判断**：运行本身健康（0 错误周期、进程稳定、数据连续），M3-A 首次跑出 TIER_B → AI → paper 的完整闭环（4 笔全胜、漂移收敛到 −78bps）；但延迟余量已被 429 吃掉，且门禁 2 因 webhook 缺失硬阻塞，双轨与去重问题使样本含重复项。
