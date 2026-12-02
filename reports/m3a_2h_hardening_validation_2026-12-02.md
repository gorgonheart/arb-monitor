# M3-A 加固后 2 小时验证报告（2026-12-02 21:51 – 00:01 CST）

- 巡检时间：2026-12-03 00:05 CST
- 服务器：43.173.122.28，窗口 **2.15h / 127 轮**（本轮重启后 cycle_number 从 1 重新计数）
- 版本：`40ff0a6` + `3a62f65` + `f278dd6`（已 push，`origin/main` = `f278dd6`）
- 服务器代码与 HEAD 逐字节一致：`config.py` `2e1772ba…`、`notifier/webhook.py` `2b894191…`、`paper/simulator.py` `cff217d6…`（去 CR 后 md5）

## 1. 结论先行

1. **P0 记账缺陷确认修复**：窗口内 2 笔成交全部 `exit_feasible=True`，`infeasible` 计数为 0；即使出现不可出场，`realized_net_profit_usd` 也记 0 而非 −100% 本金（代码路径已改为回本金、drift=0）。
2. **门禁 2 打通**：`alerts_dispatched = 2`，且 `webhook_no_targets_configured / webhook_rejected / webhook_dispatch_failed` 均为 **0**——说明两次投递都拿到了 WeCom `errcode=0`。**需你在企微群里确认是否看到 2 张卡片**（约 22:20）。
3. **延迟与 429 全面回落**：regular p95 **44.6s**（门限 120），429 仅 **2 次**、cooldown 8 次、call_failed **0**。相比 19h 窗口的 327 / 2477 / 327 是量级下降，但 2h 窗口短、XAUT hub 流量未必复现，不能全部归功于退避改造。
4. **P2 去重生效**：22:20 与 22:25 各有 3 条同 canonical（MEME）包，paper 各只成交 1 笔，`max_per_canonical_per_cycle=1` 按预期生效。
5. **P2 "SKIPPED 不进 paper" 只修了一半**：新闸门名为 `require_ai_verdict_for_tier_b`，**只覆盖 TIER_B**。本次 6 条 TIER_A 全部是 `ai_verdict=UNCERTAIN/SKIPPED`，其中 1 条仍然成交。19h 事件里 37 条未审计 TIER_A 的问题并未闭合。
6. **双档首次出现方向分歧**：同一路径同一时刻，trial（$500）**+$0.28**，optimal（$2500）**−$45.62**。容量上限不是 $2500，optimal 档目前更像"规模压力测试"而非收益对照。

## 2. 遥测（2.15h / 127 轮）

| 指标 | 本次 2.15h | 上一次 19.68h | 上一次 11.65h |
| :--- | ---: | ---: | ---: |
| 错误周期 | 0 / 127 | 0 / 1076 | 0 / 642 |
| regular p50 | 28.6s | 32.1s | 33.0s |
| regular p95 | **44.6s** | 76.6s | 112.6s |
| regular max | 164.8s | — | — |
| discovery p95 / max | 87.8s / 105.3s | — | 152.5s |
| 轮间缺口 >120s | 1 | 27 | — |
| 429 / cooldown / call_failed | **2 / 8 / 0** | 327 / 2477 / 327 | 235 / 2387 / 235 |
| rate_limited_edge | 0 | — | 15 |
| alerts_dispatched | **2** | 0 | 0 |

逐小时（regular，p50 / p95）：

| 时段 | 轮数 | p50 | p95 |
| :--- | ---: | ---: | ---: |
| 21 | 7 | 45 | 88 |
| 22 | 58 | 38 | 53 |
| 23 | 60 | 27 | 40 |
| 00 | 2 | 29 | 31 |

429 只出现在 2 个轮次，未形成任何小时级 p95 抬升。

## 3. 漏斗与 TIER 明细

- 包总数 5,400：`REJECTED 5,231 / WATCHLIST 84 / QUARANTINED 76 / TIER_A 6 / TIER_B 3`
- 9 条 TIER 包**全部是 MEME（`memecoin-2`）**，集中在 3 个轮次，路径为 `binance MEME/USDT → 提币 → DEX → 回卖`：

| 时间 | 档 | 路由 | 分数 | 净价差 | 预测利润 | 规模 | AI |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| 22:20:19 | TIER_A | CEX_DEX | 74.4 | 4.48% | $68.20 | $2,500 | UNCERTAIN |
| 22:20:19 | TIER_A | MULTI_HOP | 70.6 | 4.18% | $51.76 | $2,500 | UNCERTAIN |
| 22:20:19 | TIER_A | MULTI_HOP | 69.8 | 3.98% | $35.52 | $2,500 | SKIPPED |
| 22:24:20 | TIER_B | CEX_DEX | 66.6 | 1.15% | $36.93 | $5,000 | SKIPPED |
| 22:24:20 | TIER_B | MULTI_HOP | 65.4 | 1.70% | $90.68 | $5,000 | SKIPPED |
| 22:24:20 | TIER_B | MULTI_HOP | 63.7 | 1.41% | $38.58 | $5,000 | SKIPPED |
| 22:25:20 | TIER_A | CEX_DEX | 77.5 | 3.46% | $38.18 | $2,500 | SKIPPED |
| 22:25:20 | TIER_A | MULTI_HOP | 75.1 | 3.99% | $50.98 | $2,500 | SKIPPED |
| 22:25:20 | TIER_A | MULTI_HOP | 73.4 | 3.01% | $25.14 | $1,000 | SKIPPED |

- 22:24 的 3 条 TIER_B **全部未进 paper**：`ai_verdict=SKIPPED` 被新闸门拦下（符合 `TIER_B_AI_AUDIT_FIRST` 语义）。
- 22:20 / 22:25 两组 TIER_A 各只有 1 条成交：同 canonical 去重生效。
- 无 GRAM、无 TONCOIN、无 PEPE 路径出现——薄池源本窗口未复现，**因此不能据此宣称 denylist 已生效**。

## 4. Paper 双档（各 2 笔）

| 指标 | paper_trial | paper_optimal |
| :--- | ---: | ---: |
| 成交数 | 2 | 2 |
| 可出场 / 不可出场 | 2 / **0** | 2 / **0** |
| 不可出场已记亏损 | **$0.00** | **$0.00** |
| 累计实现利润 | **+$16.16** | **−$10.16** |
| 胜率 | 2/2 | 1/2 |
| mean drift | −235.4 bps | −233.1 bps |

明细：

| 时间 | 追单源 | 档位 | 规模 | 实现利润 | drift |
| :--- | :--- | :--- | ---: | ---: | ---: |
| 22:23:08 | 22:20 批次 | trial | $500 | **+$15.88** | −130.5 bps |
| 22:23:09 | 22:20 批次 | optimal | $2,500 | **+$35.46** | −130.9 bps |
| 22:26:18 | 22:25 批次 | trial | $500 | **+$0.28** | −340.3 bps |
| 22:26:20 | 22:25 批次 | optimal | $2,500 | **−$45.62** | −335.2 bps |

**规模反噬**：22:26 同一路径，$500 规模 +$0.28，$2,500 规模 −$45.62。价差 3–4% 的 MEME 池在 $2.5k 出场上被吃掉 45 美元，说明该路径真实容量远低于容量阶梯给出的 $2,500。

## 5. 六项待办闭合情况

| 待办（来自 19h 事件报告） | 本次验证 | 结论 |
| :--- | :--- | :--- |
| P0 修 `simulator.py:466` 归零记账 | 窗口 0 笔不可出场；全量 24h 重算 trial 21 笔 +$492.88、optimal 20 笔 +$1,268.00，与手工重算一致 | **已闭合** |
| P0 入场加同规模 exit 预检 | 2 笔成交 precheck 均通过后成交；无薄池样本复现，拦截能力本窗口未被检验 | **已上线，未取证** |
| P1 pancakeswap TONCOIN / uniswap MEME-PEPE 硬拒绝 | 窗口内无相关路径 | **未触发** |
| P1 补 webhook | `alerts_dispatched=2`，零失败日志 | **已打通**（待人工确认收卡） |
| P2 同 canonical 每轮限 1 条 | 3 包同 canonical → 各成交 1 笔 | **已闭合** |
| P2 SKIPPED 包不进 paper | TIER_B 被拦（22:24 组 0 成交）；**TIER_A 仍放行** | **部分闭合** |

## 6. 新发现

1. **P2 — `require_ai_verdict` 覆盖面不足**：闸门只作用于 `TIER_B_AI_AUDIT_FIRST`（`simulator.py:580`），TIER_A 的 UNCERTAIN/SKIPPED 包照常成交（22:23 那笔即来自 `ai=UNCERTAIN`）。要么把闸门扩展到 TIER_A，要么明确"TIER_A 小额试单不看 AI"并在报告里写清语义。
2. **P2 — paper 侧日志近乎为空**：整个窗口 paper 进程只输出 `collector_domain_miss`，**没有任何 `paper_entry_*` / `paper_entry_exit_precheck_failed` 事件**。`precheck_rejected_count` 因此无法从日志审计——本次"9 包 → 2 笔"是我用数据反推的。建议把 paper 入场决策日志级别固定为 info 并单独落盘。
3. **P3 — 双档定位问题**：optimal 档在 MEME 这类薄池上系统性放大亏损，若继续用它做"收益对照"，M3 结论会持续被规模效应污染。建议 optimal 档按 exit requote 容量阶梯取 min，或改名为容量探测档。
4. **P3 — cycle_number 重启归零**：本轮从 1 计数，跨窗口对比必须用 `ts` 而不是 `cycle_number`。
5. **运维侧**：巡检期间 SSH 多次被 `kex_exchange_identification: Connection closed` 拒绝，连续建连会触发限流（疑似 MaxStartups/fail2ban），需要间隔 5–10 分钟才能恢复。后续巡检应单连接批量取数，不要一条命令一连接。

## 7. 建议动作

| 优先级 | 动作 | 理由 |
| :--- | :--- | :--- |
| P1 | 决定 TIER_A 是否也要求 `ai_verdict=OPPORTUNITY`，需要就扩闸门 | 19h 有 34/37 未审计 TIER_A 成交 |
| P1 | 人工确认企微群已收到 22:20 的 2 张卡片 | 门禁 2 签收的最后一步 |
| P2 | paper 入场决策日志落到独立文件（info 级） | 否则 precheck 拦截率永远不可审计 |
| P2 | optimal 档规模按 exit requote 容量取 min | $2.5k 在 MEME 上把 +$0.28 打成 −$45.62 |
| P3 | 延长窗口到 8–12h 再判 30 笔目标 | 本窗口成交率 0.93 笔/h，2h 样本量不足 |

**总体判断**：加固方向正确且生效——记账不再产生幻影亏损、重复下单被去重、未审计 TIER_B 被拦、告警真正送达、延迟与 429 回到门限内。但 2 小时只够验证"不坏"，不足以验证"能赚钱"：本窗口 4 笔里 2 笔正 2 笔负，规模效应仍是最大不确定项。
