# M3 数据可用性评估与部署前确认（43.173.122.28）

> 采集窗口：**2026-11-30 12:35:35 → 20:10:37（7h35m）**，单一 `dt=2026-11-30` 分区，四个运行制式（regime）混合。
> 数据来源：服务器 `~/apps/arb-monitor/data/timeseries/`，DuckDB 直查。查询时点 20:11–20:16。
> 结论一句话：**M3 的代码可以部署，但按初稿参数无法产出任何一笔 paper trade；瓶颈不是采样时长，而是 tier 门槛与当前市场的价差量级差 3–5 倍。**

---

## 1. 数据面规模

| 数据集 | 行数 | 文件 | 说明 |
| --- | --- | --- | --- |
| `coarse_quotes` | 978,787 | 156 | 1,382 个 symbol，每轮 ~2,137 条 |
| `candidate_packets` | 8,172 | 158 | 顶层结构化列 + `packet_json`（2 KB/条） |
| `verified_anomalies` | 8,172 | 158 | 含 `raw_spread_pct` / `net_spread_500_pct` / 容量 |
| `cycle_telemetry` | 456 | 158 | 每轮一行，含 tier 计数与错误计数 |
| `mapping/asset_mapping` | ~29.6k | — | 合约地址/精度/链映射 |
| `timeseries/paper_trades` | **不存在** | — | M3 从未运行 |

各 regime（用于区分"旧构建 / 限流修复 / 0x 开 / 0x 关"四段，跨段比较无意义）：

| Regime | 时间 | 轮次 | 候选 | cycle p50 | 备注 |
| --- | --- | --- | --- | --- | --- |
| P1 legacy | 12:35–15:52 | 197 | 3,287 | 12.1 s | LI.FI 429、`insufficient_dex_liquidity` 725 |
| P2 限流修复 | 16:10–17:12 | 80 | 1,830 | 31.9 s | 全局限流器上线，单轮变长 |
| P3 0x 激活 | 17:12–19:51 | 159 | 2,645 | 14.8 s | 4xx=0，DEX 阶梯稳定 |
| P4 0x 关闭 | 19:51–20:12 | 23 | 372 | 23.8 s | 回到 Kyber 单家 |

---

## 2. 漏斗：0 个可执行候选

| tier | 条数 | 净价差（`expected_net_spread_pct`） |
| --- | --- | --- |
| `TIER_A_TRIAL_EXEC` | **0** | — |
| `TIER_B_AI_AUDIT_FIRST` | **0** | — |
| `WATCHLIST` | **0** | — |
| `REJECTED` | 6,864 | p50 −0.0027 %，p99 0.0377 %，**max 0.0455 %** |
| `QUARANTINED` | 1,270 | 恒定 6.94–7.00 %（**全部 SNDKB**，假价差） |

- 全期 `cycle_telemetry` 的 `tier_a_count + tier_b_count + watchlist_count` 平均 **0.00**，不是偶发。
- `QUARANTINED` 全部来自 `sandisk-bstocks-tokenized-stock`（`CORP_ACTION_SPLIT_SUSPECT` + `TOKENIZED_STOCK_UNIT_MISMATCH`），属正确拦截，不应被 M3 消费。
- tokenized stock 占候选 **46 %**（3,754 条，均值净价差 +2.30 %），crypto 4,418 条，均值 **−0.158 %**。M3 的样本池必须显式排除前者，否则 drift 报告会被假价差污染。

### 2.1 门槛 vs 市场量级

| 门槛（`config/settings.yaml` → `thresholds`） | 取值 | 实测对照 | 倍数 |
| --- | --- | --- | --- |
| `min_handoff_net_spread_pct` | 0.15 % | crypto max **0.0455 %** | 门槛高 **3.3×** |
| `net_spread_pct`（TIER_A 要求） | 0.20 % | 同上 | 高 **4.4×** |
| `min_projected_arrival_spread_pct` | 0.05 % | max 0.0455 % | 高 **1.1×**（唯一"擦边"项） |
| `min_net_profit_usd` | 25 USD | `trial_capital_usd=100` × 4.55 bps ≈ **0.046 USD** | 高 **~540×** |
| `tier_a_min_profit_usd` | 35 USD | 同上 | 高 **~760×** |

**`min_net_profit_usd=25` 与 `trial_capital_usd=100` 本身自相矛盾**：要凑够 25 USD 毛利，需要 25 % 净价差。即便用 5,000 USD 的 `optimal_capital`，也要 0.5 % 价差，仍比实测上限高 11×。这一条单独就足以让 `hard_reject_passed=False`，与 `insufficient_liquidity`（占 REJECTED 的 82 %）叠加，形成"结构上不可能产出门票"的死锁。

### 2.2 净价差分布（REJECTED，按带）

| 净价差带 | 条数 | 涉及标的数 | 全部失败原因 |
| --- | --- | --- | --- |
| ≥ 0.05 % | 0 | 0 | — |
| 0.03–0.05 % | 547 | **1（GRAM）** | 100 % `insufficient_liquidity` |
| 0.02–0.03 % | 202 | 3 | 同上 |
| 0.01–0.02 % | 153 | 5 | 同上 |
| 0–0.01 % | 1,698 | 28 | 同上 |
| < 0 | 4,293 | 84 | 同上为主 |

- 唯一"接近门槛"的标的是 **GRAM**：857 条候选，max 4.55 bps，均值 3.0 bps，路径为
  `hyperliquid ETH/USDC → uniswap WETH→TONCOIN → binance GRAM/USDT`（MULTI_HOP，409–499 s）。
- 即：**被评估路径里没有任何一个标的能稳定给出 >5 bps 的净价差**，0.15 % 的 handoff 门槛在此市场永不可达。

### 2.3 评估面窄，不能反推"全市场无错价"

- 每轮 `stage1_paths_count` 平均 **17.7**、上限 **25**（`max_stage2_candidates_per_cycle=25`），而 coarse 层有 1,382 个 symbol。
- 因此结论只能限定为"**top-25 路径内无错价**"，不能外推。要真正验证错价稀缺性，需扩大 stage2 预算或增加 CEX 覆盖（M2 计划的 Bybit / Bitget / Ethereum 正是为此）。

---

## 3. M3 需要的输入：哪些有、哪些缺

| M3 输入 | 现有数据 | 可用性 |
| --- | --- | --- |
| 候选 tier / score / path | `candidate_packets` 全量 | ✅ 可用 |
| 预估时长 `estimated_total_duration_s` | 全量，按路由可分层 | ✅ 可用 |
| 持续度 `consecutive_duration_min` | p50 0 / p90 60 / max 61 | ✅ 可用 |
| 衰减 `decay_slope_10m` | p50 1e-05 / p90 0.046 / max 1.99 | ✅ 可用（噪声大，需按路由分层） |
| 成本拖累（raw→net） | `verified_anomalies` p50 0.055 pp（MULTI_HOP）/ 0.061 pp（CEX_DEX）/ 0.428 pp（DEX_CEX） | ✅ 可用于成本模型校准 |
| 路径重复频率 | 391 个 signature / 8,172 行，重复间隔 p50 **1.0 min**，min 0.47 min，max 355 min | ✅ 可支撑 `min_repeat_interval_s` |
| **`legs` / `trial_legs`** | REJECTED 与 QUARANTINED **全部为空数组** | ❌ **致命缺口**：M3 锁定 t0 entry / t_exit exit 依赖它 |
| **`paper_trades`** | 目录不存在 | ❌ M3 从未跑过 |
| 单次 quote RTT | 只有 cycle 级耗时，无 per-request 延迟 | ❌ `atomic_reaction_delay_s=3.0` 无实测依据 |
| 429 / 熔断归因 | 旧构建仅有 `collector_error_count`（恒 0） | ❌ 第 5 项部署后才有 |

**关键矛盾**：`REJECTED` 报文里 `legs`/`trial_legs` 为空，因为 hard reject 发生在构建 leg 规格之前；而 `PaperDriftSimulator` 的 entry/exit 锁定完全依赖 `trial_legs`/`legs`。所以**即使放宽 tier 门槛，现有 pipeline 也不会把 leg 规格写进报文** —— 这是 M3 上线前必须补的一处产出，而不是调参能解决的。

---

## 4. 可用于 M3 调整的参数（含数据依据）

| M3 参数 | 初稿 | 数据依据 | 建议 |
| --- | --- | --- | --- |
| `--tiers` | `TIER_A_TRIAL_EXEC` | 全期 0 条 | **短期无法启动**；需新增观察层（见 §5） |
| `min_repeat_interval_s` | 300 s | 同路径重复 p50 1.0 min、同分钟重复 0 次 | 去重语义正确，可降到 **60–120 s** 换样本量 |
| `max_wait_s` | 900 s | duration：CEX_DEX 68 / DEX_DEX 140 / MULTI_HOP 160(p50)、499(max) / DEX_CEX 317 | 保留 900；可按路由设 120/200/300/600 分档 |
| `atomic_reaction_delay_s` | 3.0 s | 无 per-request 遥测 | 部署第 5 项后按实测 RTT 校准（暂留 3.0 并标注为假设） |
| `capital_mode` | `trial` | `trial_capital_usd=100` → 4.55 bps = 0.046 USD，drift 不可观测 | 观测用 **500–1,000 USD**；或按 `optimal_capital` 但上限 5,000 |
| `max_concurrent_trades` | 5 | 单轮候选 17.7，路径唯一 | 合理，保留 |
| drift 指标 | 只统计 mean/median/p10 | 分布右偏（p90 0.046 vs p50 0.00001） | 报告必须同时给 p10/median，不能只看均值 |
| 退出可行性 | `exit_feasible` | 无历史 | 首轮运行后才有 |

---

## 5. 两条可选路线

**路线 A（推荐）：先部署加固，M3 只上线不启动**

1. 部署 `HEAD b24f0be`（含第 4 项两阶段锚点、第 5 项 429/失败归因遥测、M3 simulator/CLI/report）；
2. 配置 `enable_zerox: false`、`provider_rate_limits` 保持现状、`enable_two_stage_dex_probing: true`；
3. **不启动** `python -m arb_monitor.paper run`，因为 0 候选必然 0 笔；
4. M1 24 h 窗口从部署时刻重新起算；
5. 观察 2 个 cycle 的两阶段探测效果（每边请求 4→1，`stage2_prefetch` 预期回到 7–8 s），并确认 `FetchFailureReason` 在 telemetry 里可见；
6. 拿到新数据后，再决定 M3 阈值（用扩充后的 CEX 覆盖重新估净价差分布）。

**路线 B：部署同时放宽阈值 + 补 leg 产出，立即启动 M3**

需要三项代码/配置改动，且改动会触及 M1 的 handoff 语义，风险更高：

1. 新增 `paper_observe` 级候选：对"净价差 >0、容量 >0、无安全标记"的路径也构建 `legs`，写入独立数据集或 `handoff_tier=PAPER_OBSERVE`；
2. `thresholds` 新增一组 paper 专用覆盖（`min_handoff_net_spread_pct: 0.03`、`min_net_profit_usd: 1.0`、`trial_capital_usd: 500`）；
3. M3 以 `--tiers PAPER_OBSERVE` 启动，报告只用于 drift 校准，不作为盈利证据。

我的判断：**A 优先**。当前 4.55 bps 的上限连手续费都覆盖不了（CEX 双边 taker 已约 10 bps），路线 B 跑出来的"正 expectancy"只可能是噪声或又一批 tokenized stock 假价差，对 M3 门禁没有证明力。真正该做的是先扩大评估面（CEX 覆盖 + stage2 预算），让可观测的错价分布变厚，再谈 30 笔。

---

## 6. 待确认事项（部署前）

| # | 待确认 | 默认建议 |
| --- | --- | --- |
| 1 | 是否按路线 A 部署（加固上线、M3 不启动） | 是 |
| 2 | 是否接受 M1 24 h 窗口从部署时刻重新起算 | 是（跨 regime 数据不可拼接） |
| 3 | 0x 是否维持关闭 | 是（对方已就 quote-only 流量告警） |
| 4 | 是否需要我同时提交这批代码改动（`enable_zerox` 开关 + 5 项测试 + 报告） | 是，单独 commit |

---

## 7. 部署包清单（`b24f0be`）

| 内容 | 提交 | 对应诉求 |
| --- | --- | --- |
| 两阶段 DEX 锚点探测（$500 先行，golden test） | `f2cde27` | 第 4 项 |
| `FetchFailureReason` + 429 遥测 + `union_by_name` schema 演进 | `2a79adf` | 第 5 项 |
| `PaperDriftSimulator` + `paper_trades` Hive 存储 | `daac479` | M3 初稿 |
| paper CLI / M3 exit-gate 报告 / 文档 | `69b00c4` | M3 初稿 |
| review fixes（超时、并发、drift 边界） | `2801943` | M3 初稿 |
| `enable_zerox` 开关 + 限流/穿透修复（工作区未提交） | 待提交 | 第 2 项收尾 |

服务器隔离验证：`/tmp/arb-new` + 现有 venv，**196 passed**（唯一失败为临时目录缺 `.gitignore`）。本地 **197 passed**。
