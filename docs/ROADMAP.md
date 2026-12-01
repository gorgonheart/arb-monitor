# arb-monitor — 项目定位、M1 签收基线与后续阶段总规划

> **更新时间**：`2026-12-01`
> **当前基线**：Phase 3 **Milestone 1 已正式签收（PASS 4/4）**，生产节点 `43.173.122.28`（代码 `2b2abc2`），详见 [M1 正式签收报告](../reports/m1_signoff_2026-12-01.md)
> **本文定位**：本项目**唯一权威的活文档路线图（Living Roadmap）**，取代早期设计稿中过时的 M2–M4 门禁口径，统一项目战略定位、缺陷治理、常态功能验证与黑天鹅正式运行的双轨机制，以及后续大平台小币种扩容计划。

---

## 1. 核心战略定位（必读共识）

### 1.1 我们做什么：大规模异常事件雷达，而非日常薄利搬砖
- **目标场景**：捕捉加密市场中偶发、剧烈的**高空间结构性错价事件**（例如历史上的 LUNA/UST 脱锚、跨链桥流动性失衡、局部交易所恐慌挤兑、新上币/充提状态突变造成的跨场所大幅断层），目标净价差空间在 **15%–20% 及以上**。
- **非目标场景**：本项目**不是**高频或常态低空间搬砖机器人，不以在平静市场中长期刷取 10–50 bps 日常价差为盈利模式。
- **为什么正式阈值下“0 合格标的”是正常且健康的**：
  - 在生产阈值（`coarse_spread_pct = 0.15`、`net_spread_pct = 0.20`、`min_handoff_net_spread_pct = 0.15`）下，平静行情连续 24h 甚至数周产出 **0 条 `TIER_A` / `TIER_B`** 属于完全符合预期的**正常稳态（静默值守）**。
  - 系统在日常行情中的核心价值是：**低资源消耗、零误报、不制造告警疲劳**，确保当真正的大级别异常发生时，第一时间的告警和 `ExecutionCandidatePacket` 高度可信、具备立即可执行性。

### 1.2 后续放大方向：向“大平台的小币种”扩容
- **放大原则**：优先扩展**头部大平台（Tier-1 / 主流高流动性交易所）上的中小市值长尾币种**，以及配套的高流动性主流链 DEX 池，而不是去追逐野鸡小所或 `$5k–$10k` 的极薄微池。
- **原因**：
  1. 历史级黑天鹅与剧烈脱锚（如暴跌、挤兑、跨链失衡）发生时，**大平台的小币种**既有足够引发 20%+ 价差的弹性，又具备真实可成交的盘口深度和可验证的充提通道；
  2. 相反，极薄微池（如线上观测到的 `$8.8k` RIVER 池）在平静期只会制造假暴涨暴跌噪声，真正爆发事件时也承接不了 `$500–$5,000` 资金。
- **扩容优先级**：
  1. 现有基线：**Binance**（传统 CEX，报价资产可执行率 `96.85%`）+ **Hyperliquid / Backpack / Aster**（免 Key `HYBRID_DEX`）+ **7 条活跃链**（ETH / SOL / BSC / TRON / Arbitrum / Base / HyperEVM）；
  2. 第一梯队扩容：**OKX** → **Bybit** → **Bitget**（只读 API Key 校验实时充提状态，严守 `(chain_id, contract_address)` 映射，同时打通大所之间的 `CEX_CEX` 与 `CEX_DEX` 多跳路径）；
  3. 第二梯队按需评估：**Gate**（小币覆盖极广，但需配合更严格的流动性/成交额下限与持续偏离过滤，防止垃圾币与假映射污染）。

---

## 2. M1 线上实测基线与关键诊断（2026-12-01）

基于服务器 `43.173.122.28` 连续 **24.99 h / 1,500 轮**纯 Phase B 运行数据（[m1_signoff_2026-12-01.md](../reports/m1_signoff_2026-12-01.md)、[m1_server_25h_signoff.md](../reports/m1_server_25h_signoff.md)、[m3_paper_signoff.md](../reports/m3_paper_signoff.md)）：

### 2.1 已证明的能力（工程与运行时完全过关）
| 维度 | 实测结果 | 意义 |
| :--- | :--- | :--- |
| **M1 工程门禁** | **4/4 全部通过**（span `24.99h`、regular p95 `26.21s` < `120s`、Binance `96.85%` 可执行、错误周期 `0 / 1,500`） | 运行时底座极稳，当前 p95 仅有 SLO 的 **22%**，具备 **3–4 倍横向扩容余量** |
| **资源与稳定性** | monitor RSS `736 MB` / paper `297 MB`，宿主内存 `1.5G/7.7G`，load `0.13`，`error.log` `0 字节`，`unstable restarts = 0` | 具备长期 7×24 无人值守条件 |
| **限流与只读合规** | 25h 内 429 仅 26 次（0 次冷却、0 次熔断）；0x 流量 `0`；全期零写接口/签名调用 | 限流隔离有效，只读硬约束 100% 成立 |
| **Stage 1/2 基础链路** | Wave A 粗探生效（29 次拦截），SNDKB 黑名单零漏出，Parquet `union_by_name` 跨版本读取 0 错误 | 降噪与数据演进机制已验证 |

### 2.2 线上暴露的 7 项遗留缺陷（D1–D7）与未闭环功能
| ID | 级别 | 线上证据与根因 | 对后续阶段的影响 |
| :--- | :--- | :--- | :--- |
| **D1** | P0 | `diagnostics/report.py:270` 以 `max(ts) - hours` 截断窗口，导致 `--hours 24` 数学上恒得 `23.99h < 24h` | 签收命令边界误判 |
| **D2** | **P0** | **`capacity_calc.py:23-25` 要求单档净价差 `>= marginal_capacity_spread_pct (5%)`，高于 Phase A 的 `net_spread_pct (4%)`**；4–5% 区间 `23/23` 条容量归零，进而触发 `scoring.py:156` 将 profit/liquidity/trust 三项配分清零，分数天花板锁死在 30（< `tier_b_min_score=60`） | **这是 Phase A 期间 `TIER_A`/`TIER_B` 从未触发的根因**；不修 D2，任何 ≤5% 的常见价差测试都无法走通升档链路 |
| **D3** | **P0** | 榜首候选 **RIVER**（DEX-DEX 跨链，净价差 14.40%，score **74.67**，距 `TIER_A=75` 仅差 0.33 分）来自 `pancakeswap:8453` 仅 `$8.8k` 的薄池，3 分钟内报价剧烈跳变 `0.9891 → 0.5584 → 0.7891` | `min_dex_liquidity_usd=5000` 过低且跨链 DEX-DEX 缺跨轮稳定性校验；若放宽阈值测试会直接污染样本与漂移统计 |
| **D4** | P1 | **VANA** 在 Binance 恒高于 Uniswap/Aerodrome `8%–14%` 且持续数小时 | 持续性静态偏离通常是同名不同合约或不可跨链互通，非可套利错价；需严格按 `(chain, contract)` 核查并增加持续偏离识别 |
| **D5** | P2 | **aster** 可执行率 `0%`（57 报价 / 0 验证，公有接口无充提开关） | 不影响 M1，但在扩容与 paper 统计中需明确隔离未验证腿，禁止误升 `TIER_A` |
| **D6** | P2 | `collector_error_count` 未包含 `collector_call_failed`（429 等不计入） | 需在遥测报告中同时突出限流/调用失败率，避免单看"零错误"产生盲区 |
| **D7** | P2 | `packet_json` 中 `capacity: null`，只保存标量 `optimal_capital_usd` / `max_viable_capital_usd` | 无法事后复算 `$100–$5,000` 容量衰减曲线，阻碍大事件资金放大评估与 D2 量化调参 |

### 2.3 尚未在线上实测闭环的功能清单
1. **`TIER_A_TRIAL_EXEC` 与 `TIER_B_AI_AUDIT_FIRST` 真实升档链路**（因 D2 冲突，全期 `sum(tier_a)=0`、`sum(tier_b)=0`）；
2. **`AIAnalyst` 实网调用与 Webhook 告警卡片推送**（LLM / Tavily / Telegram / Feishu Key 尚未在线上 `.env` 启用，`ai_calls_count = 0`）；
3. **`PaperDriftSimulator` 的 `optimal` 档（最高 `$5,000`）模拟**（目前仅跑过 `--capital-mode trial`）；
4. **极端负漂移归因与风控校准**（Phase A 24 笔 paper 中 21 笔盈利、胜率 `87.5%`、中位漂移 `-1.37 bps`，但 **3 笔 ACT** 出现 `-775 ~ -788 bps` 漂移合计亏损约 `-$92`，拖累整体为负——必须查清此类在途暴跌/滑点突变的成因并用规则护栏兜底）。

---

## 3. 双轨设计：常态测试验证功能 vs. 正式高空间异常值守

为了彻底解决“**生产 20% 阈值天然无日常样本**”与“**上线前必须用真实行情充分测试功能并得出量化结论**”之间的结构性矛盾，后续全流程采用**双配置档 + 数据目录隔离**的双轨机制：

### 3.1 两个运行档位的职责与参数对照

| 维度 | 档位 A：常态功能验证档（`validation`） | 档位 B：正式黑天鹅值守档（`production`） |
| :--- | :--- | :--- |
| **核心目的** | 利用市场中**常见的小空间价差（1%–4%）**，在限时窗口内完整跑通升档、AI 尽调、告警、`trial`/`optimal` 双档 paper 漂移测试，并输出量化结论 | **7×24 静默值守**，专门等待 LUNA 级别等高空间异常事件（≥15%–20%），零告警疲劳、高可信度触发 |
| **数据目录** | 独立目录 `data/validation/`（绝不污染生产数据） | 生产目录 `data/` |
| **`coarse_spread_pct` / `multihop_coarse`** | `0.015` (1.5%) / `0.010` (1.0%) | `0.15` (15%) / `0.12` (12%) |
| **`min_handoff_net_spread_pct`（TIER_B 底线）** | `0.010` (1.0%) | `0.15` (15%) |
| **`net_spread_pct`（TIER_A 底线）** | `0.020` (2.0%) | `0.20` (20%) |
| **`marginal_capacity_spread_pct`（容量底线，D2 修复）** | **`0.005` (0.5%)** *(强制 `<= min_handoff_net_spread_pct`)* | **`0.05` (5.0%)** *(保证大事件可扩至 `$5,000+`)* |
| **`min_projected_arrival_spread_pct`** | `0.003` (0.3%) | `0.05` (5.0%) |
| **`min_net_profit_usd` / `tier_a_min_profit_usd`** | `$2.0` / `$5.0`（适配 `$500` trial 与 `$5,000` optimal） | `$25.0` / `$35.0`（高空间单笔收益门槛） |
| **`min_dex_liquidity_usd`（D3 修复）** | **`$30,000–$50,000`**（硬拦截 `$8.8k` 薄池脏报价） | **`$30,000–$50,000`**（大事件时同样拒绝极薄微池） |
| **`arb-paper` 订阅与资金模式** | `--tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST`（验证升档闭环），**并行或分批覆盖 `trial` 与 `optimal` 双模式** | 仅订阅 `TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST`（平静期 0 笔属正常，异常爆发时自动捕获） |
| **AI & Webhook** | 开启实网调用（加前缀 `[VALIDATION]` 与低预算限额，验证卡片格式、尽调质量与冷却机制） | 开启正式告警（仅高优先级 `TIER_A`/`TIER_B` 与 `ops.health` 运维故障告警） |

> **关键不变量（D2 护栏）**：在 `ThresholdsConfig` 中加入强制校验器：
> `marginal_capacity_spread_pct <= min_handoff_net_spread_pct <= net_spread_pct`
> 从代码层面杜绝“触发门槛低于容量边际门槛导致容量清零、分数封顶 30”的自相矛盾。

### 3.2 当前阶段如何用“常见套利机会”测试功能并得出可靠结论

常态小价差不是为了证明“刷 1% 价差能赚钱”，而是作为**全链路风洞测试源**，用于产出以下 **5 项可外推到正式高空间运行的核心结论**：

1. **结论 1 — 端到端链路与分层正确性（Functional Closure）**
   - 在 D2/D3/D4 修复后，用 1%–3% 的常见价差实际触发 `WATCHLIST → TIER_B_AI_AUDIT_FIRST → TIER_A_TRIAL_EXEC`，验证：
     - `scoring.py` 五维评分不再因容量归零而封顶；
     - `AnomalyFSM` 去重、冷却（30m）与价差跳变重触发（`>= 10%`）按预期工作；
     - `AIAnalyst`（LLM + Tavily）能在 20s 超时内返回合法 `AIDiligenceResult`，且能识别假机会/停充提公告；
     - Telegram/Feishu Webhook 正确送达含多跳路径、风险标签与核查清单的卡片。
2. **结论 2 — 按路由分层的在途漂移包络（Empirical Drift Envelope）**
   - 收集 **≥ 30–50 笔** 覆盖多路由类型（`CEX_CEX`、`CEX_DEX`、`DEX_CEX`、`DEX_DEX_CROSSCHAIN`、`MULTI_HOP`）以及 **`trial` / `optimal` 双资金档** 的真实 `t0 → transit → t_exit` 模拟交易。
   - **如何将小价差结论外推到 20% 黑天鹅运行**：
     - 重点统计各路由的 **`median_drift_bps`、`p10_drift_bps`（尾部恶化分位）、`exit_quote_rtt_ms` 和 `exit_feasible` 率**；
     - 例如：若实测显示 `CEX_DEX` / `MULTI_HOP` 在正常行情中的 `|p10_drift_bps|` 在 `200–600 bps`（2%–6%），退出可执行率 `>= 95%`，则证明：**即使在较差执行尾部，20%（2,000 bps）生产安全垫仍留有 > 1,400 bps 的充足缓冲**；反之，若某类路由（如跨链桥）在途退出失败率高或尾部滑点失控，则应直接收紧其 `max_wait_s`、提高 `min_projected_arrival_spread_pct` 或降权。
3. **结论 3 — 极端负漂移（如 ACT -780 bps）的成因与护栏有效性**
   - 复盘 Phase A 中 3 笔 ACT 的剧烈负漂移：区分是**入场/出场盘口流动性突撤**、**跨场所延迟过长导致错价已收口**，还是**单边暴跌（接飞刀）**；据此校准 `leg_slippage_guard_bps`、双边 15m 成交额门槛（`LOW_SELL_TURNOVER`）和衰减斜率惩罚系数。
4. **结论 4 — 脏数据与假映射的实网拦截率（Anti-Noise Proof）**
   - 在低阈值（1%–2%）下，所有薄池脏报价（RIVER 类）和同名不同合约（VANA 类）都会被放大暴露。验证 D3（薄池下限 + 跨轮稳定性过滤）与 D4（严格 `(chain, contract)` 核查 + 持续静态偏离标记）能做到 **0 条假信号混入 `TIER_A`/`TIER_B` 及 paper 统计**。
5. **结论 5 — `optimal`（最高 `$5,000`）容量曲线准确性**
   - 配合 D7 将完整阶梯曲线落盘，验证 `$100 → $250 → $500 → $1,000 → $2,500 → $5,000` 的预测滑点与 `optimal` 模式真实出场复询结果的一致性，确认大额档位下不会高估可承载资金。

### 3.3 如何确保正式运行时高质量支持“高空间异常套利（LUNA 级事件）”

由于常态测试无法替代极端黑天鹅行情的剧烈波动特性，正式生产档上线前必须补齐 **4 项高空间异常专项能力**：

1. **黑天鹅确定性回放与压测套件（Black-Swan Replay Suite，M3-B）**：
   - 使用录制/合成的极端行情 fixture（在生产 20% 配置下零网络运行），逐一验证 5 类典型黑天鹅场景：
     - **场景 S1（真实可执行暴利断层）**：大所小币突发 25%–60% CEX↔DEX 或 CEX↔CEX 错价、充提正常、双边放量 → 必须在 `min_duration_minutes = 2` 内快速晋升 `TIER_A`/`TIER_B` 并触发告警；
     - **场景 S2（LUNA 式死亡螺旋 / 单边暴跌接飞刀）**：价差看似 35%，但 10 分钟衰减斜率急剧恶化或单边持续砸盘 → `projected_arrival_spread_pct`（到达预测价差）与 `LATENCY_DECAY_RISK` 必须拦截自动升档，交由 `TIER_B` 人工+AI 审慎复核；
     - **场景 S3（突发暂停充提 / 假币增发 / 合约锁死）**：危机中项目方或交易所暂停转账（`withdraw_ok=False` / `TRANSFER_PAUSABLE` / `MINTABLE`）→ Stage 1/2 硬拒绝或降级，绝不误判为可执行 `TIER_A`；
     - **场景 S4（跨链桥拥堵超时）**：恐慌期链上拥堵导致桥预估 > 600s 或总路径 > 900s → 延迟硬门禁精准拦截；
     - **场景 S5（拆分/代币化股票假断层）**：如 SNDKB 8× 单位错配 → `QUARANTINED` 隔离不污染告警。
2. **高空间下的资金容量与大额探测弹性**：
   - 保留 `marginal_capacity_spread_pct = 0.05`（5%），使得当出现 30%–80% 超级错价时，即使大额吃单滑点吃掉 10%–20%，只要边际净价差仍 ≥ 5%，容量计算仍能准确给出 `$2,500–$5,000`（以及未来按需可扩展至 `$10,000` 锚点）的真实最大利润档。
   - 落实 **D7**（`packet_json` 完整保存阶梯模拟明细），让人工/下游执行端在收到黑天鹅告警时，一眼看清 `$100 / $500 / $1,000 / $2,500 / $5,000` 每一档的净价差、滑点与预计利润。
3. **极端行情下的告警防抖与快速升级**：
   - `AnomalyFSM` 已支持 `spread_jump_threshold = 0.10`（冷却期内价差再扩大 ≥ 10% 立即重新唤醒 AI 与告警），适合黑天鹅错价从 20% 迅速撕裂到 40%–60% 的演进过程。
   - 对真实 `TIER_A`/`TIER_B` 强制附上 `AIAnalyst` 实时联网检索结果（交易所维护/下架公告、项目方 X/安全告警）和 `verification_checklist_for_human`。
4. **充提状态高频保鲜**：
   - 现有 `wallet_refresh_s = 300s`（5 分钟）；当高空间候选进入 Stage 2/3 时，后续可增加针对触发标的所在交易所的**按需即时充提状态复检**（防止交易所刚刚关闭充提的 0–5 分钟时间窗内产生假 `TIER_A`）。

---

## 4. 后续各阶段详细路线图与验收门禁

```text
[已完成] M1 工程签收 (2026-12-01, 43.173.122.28, 25h PASS 4/4)
    │
    ▼
[阶段 1 / M2.5] P0/P1 缺陷清零与双轨基础建设（D1–D7 修复 + AI/Webhook 接入 + 双配置模板）
    │
    ▼
[阶段 2 / M3-A] 常态小价差功能与漂移验证冲刺（24–72h 隔离窗口，跑通 TIER_A/B + AI + 双档 Paper）
    │
    ▼
[阶段 3 / M3-B & M2 闭环] 黑天鹅回放压测 + 切回 20% 生产静默值守 + 7 天无人值守运维签收
    │
    ▼
[阶段 4 / M3.5] 大平台小币种扩容（Wave 1: OKX → Wave 2: Bybit / Bitget → 按需评估 Gate + 长尾映射强化）
    │
    ▼
[阶段 5 / M4] 独立执行仓 / 隔离凭证域（AI + 人工复核 + $100 试单闭环 → 高空间事件分级执行）
```

### 阶段 1（M2.5）：P0/P1 缺陷清零与双轨能力就绪（当前立即执行）
- **目标**：消除 `reports/m1_signoff_2026-12-01.md` 暴露的结构性缺陷，为常态功能测试与正式高空间运行铺平道路。
- **交付项**：
  1. **D1 修复**：`diagnostics/report.py` 修正窗口 span 判定（避免 `--hours 24` 恒得 `23.99h` 的截断边界错误），同时文档统一标准签收命令。
  2. **D2 修复**：在 `ThresholdsConfig` 增加跨字段一致性校验（`marginal_capacity_spread_pct <= min_handoff_net_spread_pct <= net_spread_pct`），并确保验证档可配置低至 `0.005`（0.5%）而不影响生产档 `0.05`（5%）。
  3. **D3 修复**：提高 DEX 最小流动性门槛（默认/生产 `$30,000–$50,000`，按需可配）+ 在 Stage 1/2 增加**同池跨轮价格稳定性护栏**（拦截如 RIVER 3 分钟内 `0.99 → 0.56 → 0.79` 的薄池闪崩脏报价，尤其覆盖无 CEX 参考腿的 `DEX_DEX_CROSSCHAIN` 路径）。
  4. **D4 修复**：核查线上 VANA 等持续性 `8%–14%` 偏离的 `(chain_id, contract_address)` 映射真伪；增加**持续性静态偏离告警/隔离标记**（如连续 >60 分钟维持高价差且衰减斜率近零、卖侧无真实放量时，打标禁止误升 `TIER_A`）。
  5. **D5/D6/D7 补齐**：
     - D5：`aster` 未验证腿明确维持 `wallet_status_verified=False` 并在报表显式标注；
     - D6：遥测与报告清晰区分 `collector_error_count`（硬故障）与 `collector_call_failed / 429`（瞬态限流/调用失败）；
     - D7：`ExecutionCandidatePacket` 的 `packet_json` 持久化完整 `capacity.simulations` 阶梯明细，支持事后复算容量曲线。
  6. **双配置模板 & AI/Webhook 就绪**：
     - 提供清晰的 `validation` / `production` 配置规范与隔离 `data_dir`；
     - 在服务器 `.env` 安全配置只读 LLM / Tavily / Telegram（或 Feishu）凭证（严格遵守零交易权限与零日志泄漏）。
- **退出门禁**：全量 pytest 0 失败；离线 preflight & dry-run 通过；D1–D7 均有针对性回归单元测试覆盖。

---

### 阶段 2（M3-A）：常态小价差功能与漂移验证冲刺（24–72h 隔离窗口）
- **目标**：利用常见 1%–4% 价差，在**独立数据目录 `data/validation/`** 内完成所有未闭环功能的实网测试，产出可外推至生产档的量化结论。
- **运行方式**：
  - 使用 `validation` 配置档启动短期验证窗口（24–72h，绝不覆盖生产 20% 数据目录）；
  - `arb-paper` 订阅 `TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST`，分别或并行运行 `--capital-mode trial`（`$500`）与 `--capital-mode optimal`（最高 `$5,000`）。
- **修订后的 M3-A 退出门禁（替代旧版“生产阈值下 30 笔正期望”死锁口径）**：
  1. **全链路功能触发闭环**：线上实测产出 `TIER_B_AI_AUDIT_FIRST >= 1` 与 `TIER_A_TRIAL_EXEC >= 1`；`AIAnalyst` 实网调用 `>= 1` 次且返回合法结构化结论；Webhook 卡片实网送达 `>= 1` 次；
  2. **漂移样本覆盖度**：累计完成 **≥ 30 笔**（推荐 50 笔）真实 `t0 → transit → t_exit` paper 交易，覆盖 **≥ 3 种路由类型**（含 `MULTI_HOP`）且同时包含 `trial` 与 `optimal` 资金模式；
  3. **退出可执行率与数据纯净度**：`exit_feasible >= 95%`；人工抽检 Top 样本确认 **0 笔**来自 D3 薄池脏报价或 D4 错配映射；
  4. **漂移包络量化结论**：产出正式《M3-A 漂移与滑点校准报告》，按路由分层给出 `p10 / p50 / mean / p90` 漂移与 `exit_quote_rtt_ms`，完成对 ACT 类极端负漂移的归因与参数固化，并量化证明**各主力路由的实测尾部漂移远小于生产档 15%–20% 净价差安全垫**（同时记录干净非陷阱样本的胜率与期望值）。

---

### 阶段 3（M3-B & M2 闭环）：黑天鹅回放压测 + 7×24 生产值守签收
- **目标**：验证系统在真正高空间异常事件中的表现，随后切回 20% 生产静默值守并完成 M2 7 天无人值守运维闭环。
- **交付项**：
  1. **M3-B 黑天鹅回放套件**：落地 S1–S5 极端事件离线回放测试集（含 LUNA 式急速衰减、真实 25%–60% 断层、暂停充提陷阱、跨链桥拥堵超时、拆分假价差），在**正式 20% 生产配置**下 100% 通过断言；
  2. **切回生产档**：服务器切回 `production`（20%）配置，`data_dir=data`，`arb-paper` 仅订阅 `TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST`，`pm2 save` 固化；
  3. **M2 生产运维闭环**：
     - 开启每日定时 `arb_monitor.storage.compaction`（合并历史 `dt=` 分区，不碰当日活跃分区），确保磁盘与 DuckDB 查询时间有界；
     - 验证 `ops.health` 告警在采集器断档/熔断 `< 5 分钟`内触达通知渠道；
     - 连续 **7 天**无人值守稳定运行（允许 0 笔 `TIER_A`/`TIER_B` 交易，重点验收工程稳定性、资源有界增长、告警通道活性）。
- **退出门禁**：M3-B 全部黑天鹅场景通过；7 天生产值守 `error_cycle_ratio <= 2%`、内存/磁盘有界、每日 compaction 正常、健康告警链路验活。

---

### 阶段 4（M3.5）：大平台小币种扩容（扩大高空间事件捕获面）
- **目标**：在不破坏 120s 周期 SLO 和数据纯净度的前提下，大幅提升大平台中小市值币种的跨场所覆盖密度，使真正发生黑天鹅事件时“**看得见、算得准、能转账**”。
- **分波次推进（每波次先 24h 影子验收再开下一波）**：
  1. **Wave 1 — 激活 OKX（大所双核）**：
     - 启用 `okx`（配置只读 API Key + Passphrase + 代理自动探测），验证 `fetch_currencies` 实时充提覆盖率；
     - 解锁 **Binance ↔ OKX** 及 **OKX ↔ 7 条链 DEX** 路径，重点观测大所小币 `CEX_CEX` 覆盖增量与周期 p95（目标 `< 50s`）。
  2. **Wave 2 — 接入 Bybit & Bitget（大所小币主力覆盖）**：
     - 新增 `bybit`、`bitget` 传统 CEX 配置与只读钱包验证；
     - 强化 Stage 0 映射构建器：针对大所新上小币与中小市值币种，优先以交易所官方 `fetch_currencies()` 合约地址 + CoinGecko / LI.FI 三重交叉核验，严禁回退到纯 ticker 名称匹配；
     - 适当提升 `max_stage2_candidates_per_cycle`（例如 `40 → 60–80`），结合 Wave A 两阶段粗探与流动性加权防饥饿排序，防止大所小币被头部高噪音池挤出评估预算。
  3. **Wave 3 — 按需评估 Gate & 充提实时复核**：
     - 若需进一步覆盖更早期小币，按需评估开启 `gate`（必须配合更高成交额下限与持续偏离拦截）；
     - 为进入 Stage 2/3 的高空间（`>= 15%`）候选增加**触发时即时单币充提状态复核**，缩短 5 分钟钱包状态缓存带来的极端行情盲区。
- **退出门禁（每波次）**：新增大所报价可执行率可验证、0 假映射污染、regular 周期 p95 `< 90s`（留足 120s 门限余量）、429/冷却率受控。

---

### 阶段 5（M4）：独立执行仓与分级小额实盘（独立仓库 / 隔离凭证域）
- **核心边界**：**`E:/arbitrage`（`arb-monitor`）永远保持严格只读**。任何写接口、私钥、提币白名单、下单执行均在**独立仓库与独立凭证域**中实现，仅消费本系统输出的标准化 `ExecutionCandidatePacket`（`GET /api/v1/candidates/top` 或 `latest_candidates.json`）。
- **贴合黑天鹅定位的执行模式**：
  - 鉴于 ≥15%–20% 异常事件罕见且高风险，M4 第一阶段推荐采用 **“自动准备 + AI 尽调 + 人工一键确认（Human-in-the-Loop）+ 自动原子化执行”** 混合模式；
  - 严格隔离热钱包与子账户、提币地址白名单、硬风控上限（试单 `$100` 起步，单笔上限、同时在途 `<= 1`、日亏熔断 `$50`）、交易前 `eth_call` / `simulateTransaction` 仿真与 Flashbots / Jito MEV 防护；
  - 执行后的实际到账耗时与成交滑点回流校准 `config/chain_registry.yaml`。
- **退出门禁**：完成 `>= 2` 种路由类型（含 `>= 1` 条 3–4 跳多跳路径）的 `$100` 端到端闭环实盘，零卡单/零资金滞留，盈亏与滑点对账审计完毕后，方可讨论按容量曲线分级放大至 `$500–$5,000`。

---

## 5. 项目文档地图（权威索引）

| 文档类别 | 文件路径 | 状态与用途 |
| :--- | :--- | :--- |
| **总入口** | [README.md](../README.md) | 架构概览、当前里程碑状态、环境/运行/诊断 CLI 手册 |
| **当前主路线图（权威）** | [docs/ROADMAP.md](ROADMAP.md) | 本文：黑天鹅定位、M1 线上基线、双轨验证策略、M2.5–M4 阶段规划 |
| **最新执行计划（下一轮）** | [docs/superpowers/plans/2026-12-01-arb-monitor-post-m1-hardening-and-dual-track-validation.md](superpowers/plans/2026-12-01-arb-monitor-post-m1-hardening-and-dual-track-validation.md) | 阶段 1–3（D1–D7 修复、双轨配置、M3-A 验证、M3-B 黑天鹅回放、Wave 1 扩容）的具体工程任务清单 |
| **最新正式签收报告** | [reports/m1_signoff_2026-12-01.md](../reports/m1_signoff_2026-12-01.md) | M1 正式签收结论（PASS 4/4）、M3 现状诊断与 D1–D7 缺陷清单 |
| **线上明细报告** | [m1_server_25h_signoff.md](../reports/m1_server_25h_signoff.md) · [m3_paper_signoff.md](../reports/m3_paper_signoff.md) · [phase_a_verification_2026-11-30.md](../reports/phase_a_verification_2026-11-30.md) | M1 25h 自动诊断报告、M3 168h 漂移报告、Phase A 4% 冒烟报告 |
| **历史设计基线（存档）** | [docs/SPEC.md](SPEC.md) · [docs/superpowers/specs/](superpowers/specs/) | Phase 1–3 M1 演进过程设计规范，保留作架构溯源 |
