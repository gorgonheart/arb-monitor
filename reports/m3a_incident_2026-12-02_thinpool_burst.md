# 事件报告：19h 巡检发现薄池假信号爆发 + 记账缺陷（2026-12-02 18:00–19:45）

- 巡检时间：2026-12-02 20:10 CST
- 服务器：43.173.122.28，窗口起点 00:26:22 CST，跨度 **19.68h / 1,114 轮**
- 版本：`74f5419`（未变更），三进程 online 19h，restarts 仍为 2（无新崩溃）

## 1. 结论先行

1. **18:00–19:45 出现一次薄池假信号爆发**：GRAM（307 条）与 MEME（41 条）共 348 条进入 TIER_A/TIER_B，其中 **TIER_A 37 条**（M3 窗口内首次真正触发）。
2. **paper 两档共成交 342 笔，但其中 301 笔是"出场不可行"**，被按 **-100% 本金**记账，产出 −$73,507（trial）/ −$406,232（optimal）的虚假亏损。**这是记账缺陷（P0），不是市场结果**。
3. 只用 21 条可出场样本重算：trial **+$492.88**（17/21 胜，feasible drift −612 bps）、optimal **+$1,268.00**（13/20 胜，−436 bps）。M3 的真实结论需要在这 21/20 条上重算，当前报告口径不可用。
4. 21 条 AI=OPPORTUNITY 仍 **0 条送达**（webhook 三项仍为 null）——这次爆发恰好发生在最需要告警的时候。
5. 爆发已于 19:45 自行停止；20:08 仍能看到 MEME 报价（6 条/30min），但已无 TIER。

## 2. 时间线

| 时间 (CST) | 事件 |
| :--- | :--- |
| 18:02 | GRAM 首条 TIER_B：binance GRAM/USDC → 提币 BSC → pancakeswap TONCOIN→BTCB，净价差 7.0%、利润 $135、@$5000 |
| 18:00–18:40 | TIER_B 每 10 分钟 28–37 条，全部 GRAM，`wallet_status_verified=False` |
| 18:46 | MEME 首条 TIER_A：binance MEME/USDT → uniswap MEME→PEPE → binance PEPE/FDUSD，净价差 **105.4%**、利润 $4,572 |
| 18:40–19:15 | TIER_A 累计 37 条（全部 MEME），每 10 分钟 6–13 条 |
| 18:00–19:45 | paper trial 169 笔 / optimal 173 笔；其中 148 / 153 笔出场回报 `insufficient_dex_liquidity` |
| 19:44 | 最后一条 TIER（GRAM） |
| 19:45 | 最后一笔 paper 成交 |
| 20:08 | MEME 仍有报价包（6 条/30min），无 TIER；GRAM 2 条，无 TIER |

## 3. 两条假信号的成因

### 3.1 GRAM（307 条 TIER_B，占 88%）

出场腿 `pancakeswap TONCOIN->BTCB / AVAX`（BSC）在入场时报价给出 7% 价差，**出场重报价时直接返回 `insufficient_dex_liquidity`**，realized_out=0。

- 映射本身没错：binance `GRAM` 与 DEX `TONCOIN` 在 BSC 是同一合约 `0x76a797a5…d220f`（9 位精度），不存在 VANA 式同名异合约问题。
- 真正问题是 **pancakeswap TONCOIN/AVAX、TONCOIN/BTCB 池深度不足且报价滞后**：入场校验 `min_dex_liquidity_usd=30000` 通过，但 $5000 规模出场就穿池。
- 该路径连续 105 分钟每轮重复触发，说明**入场侧只校验流动性数值、不校验报价稳定性/出场可执行性**（RIVER 薄池问题的放大版）。全窗口 `UNSTABLE_THIN_POOL_QUOTE` 只拦到 12 条。

### 3.2 MEME（41 条，含 37 条 TIER_A）

`binance MEME/USDT` 买入 → `uniswap MEME→PEPE` → `binance PEPE/FDUSD` 卖出，声称净价差 105%。

- 买 5,706,414 MEME（$5,000）在 uniswap 换出 2,820,435,917 PEPE ≈ $9,572，即 uniswap 认为 MEME 价值是 binance 报价的 **2 倍**。
- 该包 `wallet_status_verified=True`、liquidity_score 25/25、稳态度 15.3，**全部质量门通过**，且出场在 paper 里"成交成功"→ 等于伪造 +$450 利润。
- 判定为薄池/陈旧报价（MEME/PEPE 池 30 分钟内价格几乎不动），属假**正**收益，比假亏损更危险。

## 4. P0 记账缺陷（真正让数字失控的原因）

`src/arb_monitor/paper/simulator.py:466`

```python
realized_v_out_usd = current_amount if exit_feasible else 0.0
realized_net_profit_usd = realized_v_out_usd - capital_usd - fixed_cost_usd
```

出场不可行时把出场价值记为 **0**，于是每笔都变成 −100% 本金、drift ≈ −10,500 bps：

| 分档 | 成交 | 不可出场 | 不可出场已记亏损 | 可出场样本 | 可出场盈亏 | 可出场 drift |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| trial | 169 | 148 | −$74,000 | 21 | **+$492.88** | −612 bps |
| optimal | 173 | 153 | −$402,000 | 20 | **+$1,268.00** | −436 bps |

（optimal 可出场样本均本金 $2,300，含 MEME 单笔 −$950 至 +$1,605 的巨幅摆动，同样不可信。）

正确做法应是：标记 `EXIT_INFEASIBLE` 并从 PnL/drift 聚合中剔除（或按入场侧 mark 计回本金），而不是记成归零。

## 5. 其余指标（19h 窗口）

| 指标 | 值 |
| :--- | ---: |
| 轮数 / 跨度 | 1,076 / 19.0h（全量 1,114 / 19.68h） |
| regular p50 / p95 | 32.1s / **76.6s**（门限 120） |
| 错误周期 | 0 / 1,076 |
| 429 / cooldown / call_failed | 327 / 2,477 / 327（187 轮，19.3%） |
| 轮间缺口 >120s | 27 次（全部在 03–04 点，最大 154s） |
| Tier | TIER_A 37 / TIER_B 315 / WATCHLIST 3,712 / QUARANTINED 192 / REJECTED 33,350 |
| AI 判定 | OPPORTUNITY 21 / TRAP 2,816 / SKIPPED 34,769 |
| 告警送达 | **0** |

延迟比 12:00 巡检时反而更好（p95 112.6 → 76.6），说明 kyberswap 429 已非当前主要矛盾。

## 6. 影响与处置建议

### 数据口径

M3 窗口已被污染，建议分段：

- **干净段**：00:26–18:00（仅 4 笔可行成交，+$6.4）
- **污染段**：18:00–19:45（342 笔，其中 301 笔为记账伪值）
- **干净段**：19:45 之后

M3 报告应只统计 `exit_feasible=True` 的样本，并在报告中显式列出不可出场计数。

### 待办

| 优先级 | 动作 | 说明 |
| :--- | :--- | :--- |
| P0 | 修 `simulator.py:466` 的归零记账 | 不可出场不再计入 PnL/drift；否则任何薄池事件都会再次污染样本 |
| P0 | 入场增加出场可行性预检（同规模 exit requote） | 当前 148 笔都是"入场过、出场穿"，预检可拦掉绝大多数 |
| P1 | 对 `pancakeswap:56 TONCOIN/AVAX|BTCB`、`uniswap:1 MEME/PEPE` 加 `UNSTABLE_THIN_POOL_QUOTE` 硬拒绝或 denylist | 直接掐断两条假信号源 |
| P1 | 补 webhook（telegram chat_id / feishu url） | 21 条 OPPORTUNITY 零送达 |
| P2 | 同 canonical 每轮限 1 条进 paper | GRAM 1 小时成交 90 笔，同一路径重复下单 |
| P2 | `ai_verdict=SKIPPED` 的包不应进 paper | 37 条 TIER_A 中 34 条未审计 |

**总体判断**：运行与采集层健康（0 错误周期、p95 达标、无崩溃），但 18:00 的薄池事件暴露了两个真问题——入场不校验出场可行性、出场不可行被记成 −100%。在修掉这两点之前，M3 的 30 笔签收没有意义：样本会被任何一次薄池事件瞬间污染。
