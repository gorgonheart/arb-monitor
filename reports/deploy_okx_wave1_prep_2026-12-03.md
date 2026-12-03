# 部署验收与 OKX Wave 1 前置检查 — 43.173.122.28

- 日期：2026-12-03
- 目标：把 `main` 最新提交 **`9b088cf`**（M3-B：S1–S9 黑天鹅签收 CLI + OKX Wave 1 网络/合约/费率适配）部署到 `ubuntu@43.173.122.28:~/apps/arb-monitor` 并做上线前预检
- 结论：**代码部署通过（244 tests + S1–S9 9/9）；OKX 24h 窗口未开启** —— 两个阻塞项：① OKX 只读凭据缺失；② regular cycle p95 仍高于 90s 门禁

## 1. 部署做了什么

| 步骤 | 结果 |
| --- | --- |
| 代码包 | `git archive HEAD`（`9b088cf`，544 KB，仅跟踪文件） |
| 服务器备份 | `~/backups/arb-monitor-code-20261203-125611.tar.gz`（1.8 MB，含 src/tests/docs/config/run.sh） |
| 同步范围 | `src/`、`tests/`、`docs/`（`--delete`）、`pyproject.toml`、`README.md`、`config/profiles/`、`config/settings.example.yaml` |
| 未触碰 | 线上 `config/settings.yaml`、`config/settings.validation.yaml`、`config/chain_registry.yaml`、`.env`、`data/`（411 MB） |
| 运行时 | `.venv` Python 3.11.18 / ccxt 4.5.53（未改），依赖无新增 |
| 全量测试 | **244 passed in 78.28s** |
| 黑天鹅自检 | `python -m arb_monitor.diagnostics.black_swan --json` → **9/9 PASS**（S1–S9，exit 0） |
| 配置文件兼容 | `paper run` 的 `--capital-mode/--tiers/--handoff-file/--data-dir/--min-repeat-interval-s` 全部仍在，pm2 原参数无需改动 |

## 2. 第 1 步（OKX 凭据）：未完成 —— 且 `ARB_MONITOR__CEXS__OKX__*` 写法会炸

计划中的变量名 `ARB_MONITOR__CEXS__OKX__API_KEY / API_SECRET / PASSWORD` **不可用**。实测（服务器 venv）：

```
env ARB_MONITOR__CEXS__OKX__API_KEY=AAAA ... -> ValidationError: cexs
    Input should be a valid list [type=list_type, input_value={'okx': {...}}, input_type=dict]
```

原因：`cexs` 是 list，pydantic-settings 把 `ARB_MONITOR__CEXS__OKX__*` 解析成嵌套 dict，`AppSettings(**raw)` 直接校验失败；而 `.env` 由 `runtime.load_env_file()` 写进 `os.environ`，因此**这三行一旦进 `.env`，三个进程启动即崩**。

正确变量名（`hydrate_cex_credentials_from_env()` 写死在 `config.py:405`，与现有 Binance 一致）：

```
ARB_MONITOR_CEX_OKX_API_KEY=...
ARB_MONITOR_CEX_OKX_API_SECRET=...
ARB_MONITOR_CEX_OKX_PASSWORD=...
```

实测单下划线形式三个字段均可命中（`key/secret/password set: True`）。

无凭据时预检实况（`--config config/settings.validation.yaml --required-venues binance,okx`）：

| Venue | Enabled | Key | Proxy | Live verified | Status |
| --- | --- | --- | --- | --- | --- |
| binance | yes | set | proxy 7897 | 839 | ok |
| okx | yes | - | direct | **0** | ok + `fetch_currencies returned empty/unsupported` |
| hyperliquid / aster / backpack | yes | n/a | direct | 202 / 13 / 6504 | ok |

OKX 的 `/api/v5/asset/currencies` 是私有接口，无 key 必然为空 → `--strict` 必挂在 `_venue_strict_ok()` 的 `live_currencies_verified > 0`。

## 3. 第 1 步的配置改动（已应用，但为验收暂时回退）

- `config/settings.validation.yaml`：`okx.enabled` 已从 `false` 改为 `true`、`proxies.routes.okx: "auto"` 已补（备份 `settings.validation.yaml.bak-pre-okx`）
- **随后又改回 `okx.enabled: false`**：没有凭据时开 OKX 会让每轮空跑私有接口、污染这轮验收口径。等凭据到位一行即可翻回。
- `config/profiles/validation.example.yaml`（模板）随代码同步，已含 `okx.enabled: true`，生产模板仍 `false`，符合 Ruling #1。

## 4. 第 3 步（重启）：已执行

`13:52` 与 `14:00`（调参）两次 `pm2 restart`，三个进程现均 online 跑新代码，`pm2 save` 已执行；`arb-monitor` / `arb-paper`（生产档）保持 stopped。

| 指标（14:00 起 13 轮） | 值 |
| --- | --- |
| 错误周期 / collector_error | 0 / 0 |
| 429 累计 | 4 |
| regular p50 / p95 / max | 72.8 s / 157.6 s / 178.2 s |
| discovery max | 92.4 s |
| wallet 验证率 | binance 0.9701（616/635）、backpack 1.0、hyperliquid 1.0、**aster 0.0（0/57）** |
| tier 分布（4h 窗） | WATCHLIST 1163 / REJECTED 3988 / QUARANTINED 2，**无 TIER_A** |

## 5. 阻塞项：regular p95 高于 90s 门禁

近 4h 官方窗口（`diagnostics.report --data-dir data/validation --hours 4 --max-regular-p95-s 90`）：

```
total_cycles 216 | regular p50 30.06s | p95 102.40s | error_cycles 0
429 20 | cooldown 2156 | rate_limited_cycles 18 (8.3%) | edge_cache_hit 0.8015
exit_gate: passed=False (span 4h<24h, p95 102.40>=90)
```

阶段拆解（近 60 轮日志）：`stage2_prefetch` p50 57.3s / p95 117.6s 是主因，`graph_s` p95 14.1s 但出现 81.1s 尖峰，`stage1_s` p95 32.8s（白名单刷新）。

已做的可回滚调参：`thresholds.max_stage2_candidates_per_cycle` **40 → 24**（仅验证档）。效果：regular p50 125s → **72.8s**，但 p95 仍 140–157s，主要由偶发尖峰决定。

根因（日志证据）：

1. **LI.FI 限速 × 每边 4 档锚点**：`provider_rate_limits.lifi: 2.0`，而每条 DEX 边要 3 档 `quote_anchor_sizes_usd` + `max_ladder×1.05` 共 4 次报价；24 候选 × 多条边 ≈ 百次调用 ÷ 2 rps ≈ 50–70s。
2. **kyberswap:eip155:1 IP 级封禁未清除**：近 2h `collector_circuit_open` **2268 次**全部落在该分区，`cooldown_s` 从 30s 升到 240s；429 来源分布：`lifi:bridge` 82、`kyberswap:eip155:56` 24、`kyberswap:eip155:1` 21。
3. `graph_s` 尖峰（81.1s）+ 周期内约 50s 未被 6 个 stage 计时覆盖的工作（`cycle_duration_s` 与 stage 加总存在缺口），导致尾部长。

可选杠杆（按风险从低到高）：

- `aggregators.enable_kyberswap: false`：该分区已被封，关掉只减少无效重试，不影响 LI.FI 覆盖以太坊
- `quote_anchor_sizes_usd` 由 3 档减到 2 档：LI.FI 调用量降约 25–33%，代价是阶梯分辨率变粗
- 候选上限继续降到 12–16：最直接，但会牺牲机会覆盖
- `provider_rate_limits.lifi` 2.0 → 3.0：能快 30%，但有再次触发 IP 封禁的历史风险，不建议在 24h 窗口前动

## 6. 剩余待办（按顺序）

```bash
# 1) 服务器 .env 追加（单下划线！）
ARB_MONITOR_CEX_OKX_API_KEY=...
ARB_MONITOR_CEX_OKX_API_SECRET=...
ARB_MONITOR_CEX_OKX_PASSWORD=...
chmod 600 .env

# 2) 翻回 OKX 开关
#    config/settings.validation.yaml: okx.enabled: false -> true

# 3) 严格预检（必须 exit 0 且 okx live verified > 0）
.venv/bin/python -m arb_monitor.diagnostics.preflight \
  --config config/settings.validation.yaml --required-venues binance,okx --strict

# 4) 重启并开 24h 窗口（p95 需先压到 90s 以下，否则窗口必挂）
pm2 restart arb-monitor-validation arb-paper-trial arb-paper-optimal --update-env && pm2 save

# 5) 24h 后签收
.venv/bin/python -m arb_monitor.diagnostics.report \
  --data-dir data/validation --hours 25 --max-regular-p95-s 90
```

附加观察：`diagnostics.preflight` 的 `webhook_ready` 只判 Telegram/Feishu，未把新增的 `webhook.wecom_webhook_url` 算进去，因此显示 `webhook_ready=False`；实测 `.env` 的 `ARB_MONITOR__WEBHOOK__WECOM_WEBHOOK_URL` 在验证档已生效（`wecom set: True`），告警链路正常。建议后续修这个判定口径。

---

## 7. 18:15 复查（cap=24 稳定运行 4.3h 后）

`arb-monitor-validation` up 255min，0 重启，error log 自 14:00 起未再追加。

| 指标（`--hours 4.3`，237 轮） | 值 | 判定 |
| --- | --- | --- |
| regular p50 / p95 | 45.34 s / **83.91 s** | **p95 达标（<90s）** |
| discovery max | 99.42 s | — |
| 错误周期 / call_failed 周期 | 0 / 1 | 达标 |
| 429 / cooldown | 23 / 481 | 较调参前 2156 大幅下降 |
| edge cache 命中 | 79.4% | — |
| tier | TIER_B 52 / WATCHLIST 507 / QUARANTINED 63 / REJECTED 5098 | 无 TIER_A |
| wallet 验证率 | binance 0.9701、backpack 1.0、hyperliquid 1.0、**aster 0.0 (0/57)** | aster 缺口仍在 |
| exit_gate | `regular_cycle_p95_ok=True`，唯一未过项 = span 4.3h < 24h | 只差时长 |

`max_stage2_candidates_per_cycle` 40→24 的调参有效：p50 从 125s 降到 45s，p95 从 102–157s 降到 83.9s。OKX 仍未启用（`.env` 无 OKX 键、`okx.enabled: false`），24h 窗口未起。

## 8. 新发现（P0）：paper 多跳成交 10× 单位错配，虚增 $4.7k

`paper_trial` 4.3h 内 3 笔成交，名义上 3/3 全胜、累计 +$4,773.38。拆开看：

| 时间 | 路线 | 标的 | 预测 | 实际 | drift | 判定 |
| --- | --- | --- | --- | --- | --- | --- |
| 16:13:30 | MULTI_HOP | STRCX | 4.20% / +$21.00 | **946.4% / +$4,732.15** | **94,223 bps** | **异常** |
| 16:33:46 | DEX_CEX | GRAM | 2.98% / +$14.91 | 0.032% / +$16.04 | 22.6 bps | 正常 |
| 18:11:43 | DEX_CEX | GRAM | 5.67% / +$28.36 | 0.050% / +$25.20 | −63.3 bps | 正常 |

异常腿（第 3 腿，`raydium`，`STRCX->SOL`，`EXIT_REQUOTED`）：

```
in_amount            = 4.820208494587868 STRCX
predicted_out_amount = 7.815351620298752 SOL
realized_out_amount  = 78.016103331 SOL     <- 恰好 10× 预测值
```

随后第 4/5 腿把 78.016 SOL 一路带到 Binance `SOL/FDUSD` 卖出得 $5,235.91（预测 $524.76），于是记账产生 +$4,732 幻影利润。**10 倍整数比指向 decimals 解析差 1 位**：出场路径 `_requote_exit_leg()` 用 `_resolve_token_decimals()` 从 mapping 取精度，而入场/Stage2 用的是报价阶梯自带精度；STRCX（Solana 上的代币化股票）在 mapping 里的 decimals 与池子实际不一致。

结论与建议：

1. **这轮回测的 paper 收益不可用于签收**：3 笔里有 1 笔量级错误，且它独占 PnL 的 99%。
2. 加一道硬守卫（约 10 行）：出场重报价后若 `realized_out / predicted_out` 偏离 ±5% 以外，判 `EXIT_UNIT_MISMATCH` 并置 `exit_feasible=False`，不记账；同类 10× / 1000× 幻影可在源头拦住。
3. 顺带核对 STRCX（及同类代币化股票）在 `asset_mapping` 与 Solana 池子的 decimals 一致性；`_resolve_token_decimals()` 建议回落到报价阶梯返回的精度而不是 mapping。
4. `optimal` 档 4.3h 内 `downsized_trades=0`，$5k 薄池降档路径仍未被真实样本触发，属"未验证"。
5. `decision_funnel`：ADMITTED 3 / REJECTED_AI_VERDICT 141 / DEDUP 2 / COOLDOWN 11 / EXIT_PRECHECK 3；`paper_idle_heartbeat` 每 30min 正常（trial/optimal 各 7 次），`total_trades` 从 0 → 2–3，候选供给已回暖。

---

## 9. 20:20–21:00 OKX 凭据落地与 24h 窗口开启

### 9.1 变量名修复

用户写入本地 `.env` 时 `_API_SECRET` / `_PASSWORD` 两行漏了前缀，变量名成了字面量 `_API_SECRET`。已修正为 `ARB_MONITOR_CEX_OKX_API_KEY / _API_SECRET / _PASSWORD`，并只把这三行（去 CRLF）追加到服务器 `.env`（`chmod 600`，未覆盖原有 Binance/WeCom 等键）。

代码读取校验：`api_key` 36 / `api_secret` 32 / `passphrase` 12 全部 `set=True`。

### 9.2 strict 预检通过

```
python -m arb_monitor.diagnostics.preflight --config config/settings.validation.yaml \
  --required-venues binance,okx --strict   ->  EXIT=0
```

| venue | Key/Secret/Pass | Live Verified | Status |
| --- | --- | --- | --- |
| binance | set/set/— | 839 | ok |
| okx | set/set/**set** | **416** | ok |

`observation_only=True | llm_ready=True | webhook_ready=False`（后者仍只是 Telegram/Feishu 判定口径问题，WeCom 实际生效）。

### 9.3 关键坑：映射缓存 24h TTL 让 OKX "配了但不出报价"

启用 `okx.enabled: true` 并重启后，日志里看不到任何 okx 报价，`asset_mapping.parquet` 里也没有 `okx` 这个 venue。

根因不是抓取失败（单独实测 okx：`fetch_currencies` 505 币、1255 个 spot+active 交易对、`parse_ccxt_currencies` 416 条网络记录，`AssetMappingBuilder` 能产出 416 行 okx 映射）。真正原因是**缓存命中**：

- `refresh_mappings_if_due()` 在 `mapping_refresh_hours: 24` 的 TTL 内直接 `load_mapping_parquet()` 返回旧缓存；
- 而 `refresh_incremental_if_due()` 每 5 分钟因钱包状态变化调用 `save_mapping_parquet()`，**不断刷新文件 mtime**，使缓存永远"看起来新鲜"；
- 于是重启后读的是无 okx 的旧表，`merge_mappings_preserving_missing_venues()` 只保留历史 venue，okx 永远补不进来。

修复（可回滚）：把 `asset_mapping.parquet` 移走（备份 `asset_mapping.parquet.bak-forcerebuild` 与 `/tmp/asset_mapping.pre-okx-rebuild.parquet`），重启 monitor 触发一次全量重建，`stage0_s=12.0s`，0 失败。重建后表内 `okx CEX 743` 行。

> 建议后续修：增量刷新不应刷新全量缓存的 mtime（或 TTL 判定改为看 `mapping_freshness.json` 的 `ts` 而非 parquet mtime），否则任何新启用 venue 都会被静默吞掉。

### 9.4 OKX 上线实测（20:50 起）

| 指标 | 值 |
| --- | --- |
| 映射行（CEX） | okx **743** |
| 钱包验证率 | okx **0.8668**（644 True / 99 False）；binance 0.9624、backpack 1.0、hyperliquid 1.0、aster **0.0** |
| 粗筛报价 | okx **4422 条 / 433 资产**（仅次于 binance 7764/636） |
| 假映射体检 | 同币 OKX vs Binance 174 对，171 对价差在 ±25% 内；3 对异常（baby-doge-coin 极小价、status 0.196×、endurance 0.481×），需人工确认是否同名不同币 |
| 周期延迟（前 7 轮，初步） | regular p50 48.2s / p95 **56.3s** / max 57.3s；discovery max 143.1s；0 错误、0 次 429 |
| 内存 | monitor 2145MB（较启用前 1091MB 上升，图规模 graph_s 5s→15s） |

### 9.5 24h 窗口

`pm2 restart` 三进程于 **2026-12-03 20:50:41 CST（12:50:41 UTC）**，`pm2 save` 已执行。窗口截止 **2026-12-04 20:50 CST**。

### 9.6 P0（新）：paper GRAM 出场精度爆炸，单笔 -100%

窗口内样本已复现一笔（20:53:22 MULTI_HOP GRAM，入场 okx 500 USD → 0.991985 GRAM）：

```
step3 EXIT_REQUOTED uniswap: in 0.991985 GRAM, predicted_out 691.96 USDC, realized_out 6.919e-07
```

`predicted/realized ≈ 1e9`，与 GRAM 在池子里 9 位精度、而 `_resolve_token_decimals()` 从 mapping 取到 18 位完全吻合——出场重报价把 `current_amount` 按 1e18 换算成 raw units，导致报价结果小了 1e9 倍，随后被记为 -100% 本金。

统计（`paper_trial` 全表 197 笔）：

| 分类 | 笔数 | 累计 PnL |
| --- | --- | --- |
| 正常（`feasible=True` 且 `v_out ≥ 1% capital`） | 43 | **+10,878.1** |
| 单位爆炸（`feasible=True` 但 `v_out < 1% capital`，全为 GRAM，12-03 18:50–20:53） | 9 | **-4,568.1** |
| 出场不可行（`feasible=False`，**全部为 12-02 旧数据，旧代码记为 -100%**） | 148 | -74,000.0 |

即：当前代码对 `exit_feasible=False` 已正确平账（不记 -100%），12-02 那 148 笔是历史残留；今天真正的问题是 **`exit_feasible` 仍为 True 的单位错配**，账上表现为 -100%。

另：16:13 那笔 STRCX 的 10× 幻影（+4,732）仍在表内，属同一类 decimals 问题（方向相反）。

建议（与 9.6 同批处理）：
1. `_requote_exit_leg()` 的 DEX 分支优先用报价阶梯/池子返回的精度，mapping 仅作兜底；
2. 出场后加硬守卫：`realized_out / predicted_out` 超出 ±5% 判 `EXIT_UNIT_MISMATCH` → `exit_feasible=False` 平账，10× / 1e-9 两个方向都能拦住；
3. 若采纳 1+2，需重启 paper 两进程并清掉当前窗口内的污染样本，否则 24h 的 paper PnL 不能作为签收依据。

---

## 10. 22:05 线上缺陷加固（`d6deabc..6dd67c8`）与服务器滚动上线步骤

针对第 6、8、9.3、9.6 节暴露的 3 项缺陷（P0 出场精度爆炸、P1 Stage 0 缓存 TTL 吞新所、P2 preflight 未统计 WeCom），已按 TDD 完成本地修复、回归验证并提交至 `main`。

### 10.1 提交清单（`main`：`d6deabc..6dd67c8`）

| Commit | 级别 | 变更摘要 | 涉及文件 |
| --- | --- | --- | --- |
| `d6deabc` | Docs | 新增本次加固实施计划 | `docs/superpowers/plans/2026-12-03-arb-monitor-okx-wave1-post-launch-hardening.md` |
| `ec8bb42` | **P0** | `SimulatedLegResult` / `ExecutionLegSpec` 新增向后兼容字段 `in_decimals` / `out_decimals` 并从 Stage 2 透传至 `PaperDriftSimulator._requote_exit_leg()`（优先使用腿级精度，mapping 仅兜底）；新增可配置出场单位错配硬守卫 `exit_unit_mismatch_min_ratio=0.5`、`exit_unit_mismatch_max_ratio=1.5`（放行正常在途波动，硬拦截 STRCX 10× 与 GRAM 1e-9 爆炸并判 `EXIT_UNIT_MISMATCH` → `exit_feasible=False` 平账） | `src/arb_monitor/models/path.py`, `src/arb_monitor/models/handoff.py`, `src/arb_monitor/engine/multihop_sim.py`, `src/arb_monitor/engine/scoring.py`, `src/arb_monitor/paper/simulator.py`, `tests/unit/test_paper_drift_simulator.py` |
| `962fad0` | **P1** | 新增 `read_mapping_freshness()`，`refresh_mappings_if_due()` 改用 `mapping_freshness.json` 的全量重建时间戳判定 24h TTL（不再被 5 分钟增量写 parquet 的 `st_mtime` 无限续命）；若缓存中缺失任何已启用 `CEX`（如新开 `okx`），强制触发 Stage 0 全量重建 | `src/arb_monitor/pipeline.py`, `tests/unit/test_stage0_venue_merge_resilience.py` |
| `6dd67c8` | **P2** | `diagnostics.preflight` 的 `webhook_ready` 纳入 `settings.webhook.wecom_webhook_url` 并同步告警文案 | `src/arb_monitor/diagnostics/preflight.py`, `tests/unit/test_m1_diagnostics_cli.py` |

### 10.2 本地验证结果（Evidence）

| 验证项 | 覆盖范围 | 结果 |
| --- | --- | --- |
| 全量 pytest（46 个测试文件，分批执行） | 单元测试 43 文件（244）+ 集成测试 3 文件（7） | **251 passed, 0 failed** |
| 黑天鹅回放 CLI | `python -m arb_monitor.diagnostics.black_swan --json` | **9/9 PASS**（S1–S9，exit 0） |
| 新增 TDD 回归用例 | 腿级精度覆盖陈旧 mapping、10×/1e-9 单位爆炸平账拦截、0.75× 正常漂移放行、freshness `ts` 优先于 parquet `mtime`、新启用 CEX 触发重建、WeCom `webhook_ready=True` | 全部 RED → GREEN 通过 |

### 10.3 服务器滚动上线与 `12-03` 污染样本隔离步骤（`ubuntu@43.173.122.28`）

1. **本地打包并上传 `6dd67c8`**（Windows PowerShell）：
   ```powershell
   Set-Location E:\arbitrage
   git archive --format=tar.gz --output=E:\arbitrage\.tmp-pytest\arb-monitor-6dd67c8.tar.gz 6dd67c8
   scp E:\arbitrage\.tmp-pytest\arb-monitor-6dd67c8.tar.gz ubuntu@43.173.122.28:/tmp/arb-monitor-6dd67c8.tar.gz
   Remove-Item E:\arbitrage\.tmp-pytest\arb-monitor-6dd67c8.tar.gz
   ```
2. **服务器备份并同步代码**（不触碰线上 `config/settings*.yaml`、`config/chain_registry.yaml`、`.env`、`data/`）：
   ```bash
   cd ~/apps/arb-monitor
   TS=$(date +%Y%m%d-%H%M%S)
   tar -czf ~/backups/arb-monitor-code-${TS}.tar.gz src tests docs config
   rm -rf /tmp/arb-stage-6dd67c8 && mkdir -p /tmp/arb-stage-6dd67c8
   tar -xzf /tmp/arb-monitor-6dd67c8.tar.gz -C /tmp/arb-stage-6dd67c8
   rsync -a --delete /tmp/arb-stage-6dd67c8/src/ ~/apps/arb-monitor/src/
   rsync -a --delete /tmp/arb-stage-6dd67c8/tests/ ~/apps/arb-monitor/tests/
   rsync -a --delete /tmp/arb-stage-6dd67c8/docs/ ~/apps/arb-monitor/docs/
   rsync -a --delete /tmp/arb-stage-6dd67c8/config/profiles/ ~/apps/arb-monitor/config/profiles/
   cp /tmp/arb-stage-6dd67c8/pyproject.toml ~/apps/arb-monitor/pyproject.toml
   cp /tmp/arb-stage-6dd67c8/README.md ~/apps/arb-monitor/README.md
   cp /tmp/arb-stage-6dd67c8/config/settings.example.yaml ~/apps/arb-monitor/config/settings.example.yaml
   rm -rf /tmp/arb-stage-6dd67c8 /tmp/arb-monitor-6dd67c8.tar.gz
   ```
3. **服务器端门禁自检**（需 `251 passed`、`9/9 PASS`、且 `preflight --strict` 输出 `webhook_ready=True` 并 exit 0）：
   ```bash
   PYTHONPATH=src .venv/bin/python -m pytest -q
   PYTHONPATH=src .venv/bin/python -m arb_monitor.diagnostics.black_swan --json
   PYTHONPATH=src .venv/bin/python -m arb_monitor.diagnostics.preflight \
     --config config/settings.validation.yaml --required-venues binance,okx --strict
   ```
4. **停 paper 写入并隔离 `dt=2026-12-03` 污染样本**：
   - 先 `pm2 stop arb-paper-trial arb-paper-optimal` 并整目录备份 `data/validation/timeseries/paper_trades/dt=2026-12-03` 至 `~/backups/`；
   - 仅将 `target_symbol in {"GRAM", "STRCX"}` 且 `exit_feasible=True` 且 `realized_v_out_usd / capital_usd` 落在 `[0.5, 1.5]` 之外的行移入 `data/validation/quarantine/paper_trades_unit_mismatch_2026-12-03/isolated_gram_strcx_2026-12-03.parquet`，保留正常 `GRAM` 成交。
5. **重启三进程并固化**：
   ```bash
   pm2 restart arb-monitor-validation arb-paper-trial arb-paper-optimal --update-env && pm2 save
   ```
   - 24h 后以 `diagnostics.report --data-dir data/validation --hours 24 --max-regular-p95-s 90 --required-cex-venues binance,okx` 与 `paper report --data-dir data/validation --hours 24 --min-trades 1` 联合签收。

---

## 11. `6dd67c8` 线上部署验收与 Phase 2 根因加固（`c3ccc6f..87ef463`）

### 11.1 `6dd67c8` 线上部署与预检验收（`43.173.122.28`）

- **备份与受保护文件**：服务器备份 `~/backups/arb-monitor-code-20261203-221815.tar.gz`（1.5 MB）；`config/settings.yaml`、`config/settings.validation.yaml`、`config/chain_registry.yaml`、`.env` 同步前后 `md5` 完全一致，`data/` 未触碰。
- **三道门禁全绿**：

| 门禁 | 结果 |
| --- | --- |
| `pytest` | **251 passed**（84s） |
| `black_swan --json` | **9/9 PASS** |
| `preflight --strict` | **EXIT=0**，`webhook_ready=True`（WeCom 判定口径修复生效） |

- **污染行隔离实况（两处偏差已处理）**：
  1. **路径纠偏**：实际 paper 数据按 PM2 `--data-dir` 分置于 `data/validation/paper_trial/` 与 `data/validation/paper_optimal/`（不存在 `data/validation/timeseries/paper_trades/`）；签核 `paper report` 必须分别指向这两个子目录。
  2. **范围扩展**：并入 `XSTRC` 后共隔离 **24 行**（存至 `data/validation/quarantine/paper_trades_unit_mismatch_2026-12-03/`，可还原备份 `~/backups/paper_trades_dt_2026-12-03_20261203-223401/`），合法 `GRAM` 成交（`08:33:46`、`10:11:43` 及另 9 笔，ratio `1.02–1.12`）全部保留，残留比例异常 0 行：

| 分区 | 保留 | 隔离 | 干净净 PnL |
| --- | :---: | :---: | :---: |
| `paper_trial` | 31 | 19 | **+$1,342.10** |
| `paper_optimal` | 36 | 5 | **+$12,764.25** |

- **干净观察窗与暴露风险**：
  - 三进程 online、无崩溃重启、`pm2 save` 已固化；干净窗口起点 **`2026-12-03T14:34:40Z`**（22:34:40 CST），已建一次性自动化于 **`2026-12-04 22:40 CST`** 产出三份签核报告（monitor + `paper_trial` + `paper_optimal`）。
  - **风险 ①（p95 门禁）**：2h 冒烟窗 `regular p95 = 132.2s`（门禁 `90s`，`exit_gate_passed=False`；p50 `49.3s`、0 错误周期、429=4），相对此前 4.3h 窗的 `83.9s` 波动较大。
  - **风险 ②（decimals 源头）**：虽然 `ec8bb42` 的 `0.5x–1.5x` `EXIT_UNIT_MISMATCH` 守卫可防 PnL 污染，但上游 `asset_mapping` 默认 18 位精度与未消费聚合器权威精度的问题尚未在源头消除。

### 11.2 Phase 2 根因加固提交清单（`main`：`c3ccc6f..87ef463`）

针对上述 2 项线上风险、OKX vs Binance 3 对异常映射及 `paper report` 路径踩坑，已完成 Phase 2 全部 4 项 TDD 加固并提交至 `main`：

| Commit | 任务 | 变更摘要 | 涉及文件 |
| --- | --- | --- | --- |
| `c3ccc6f` | Plan | 登记 `6dd67c8` 线上验收结论与 Phase 2 TDD 计划及完成状态 | `docs/superpowers/plans/2026-12-03-arb-monitor-okx-wave1-post-launch-hardening.md` |
| `3ec1d75` | Task 5 & 6（P0） | `DexQuoteCollector` 提取并缓存 LI.FI 权威 `action.fromToken.decimals` / `action.toToken.decimals`（`get_verified_decimals`），`from_decimals` 不一致时单次有界重报，`DexQuoteLadder` 暴露 `resolved_from_decimals`/`resolved_to_decimals`；`PaperDriftSimulator` 优先消费 `get_verified_decimals()`；新增 `AggregatorsConfig.kyberswap_disabled_chains`（可按链跳过 IP 封禁的 `eip155:1` 直走 LI.FI）并在 `stage_timings_s` 补齐 `other_s` 覆盖完整周期耗时 | `src/arb_monitor/models/market.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/paper/simulator.py`, `src/arb_monitor/config.py`, `src/arb_monitor/pipeline.py`, `config/profiles/validation.example.yaml`, `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`, `tests/unit/test_paper_drift_simulator.py`, `tests/unit/test_edge_cache_ttl_and_timings.py` |
| `7b7f7aa` | Task 5 & 7（P0/P1） | `sources.py`/`builder.py` 将默认精度改为按链区分（Solana `9`、Tron `6`、EVM `18`），保留 OKX 截断 `ctAddr` 至 `contract_suffix` 并在 CoinGecko 回退时拒绝后缀不匹配的合约；`chain_normalizer.py` 支持 `1M`/`1K`/`10K`/`100K` 乘数前缀（修复 `1MBABYDOGE` 且不误伤 `1INCH`）；`sanity_guard.py` 新增 `1_000_000` 拆分因子与 `CEX_CEX_FALSE_MAPPING_SUSPECT`（拦截 `>= 2.0x` 未验证或拆分倍数假映射，不伤 `S6` 28% 黑天鹅） | `src/arb_monitor/mapping/sources.py`, `src/arb_monitor/mapping/builder.py`, `src/arb_monitor/mapping/chain_normalizer.py`, `src/arb_monitor/engine/sanity_guard.py`, `tests/unit/test_models_and_chain_normalizer.py`, `tests/unit/test_mapping_builder.py`, `tests/unit/test_dynamic_mapping_and_sanity_guard.py` |
| `87ef463` | Task 8（P2） | `paper/cli.py` 透传 `kyberswap_disabled_chains`，并在 `paper report --data-dir` 缺少 `timeseries/paper_trades` 但存在 `paper_trial/` 或 `paper_optimal/` 子目录时向 `stderr` 输出明确提示 | `src/arb_monitor/paper/cli.py`, `tests/unit/test_paper_cli_and_report.py` |

### 11.3 Phase 2 本地全量验证结果

| 验证项 | 覆盖范围 | 结果 |
| --- | --- | --- |
| 全量 pytest（46 个测试文件） | 单元测试 43 文件（254）+ 集成测试 3 文件（7） | **261 passed, 0 failed** |
| 黑天鹅回放 CLI | `python -m arb_monitor.diagnostics.black_swan --json` | **9/9 PASS**（S1–S9，exit 0） |

> 后续发布决策：当前 `6dd67c8` 干净窗口运行至 **`2026-12-04 22:40 CST`**。窗口签核完成后（或若窗口内 p95 持续超 `90s` 需要立即止血），可将 `87ef463` 滚动上线并在 `config/settings.validation.yaml` 启用 `aggregators.kyberswap_disabled_chains: ["eip155:1"]`。
