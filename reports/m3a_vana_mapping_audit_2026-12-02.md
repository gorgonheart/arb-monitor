# M3-A 线上 VANA 映射核查（43.173.122.28）

- 核查时间：2026-12-02 00:25–00:32 CST
- 主机：`ubuntu@43.173.122.28:/home/ubuntu/apps/arb-monitor`
- 数据源：`data/mapping/asset_mapping.parquet`（1470 KB，mtime 2026-12-02 00:22）
- 代码基线：`54eb766`（已部署至服务器，`/home/ubuntu/backups/arb-src-20261202-002351` 为部署前备份）

## 1. 结论摘要

| 判定项 | 结果 |
| :--- | :--- |
| 是否同名异合约 | **否**。CoinGecko 官方 `platforms` 对 VANA 在 ethereum / base / binance-smart-chain / polygon-pos / arbitrum-one / optimistic-ethereum 六条链登记**完全相同**的合约地址 `0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0`（同址 omnichain 部署），线上 parquet 与该权威来源一致 |
| 是否属 D4 映射错配 | **否**（原 D4 假设"同名不同合约"被证伪）；持续性 8–14% 偏离应归因 **D3 薄池/不可套利报价**，而非合约错配 |
| 是否需 `canonical_id_denylist` | **验证实例临时加入**（`vana`），仅为保护 M3-A 样本纯净度；模板与生产配置不修改 |
| 遗留代码缺陷 | `mapping/builder.py:330-353` 将 CEX 网络记录复制为 DEX 行时硬编码 `wallet_status_verified=True`，使"CEX 钱包地址"被当成"LI.FI 已验证 onchain 池"，弱化了验证语义（记为 D4-R） |

## 2. 证据

### 2.1 线上 parquet（17 行匹配 `base_symbol='VANA'` 或 `canonical_id LIKE '%VANA%'`）

VANA 实际 8 行，`canonical_id` 全部为 `vana`：

| venue_type | venue_name | chain_id | contract_address | deposit | withdraw | wallet_verified |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| CEX | binance | eip155:1 | 0x7ff7…a2c0 | true | true | **false** |
| CEX | binance | eip155:56 | 0x7ff7…a2c0 | true | true | **false** |
| CEX | binance | eip155:8453 | 0x7ff7…a2c0 | true | true | **false** |
| CEX | binance | eip155:42161 | 0x7ff7…a2c0 | true | true | **false** |
| DEX | onchain | eip155:1 | 0x7ff7…a2c0 | true | true | **true** |
| DEX | onchain | eip155:56 | 0x7ff7…a2c0 | true | true | **true** |
| DEX | onchain | eip155:8453 | 0x7ff7…a2c0 | true | true | **true** |
| DEX | onchain | eip155:42161 | 0x7ff7…a2c0 | true | true | **true** |

（其余 9 行为 `carvana-*` / `BLACK` 等无关匹配，已排除。）

### 2.2 CoinGecko 权威对照（`GET /api/v3/coins/vana`，HTTP 200）

```
ethereum             0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0
base                 0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0
binance-smart-chain  0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0
polygon-pos          0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0
arbitrum-one         0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0
optimistic-ethereum  0x7ff7fa94b8b66ef313f7970d4eebd2cb3103a2c0
```

跨链同址是项目方主动设计，不是映射构建器的串链错误。

### 2.3 代码路径

- `src/arb_monitor/mapping/builder.py:184-233`：CEX 网络行，`wallet_status_verified=net.wallet_status_verified`（VANA 为 `false`，符合"Binance 只读凭据未做钱包验证"）。
- `src/arb_monitor/mapping/builder.py:330-353`：对每条 `cex_contract_records` 生成 DEX 行，`wallet_status_verified=True` **硬编码**，`deposit/withdraw_enabled=True` 硬编码。
- 因此 4 条 DEX VANA 行并非 LI.FI 实际返回的池子（若为真实 LI.FI token 会在 `dex_seen` 中提前去重），而是 CEX 地址"升格"为已验证 onchain 资产。

## 3. 偏离成因修订

| 原判断（`m1_signoff_2026-12-01.md` §6-D4） | 核查后修正 |
| :--- | :--- |
| "持续偏离属同名不同合约或不可转账" | 合约一致、提币开启（`withdraw_enabled=true`，`min_withdraw=0`）。偏离更可能来自 VANA 在 uniswap/aerodrome 侧池深极低、报价不可执行，属 **D3 薄池脏报价** 的同一族问题；也可能存在提币实际暂停但 API 未反映（需以实网小额的 `fetch_deposit_withdraw_status` 复核） |

## 4. 处置

1. **服务器验证实例** `config/settings.validation.yaml` 增加：
   ```yaml
   thresholds:
     canonical_id_denylist:
       - "vana"
   ```
   `AppSettings.from_yaml()` 已复验：`cid_denylist=['vana']`、`data_dir=data/validation`、`coarse=0.015`、`net=0.020`。
2. **不修改** `config/profiles/validation.example.yaml` / `production.example.yaml` 与生产 `config/settings.yaml`；VANA 仍保留在生产观测面。
3. **D4-R（新登记，P2）**：`builder.py` 复制 CEX 行时 `wallet_status_verified` 应继承源值（`cex_mapping.wallet_status_verified`）或显式置 `False`，避免"未验证钱包"被计入"已验证 DEX 池"。改动涉及映射单测与 golden 夹具，安排在 M3-A 窗口结束后随 D3 薄池校验一并修复。
4. 若 M3-A 窗口内 VANA 仍有绕过 denylist 的路径（如动态 hub 引入同名资产），以 `reports/m3a_*` 逐笔明细为准追加处置。

## 5. 部署与窗口起点（同一批次操作）

| 时间 (CST) | 动作 |
| :--- | :--- |
| 00:23:51 | 备份服务器 `/home/ubuntu/backups/arb-src-20261202-002351`（src + config） |
| 00:24 | 上传并解包 `54eb766`；`preflight --offline` 通过；fixture dry-run 正常 |
| 00:24 | `pm2 restart arb-monitor arb-paper` 加载新代码（生产 `data/` 继续写入） |
| 00:25 | 生成 `config/settings.validation.yaml`（`data_dir=data/validation`，代理 `auto` 运行时解析为 `binance -> 127.0.0.1:7897`） |
| 00:26 | `pm2 stop arb-monitor arb-paper`；启动 `arb-monitor-validation`（写 `data/validation/`） |
| 00:28 | 首个 handoff 产出（366 KB）；启动 `arb-paper-trial` / `arb-paper-optimal` |
| 00:31 | 加入 `canonical_id_denylist: ["vana"]`，重启三进程；`pm2 save` 持久化 |

M3-A 24–72h 统计窗口：**2026-12-02 00:26 CST 起**。三个进程：`arb-monitor-validation`、`arb-paper-trial`、`arb-paper-optimal`。

## 6. 待补齐（阻塞 M3-A 门禁 1/2）

`preflight` 两项 WARN 未消除：

- `ARB_MONITOR__LLM__API_KEY` 未设置（`llm_ready=false`）→ `AIAnalyst` 不调用，`TIER_B_AI_AUDIT_FIRST` 无法触发；
- Telegram / Feishu webhook 均未配置（`webhook_ready=false`）→ 门禁"Webhook 卡片送达 ≥ 1 次"无法满足。

补齐方式（服务器 `/home/ubuntu/apps/arb-monitor/.env`，写完 `chmod 600`，`pm2 restart` 生效）：

```
ARB_MONITOR__LLM__API_KEY=...
ARB_MONITOR__LLM__MODEL=...
ARB_MONITOR__LLM__BASE_URL=...          # 非 OpenAI 官方时必填
ARB_MONITOR__LLM__SEARCH_API_KEY=...    # 可选，Tavily
ARB_MONITOR__WEBHOOK__TELEGRAM_BOT_TOKEN=...
ARB_MONITOR__WEBHOOK__TELEGRAM_CHAT_ID=...
# 或
ARB_MONITOR__WEBHOOK__FEISHU_WEBHOOK_URL=...
```
