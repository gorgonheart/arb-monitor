# Arb-Monitor Phase A–D 线上发版执行手册（供 DeepSeek 发版操作）

> **目标服务器**：`ubuntu@43.173.122.28`（目录 `~/apps/arb-monitor`，虚拟环境 `.venv/bin/python`）  
> **SSH 密钥**：`E:\arbitrage\env\visibility-deploy.pem`  
> **PM2 进程**：`arb-monitor-validation`、`arb-paper-trial`、`arb-paper-optimal`  
> **发布范围**：Phase A–D（`0a82b37..HEAD`）  
> - **Phase A**：`regular_cycle_p95` 降级为观察项（`--p95-advisory` 默认开启）；验证档阈值全面提升至 `>= 7%`；收敛动态 hub 上限 `20 -> 10`、`max_transform_hops 4 -> 3`、`max_total_legs 6 -> 5`  
> - **Phase B**：全链路三账成本模型（交易费 / 链上 Gas 与提现费 / 预估滑点）+ 动态 `GasOracle` + 分链成本兜底 + Paper 退出腿与报表对齐  
> - **Phase C**：Stage 3 LLM 载荷瘦身、禁止复述系统已验证事实，聚焦「渠道与标的风险 / 自动化搭建复杂度 / 潜在交易规模」，同步升级企微/飞书/TG 卡片  
> - **Phase D**：`discover_multihop_paths` 25s DFS 软超时熔断 + 单标的每小时集中度护栏（`max_symbol_trades_per_hour=4`）+ `HealthMonitor` RSS/Swap 遥测  
> **依赖变化**：无新增 Python 包依赖，历史 Parquet/JSON 100% 向后兼容。

---

## 0. 强制安全红线（执行前必读）

1. **严禁覆盖受保护文件与数据**：不得覆盖或清空线上 `data/`、`.env`、`config/settings.yaml`、`config/settings.validation.yaml`。
2. **先备份再操作**：同步代码前必须完成 `tar` 备份与 `md5sum` 基线留存；改 `settings.validation.yaml` 前必须保留 `.bak` 备份。
3. **线上专属配置严禁改动**：修改 `settings.validation.yaml` 时，**仅允许修改第 4.2 节列出的 `thresholds:` 字段**，绝对保留 `proxies`（7897 代理）、`aggregators.kyberswap_disabled_chains`、`cexs[].enabled`、`thresholds.max_stage2_candidates_per_cycle`、`webhook.env_label`、`console.port`（8787）及 `.env` 中单下划线凭据（`ARB_MONITOR_CEX_*`）。远端脚本统一采用「本地写 `.py` → `scp` → 远端执行」，避免 heredoc 破坏 `\s`/`\n` 正则。
4. **门禁不绿绝不重启**：服务器端 `pytest`、`black_swan --json`、`preflight --strict` 任意一项失败，立即中止并执行第 8 节回滚，禁止重启 PM2。
5. **Paper 报表目录规范**：`paper report` 必须分别指向 `data/validation/paper_trial` 和 `data/validation/paper_optimal`，不可只指向上级 `data/validation`。

---

## 1. 上传发布包到服务器（在本地 Windows 执行）

发布包已由 `git archive` 打好（仅包含 git 跟踪文件，不含密钥与本地数据）：

```powershell
# 将 <ARCHIVE_FILE> 替换为实际打包文件名（见发版交付消息中的 dist/arb-monitor-<SHA>.tar.gz）
scp -i E:\arbitrage\env\visibility-deploy.pem <ARCHIVE_FILE> ubuntu@43.173.122.28:/tmp/arb-monitor-release.tar.gz
```

---

## 2. 登录服务器备份并记录受保护文件指纹

```bash
ssh -i E:\arbitrage\env\visibility-deploy.pem ubuntu@43.173.122.28
cd ~/apps/arb-monitor

mkdir -p ~/backups
TS=$(date +%Y%m%d-%H%M%S)
echo "BACKUP_TS=${TS}"

# 2.1 备份当前代码与配置（排除 data/.venv）
tar -czf ~/backups/arb-monitor-code-${TS}.tar.gz \
  --exclude='data' --exclude='.venv' --exclude='__pycache__' \
  src tests docs config pyproject.toml README.md run.sh .env

# 2.2 记录受保护文件 md5 基线
md5sum config/settings.yaml config/settings.validation.yaml config/chain_registry.yaml .env \
  | tee ~/backups/protected-md5-${TS}.txt
```

---

## 3. 解压并同步代码（不触碰线上 live 配置与 `data/`）

```bash
rm -rf /tmp/arb-release && mkdir -p /tmp/arb-release
tar -xzf /tmp/arb-monitor-release.tar.gz -C /tmp/arb-release

rsync -av --delete /tmp/arb-release/src/ ~/apps/arb-monitor/src/
rsync -av --delete /tmp/arb-release/tests/ ~/apps/arb-monitor/tests/
rsync -av --delete /tmp/arb-release/docs/ ~/apps/arb-monitor/docs/
rsync -av /tmp/arb-release/config/profiles/ ~/apps/arb-monitor/config/profiles/
cp /tmp/arb-release/config/settings.example.yaml ~/apps/arb-monitor/config/settings.example.yaml
cp /tmp/arb-release/pyproject.toml /tmp/arb-release/README.md ~/apps/arb-monitor/

# 校验受保护文件此刻完全未被改写（必须全部 OK）
md5sum -c ~/backups/protected-md5-${TS}.txt
```

> **可选（如需先签核当前正在运行的旧 24h 窗口）**：在修改配置和重启 PM2 之前，此时新代码已同步，可直接跑一次 `PYTHONPATH=src .venv/bin/python -m arb_monitor.diagnostics.report --data-dir data/validation --hours 25 --max-regular-p95-s 90 --p95-advisory` 导出旧窗口的最终签核报告。

---

## 4. 精准合并受保护配置

### 4.1 合并 `config/chain_registry.yaml`（必须）

```bash
diff -u ~/apps/arb-monitor/config/chain_registry.yaml /tmp/arb-release/config/chain_registry.yaml || true
```

- **检查规则**：若 diff **仅包含** 7 条链（`eip155:1/56/42161/8453/999`、`solana:mainnet`、`tron:mainnet`）新增的 21 行 `default_swap_gas_usd` / `default_transfer_gas_usd` / `default_withdraw_fee_usd`，直接覆盖：
  ```bash
  cp /tmp/arb-release/config/chain_registry.yaml ~/apps/arb-monitor/config/chain_registry.yaml
  ```
- 若线上有额外私有改动，请保留线上改动并手工补入这 21 行。

### 4.2 精准更新 `config/settings.validation.yaml` 的 `thresholds:` 字段

先备份并检查当前值：

```bash
cp config/settings.validation.yaml config/settings.validation.yaml.bak-${TS}
grep -nE "coarse_spread_pct|net_spread_pct|marginal_capacity_spread_pct|max_transform_hops|max_total_legs|multihop_coarse_spread_pct|min_projected_arrival_spread_pct|min_handoff_net_spread_pct|max_dynamic_hubs|max_graph_search_seconds|max_symbol_trades_per_hour|kyberswap_disabled_chains|max_stage2_candidates_per_cycle" config/settings.validation.yaml
```

需要更新的精确目标值如下（**其余字段严禁改动**）：

| 参数 | 目标值 |
|---|---:|
| `thresholds.coarse_spread_pct` | `0.07` |
| `thresholds.net_spread_pct` | `0.07` |
| `thresholds.marginal_capacity_spread_pct` | `0.03` |
| `thresholds.max_transform_hops` | `3` |
| `thresholds.max_total_legs` | `5` |
| `thresholds.multihop_coarse_spread_pct` | `0.06` |
| `thresholds.min_projected_arrival_spread_pct` | `0.07` |
| `thresholds.min_handoff_net_spread_pct` | `0.07` |
| `thresholds.max_dynamic_hubs` | `10` |
| `thresholds.max_graph_search_seconds` | `25.0` |
| `thresholds.max_symbol_trades_per_hour` | `4` |

可直接运行以下只改 `thresholds:` 指定键、保留原注释和其余配置段的 Python 脚本并检查 `diff`：

```bash
.venv/bin/python - <<'PY'
import re
from pathlib import Path

p = Path("config/settings.validation.yaml")
text = p.read_text(encoding="utf-8")

updates = {
    "coarse_spread_pct": "0.07",
    "net_spread_pct": "0.07",
    "marginal_capacity_spread_pct": "0.03",
    "max_transform_hops": "3",
    "max_total_legs": "5",
    "multihop_coarse_spread_pct": "0.06",
    "min_projected_arrival_spread_pct": "0.07",
    "min_handoff_net_spread_pct": "0.07",
    "max_dynamic_hubs": "10",
}
for k, v in updates.items():
    pat = re.compile(rf"^(\s*{k}:\s*)([^\n#]+)", re.MULTILINE)
    assert pat.search(text), f"Missing key in settings.validation.yaml: {k}"
    text = pat.sub(rf"\g<1>{v}", text, count=1)

for k, v in [("max_graph_search_seconds", "25.0"), ("max_symbol_trades_per_hour", "4")]:
    pat = re.compile(rf"^(\s*{k}:\s*)([^\n#]+)", re.MULTILINE)
    if pat.search(text):
        text = pat.sub(rf"\g<1>{v}", text, count=1)
    else:
        text = re.sub(
            r"^(\s*max_dynamic_hubs:\s*[^\n]+)$",
            rf"\1\n  {k}: {v}",
            text,
            count=1,
            flags=re.MULTILINE,
        )

p.write_text(text, encoding="utf-8")
PY

# 逐行核对 diff，确认没有误伤代理、kyberswap_disabled_chains、cexs[].enabled 等线上项
diff -u config/settings.validation.yaml.bak-${TS} config/settings.validation.yaml || true

# 用 Pydantic AppSettings 校验配置与层级约束
PYTHONPATH=src .venv/bin/python -c "
from pathlib import Path
from arb_monitor.config import AppSettings
s = AppSettings.from_yaml(Path('config/settings.validation.yaml'))
print('CONFIG_OK', {
  'coarse': s.thresholds.coarse_spread_pct,
  'multihop_coarse': s.thresholds.multihop_coarse_spread_pct,
  'handoff': s.thresholds.min_handoff_net_spread_pct,
  'net': s.thresholds.net_spread_pct,
  'proj_arrival': s.thresholds.min_projected_arrival_spread_pct,
  'marginal': s.thresholds.marginal_capacity_spread_pct,
  'hops': s.thresholds.max_transform_hops,
  'legs': s.thresholds.max_total_legs,
  'hubs': s.thresholds.max_dynamic_hubs,
  'graph_timeout_s': s.thresholds.max_graph_search_seconds,
  'sym_cap_1h': s.thresholds.max_symbol_trades_per_hour,
  'kyber_disabled': s.aggregators.kyberswap_disabled_chains,
})
"
```

---

## 5. 服务器端三项上线前门禁（必须全部 EXIT=0）

```bash
cd ~/apps/arb-monitor

# Gate 1: 全量 pytest（预期 287 passed, 0 failed）
PYTHONPATH=src .venv/bin/python -m pytest -q -p no:cacheprovider

# Gate 2: 黑天鹅 S1-S9 回归（预期 passed=true, 9/9）
PYTHONPATH=src .venv/bin/python -m arb_monitor.diagnostics.black_swan --json

# Gate 3: 严格预检（自动读取线上已启用的 CEX 作为 --required-venues）
REQ_VENUES=$(PYTHONPATH=src .venv/bin/python -c "
from pathlib import Path
from arb_monitor.config import AppSettings
s = AppSettings.from_yaml(Path('config/settings.validation.yaml'))
print(','.join(c.id for c in s.cexs if c.enabled and c.venue_class == 'CEX'))
")
echo "REQ_VENUES=${REQ_VENUES}"
PYTHONPATH=src .venv/bin/python -m arb_monitor.diagnostics.preflight \
  --config config/settings.validation.yaml --required-venues "${REQ_VENUES}" --strict
```

---

## 6. 重启 PM2 并做首轮冒烟检查

```bash
WINDOW_START_UTC=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
echo "SHADOW_WINDOW_START_UTC=${WINDOW_START_UTC}" | tee -a ~/backups/window_starts.log

pm2 restart arb-monitor-validation arb-paper-trial arb-paper-optimal --update-env
pm2 save
pm2 status

# 等待 90 秒后检查首轮运行日志（确认无 Traceback / 语法错误 / 配置崩盘）
sleep 90
pm2 status
pm2 logs arb-monitor-validation --nostream --lines 80 | grep -E "cycle_stage_timings|graph_search_truncated|gas_oracle|ERROR|Traceback" | tail -n 30
# 注：graph_s 远低于 25s 上限时不会触发 graph_search_truncated 告警，属正常现象。
pm2 logs arb-paper-trial --nostream --lines 30
pm2 logs arb-paper-optimal --nostream --lines 30
```

---

## 7. T+2 小时影子窗验收命令

将 `WINDOW_START_UTC` 替换为第 6 步实际记录的时间戳：

```bash
cd ~/apps/arb-monitor
WINDOW_START_UTC="<替换为第6步记录的UTC时间戳>"

# 7.1 Monitor 报告（验证 --p95-advisory 模式）
PYTHONPATH=src .venv/bin/python -m arb_monitor.diagnostics.report \
  --data-dir data/validation --hours 2 --max-regular-p95-s 90 --p95-advisory

# 7.2 Paper 双轨报告（必须分开指向 paper_trial 与 paper_optimal）
PYTHONPATH=src .venv/bin/python -m arb_monitor.paper report \
  --data-dir data/validation/paper_trial --since "${WINDOW_START_UTC}" --min-trades 1

PYTHONPATH=src .venv/bin/python -m arb_monitor.paper report \
  --data-dir data/validation/paper_optimal --since "${WINDOW_START_UTC}" --min-trades 1

# 7.3 一键核查：零成本单 / <7% 泄漏 / LLM v2 字段 / health rss_mb & swap_used_mb
WINDOW_START_UTC="${WINDOW_START_UTC}" PYTHONPATH=src .venv/bin/python - <<'PY'
import json, os
from datetime import datetime, timezone
from pathlib import Path
from arb_monitor.paper.storage import query_paper_trades
from arb_monitor.storage.repository import DuckDBRepository

since = datetime.fromisoformat(os.environ["WINDOW_START_UTC"].replace("Z", "+00:00"))
base = Path("data/validation")

for sub in ("paper_trial", "paper_optimal"):
    df = query_paper_trades(base / sub, since_ts=since)
    rows = df.to_dicts()
    zero_cost = [
        r["trade_id"] for r in rows
        if (float(r.get("total_trading_fee_usd") or 0)
            + float(r.get("total_gas_fee_usd") or 0)
            + float(r.get("total_slippage_usd") or 0)) <= 0.0
    ]
    sub7 = [r["trade_id"] for r in rows if float(r.get("predicted_net_spread_pct") or 0) < 0.07]
    print(f"[{sub}] trades={len(rows)} zero_cost={len(zero_cost)} sub_7pct_pred={len(sub7)}")

snap_path = base / "handoff" / "latest_candidates.json"
if snap_path.exists():
    snap = json.loads(snap_path.read_text(encoding="utf-8"))
    print("stage_timings_s:", snap.get("stage_timings_s"))
    print("health_status:", snap.get("health_status"))
    for c in snap.get("all_candidates", [])[:5]:
        dil = c.get("ai_diligence") or {}
        if dil:
            print(
                "LLM v2:",
                c.get("target_symbol"),
                "venue_asset_risk=", bool(dil.get("venue_asset_risk")),
                "automation_complexity=", bool(dil.get("automation_complexity")),
                "trade_scale=", bool(dil.get("trade_scale")),
            )

repo = DuckDBRepository(base_dir=base)
pkts = repo.query_candidate_packets(limit=5000).to_dicts()
recent = [r for r in pkts if r.get("ts") and r["ts"].astimezone(timezone.utc) >= since]
leaked = []
for r in recent:
    p = json.loads(r["packet_json"])
    if p.get("handoff_tier") in ("TIER_A_TRIAL_EXEC", "TIER_B_AI_AUDIT_FIRST") and float(p.get("expected_net_spread_pct", 0)) < 0.07:
        leaked.append((p.get("target_symbol"), p.get("handoff_tier"), p.get("expected_net_spread_pct")))
print(f"[candidate_packets] recent={len(recent)} leaked_sub7_tier_ab={len(leaked)}", leaked[:3])
PY

# 7.4 日志与内存/Swap 核查
pm2 logs arb-monitor-validation --nostream --lines 500 \
  | grep -E "cycle_stage_timings|graph_search_truncated|gas_oracle|ERROR|Traceback" | tail -n 60
pm2 status && free -m && vmstat 1 5
```

---

## 8. 一键回滚方案

如门禁未通过或冒烟异常，立即回滚：

```bash
cd ~/apps/arb-monitor
tar -xzf ~/backups/arb-monitor-code-${TS}.tar.gz -C ~/apps/arb-monitor
pm2 restart arb-monitor-validation arb-paper-trial arb-paper-optimal --update-env && pm2 save
```

---

## 9. 发版完成回报格式（DeepSeek 执行完请按此汇总）

1. **部署信息**：已上线 Commit SHA、备份文件路径、`md5sum -c` 结果。
2. **配置变更确认**：`chain_registry.yaml` 与 `settings.validation.yaml` 的实际 diff 摘要及 `CONFIG_OK` 输出。
3. **三项门禁结果**：`pytest`（通过数/耗时）、`black_swan`（9/9）、`preflight --strict`（EXIT 码与 `webhook_ready`）。
4. **首轮冒烟状态**：`WINDOW_START_UTC`、PM2 3 进程状态（restarts/RSS）、首轮 `graph_s` 与 `health_status`（`rss_mb` / `swap_used_mb`）、是否有报错。
