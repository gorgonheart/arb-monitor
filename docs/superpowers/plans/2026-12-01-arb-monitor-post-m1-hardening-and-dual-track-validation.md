# Arb-Monitor Post-M1 Hardening, Dual-Track Validation & Major-Platform Small-Cap Expansion Plan (For `agy-b` / Hydrogen)

> **Date**: `2026-12-01`
> **Baseline Commit**: `2b2abc2`（M1 已正式签收，见 [reports/m1_signoff_2026-12-01.md](../../../reports/m1_signoff_2026-12-01.md)）
> **Master Roadmap**: [docs/ROADMAP.md](../../ROADMAP.md)
> **Execution Owner (Local TDD)**: `agy-b`（`--model gemini-4-hydrogen-high`）in `conda alpha311`
> **Execution Mode**: Strict TDD（RED → minimal GREEN → targeted pytest → full pytest + offline smoke → ready for review/commit），严守只读不变量与零 `pip install`。

---

## 0. 执行范围与全局硬约束（`agy-b` 必读）

### 0.1 本轮 `agy-b` 明确边界（In-Scope vs. Out-of-Scope）
- **IN SCOPE（本轮必须完成并全部通过测试）**：
  - **§1 全量 7 项本地 TDD 任务（Task 1–Task 7）**：
    - `Task 1 [D1]`：`diagnostics/report.py` + `storage/repository.py` 修复 `--hours 24` 截断误判
    - `Task 2 [D2]`：`config.py` 容量/分档一致性强校验（解除分数 30 天花板）
    - `Task 3 [D3]`：`sanity_guard.py` + `pipeline.py` 薄池 V 形抖动护栏（拦截 RIVER，不误杀单调黑天鹅暴跌）
    - `Task 4 [D4]`：`config.py` + `scoring.py` 持续性静态偏离护栏（`PERSISTENT_STATIC_DISLOCATION`，封顶低于 `TIER_A`）
    - `Task 5 [D5/D6/D7]`：`ExecutionCandidatePacket.capacity` 落盘（D7）、`collector_call_failed_count` 遥测透明化（D6）、`PaperTradeRecord.wallet_status_verified` 细分统计（D5）
    - `Task 6`：双轨配置模板 `config/profiles/validation.example.yaml` 与 `config/profiles/production.example.yaml` + `config/settings.example.yaml` 同步，且通过 `AppSettings.from_yaml()` 单测校验
    - `Task 7 [M3-B]`：离线确定性黑天鹅回放压测套件 `tests/integration/test_black_swan_replay.py`（S1–S5，在精确 20% 生产配置下验证）
  - **§1.8 本地验证门禁**：全量 pytest 0 failed / 0 skipped、offline preflight、offline multihop dry-run、三份 YAML 配置加载校验。
- **OUT OF SCOPE（本轮禁止执行，留作后续人工/运维部署阶段）**：
  - **禁止** SSH 到 `43.173.122.28` 或修改服务器 `.env` / `pm2`；
  - **禁止** 发起真实联网请求（实网 M3-A 验证、线上 VANA Parquet 人工核查、Wave 1–3 启用 OKX/Bybit/Bitget 均在 §2–§5 规划中，不属本轮编码范围）；
  - **禁止** 修改既有 Parquet 顶层列的破坏性类型，所有新增遥测/paper 列必须兼容旧文件 `union_by_name=True` 读取。

### 0.2 全局硬约束（Non-Negotiable）
1. **严格只读（Read-Only Forever）**：`src/arb_monitor/` 内永远不引入私钥、签名、下单、提币或广播交易代码。
2. **保持 0x 硬关闭**：维持 `aggregators.enable_zerox: false` 默认值与配置模板设定，保证 `api.0x.org` 请求为 `0`。
3. **小数比例口径**：所有 `*_pct` 均为小数比值（`0.005 = 0.5%`，`0.02 = 2%`，`0.20 = 20%`）。
4. **Python 默认值向后兼容**：`ThresholdsConfig.min_dex_liquidity_usd` 的 Python 类默认值保持 `5000.0`（避免破坏既有纯单测），仅在 YAML 配置模板中提升至 `30000.0` / `50000.0`（已核实离线 fixture `recorded_multihop_bundle.json` 最小池深 `$200k`、`recorded_market_bundle.json` 最小池深 `$80k`，均远高于 `$50k`）。
5. **零环境变更 & 零密钥泄漏**：禁止 `pip install`，统一使用 `& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe"`；禁止在任何模板、日志、报告、API 中写入或输出密钥。

---

## 1. 本轮 TDD 实施清单（Tasks 1–7，交付给 `agy-b`）

### Task 1 [D1 / P0]：修复 `diagnostics/report.py` + `storage/repository.py` 的 `--hours 24` 窗口边界误判
- **修改文件**：
  - `src/arb_monitor/storage/repository.py`（`query_cycle_telemetry`，当前约 L539–574）
  - `src/arb_monitor/diagnostics/report.py`（`generate_shadow_run_report`，当前约 L245–272）
- **测试文件**：`tests/unit/test_m1_diagnostics_cli.py`
- **精确根因**：
  - `storage/repository.py:565` 使用 `cutoff = _normalize_utc(max_ts) - timedelta(hours=hours)` 过滤 `WHERE ts >= cutoff`。当 60s 周期恰好落在 `cutoff - 1s` 与 `cutoff + 59s` 时，`min(ts)` 变成 `cutoff + 59s`，导致 `max(ts) - min(ts) = 23.9836h < 24.0h`，连续运行 25h 以上用 `--hours 24` 仍必败。
- **契约要求**：
  1. 在 `DuckDBRepository.query_cycle_telemetry(self, hours: float = 72.0, limit: int = 10000, *, boundary_padding_s: float = 0.0) -> pl.DataFrame` 增加可选参数 `boundary_padding_s: float = 0.0`（默认 `0.0` 保持所有既有调用方语义不变）；当 `hours > 0.0` 时，`cutoff = _normalize_utc(max_ts) - timedelta(hours=hours, seconds=max(0.0, boundary_padding_s))`。
  2. 在 `diagnostics/report.py:generate_shadow_run_report()` 中：
     - 拉取遥测时传入 `boundary_padding_s=300.0`（一个 `max_cycle_gap_s` 的连续边界锚点缓冲）；
     - 计算主窗口截断点 `window_cutoff = max(ts_list) - timedelta(hours=hours)`（当 `hours > 0.0`）；
     - 区分窗内行 `in_window_rows = [r for r in rows if ts >= window_cutoff]` 与边界前锚点行 `anchor_rows = [r for r in rows if ts < window_cutoff]`；
     - 统计周期指标（`total_cycles`、`p50`/`p95`、`error_cycles` 等）仍仅基于 `in_window_rows`（不重复计入窗外行）；
     - 计算 `observed_span_hours`：
       - 若 `in_window_rows` 自身 `(max_ts - min_in_window_ts)` 已 `>= hours`，直接使用；
       - 若 `in_window_rows` 跨度略小于 `hours`，但存在连续前置锚点行 `prev_ts = max(anchor_ts)` 满足 `(min_in_window_ts - prev_ts).total_seconds() <= 300.0`（无断档），则证明系统连续覆盖了整个 `hours` 边界，取 `observed_span_hours = round(min(hours, (max_ts - prev_ts).total_seconds() / 3600.0), 4)`；
       - 若真实运行时长不足 `hours`（无前置锚点）或锚点断档 `> 300s`，则保持真实的 `in_window` 跨度（严格 `< 24.0`，门禁仍判 `False`）。
- **TDD 检查**：
  - [ ] RED：在 `tests/unit/test_m1_diagnostics_cli.py` 新增 3 个用例：
    1. 24.1h 连续 60s 周期（含 `cutoff - 30s` 锚点）调用 `generate_shadow_run_report(..., hours=24.0)` → 断言 `observed_span_hours == 24.0` 且 `exit_gate.span_24h_ok is True`；
    2. 23.5h 连续 60s 周期调用 `hours=24.0` → 断言 `observed_span_hours < 24.0` 且 `exit_gate.span_24h_ok is False`；
    3. 边界前存在 600s 断档（`> 300s`）且窗内仅 23.9h → 断言不触发锚点补齐，`exit_gate.span_24h_ok is False`。
  - [ ] GREEN：实现并通过 `test_m1_diagnostics_cli.py`。

---

### Task 2 [D2 / P0]：容量边际门槛与分档门槛强一致性校验（解除分数 30 天花板）
- **修改文件**：`src/arb_monitor/config.py`
- **测试文件**：`tests/unit/test_phase2_models_and_config.py`、`tests/unit/test_cycle_stability_and_scoring.py`
- **精确根因**：
  - `capacity_calc.py:23-25` 要求 `sim.net_spread_pct >= marginal_capacity_spread_pct`（默认 `0.05`）。Phase A 将 `net_spread_pct` 降至 `0.04` 却未下调 `marginal_capacity_spread_pct`，导致 4%–5% 候选 `23/23` 条 `optimal_size_usd=0`，触发 `scoring.py:156` 将 profit/liquidity/trust 清零（分数封顶 30 < `tier_b_min_score=60`），`TIER_A`/`TIER_B` 永不触发。
- **契约要求**：
  1. 在 `ThresholdsConfig`（`src/arb_monitor/config.py`）添加 `@model_validator(mode="after")` `validate_spread_hierarchy(self)`：
     - 强制 `0.0 <= self.marginal_capacity_spread_pct <= self.min_handoff_net_spread_pct <= self.net_spread_pct`；
     - 若违反任一不等式，抛出清晰的 `ValueError`（明确点出字段名与当前值，防止验证档配置漂移再次静默失效）；
     - 确认默认值 `0.05 <= 0.15 <= 0.20` 合法；确认现有全部测试无任何非法 `ThresholdsConfig(...)` 构造（已预检全仓 `tests/` 仅调用无参 `ThresholdsConfig()`）。
  2. **不要修改** `scoring.py:161` 的生产评分公式（`/ 0.40` 与 `log1p(500.0)` 保持不变，零破坏既有评分单测）。经测算，验证档配置 `marginal_capacity_spread_pct=0.005`、`min_handoff_net_spread_pct=0.010`、`net_spread_pct=0.020`、`tier_b_min_score=50.0`、`tier_a_min_score=65.0` 时，2.5% 健康候选（`$500` trial / `$1,000` optimal）自然得分 `64–77`，可顺畅进入 `TIER_B` 与 `TIER_A`。
- **TDD 检查**：
  - [ ] RED：
    1. 测试 `ThresholdsConfig(net_spread_pct=0.04, min_handoff_net_spread_pct=0.03, marginal_capacity_spread_pct=0.05)` 抛出 `ValidationError`；
    2. 测试 `ThresholdsConfig(net_spread_pct=0.02, min_handoff_net_spread_pct=0.03, marginal_capacity_spread_pct=0.005)` 抛出 `ValidationError`；
    3. 在 `test_cycle_stability_and_scoring.py` 中使用验证档阈值（`marginal_capacity_spread_pct=0.005`, `min_handoff_net_spread_pct=0.01`, `net_spread_pct=0.02`, `min_net_profit_usd=2.0`, `tier_a_min_profit_usd=5.0`, `tier_b_min_score=50.0`, `tier_a_min_score=65.0`），对 2.5% 健康多跳候选调用 `compute_capacity_profile` + `score_and_classify_candidate`，断言 `optimal_size_usd > 0`、`score >= 65.0` 且 `tier == "TIER_A_TRIAL_EXEC"`（而带软风险或低分者进入 `TIER_B_AI_AUDIT_FIRST`）。
  - [ ] GREEN：实现并通过 targeted pytest。

---

### Task 3 [D3 / P0]：薄池 V 形剧烈抖动护栏（拦截 RIVER 类脏报价，绝不误杀 LUNA 式单调暴跌）
- **修改文件**：
  - `src/arb_monitor/config.py`
  - `src/arb_monitor/engine/sanity_guard.py`
  - `src/arb_monitor/pipeline.py`
- **测试文件**：`tests/unit/test_dynamic_mapping_and_sanity_guard.py`
- **线上证据**：RIVER（Base→BSC，`pancakeswap:8453` 池 `liq=$8.8k`）3 分钟内报价 `0.9891 → 0.5584 → 0.7891`（`-43.5%` 后立刻反弹 `+41.3%`），以 `score=74.67` 距 `TIER_A=75` 仅差 0.33 分。
- **关键设计约束（防止误杀真实黑天鹅）**：
  - 真实黑天鹅暴跌（如 LUNA `1.00 → 0.70 → 0.50`）是**同向单调移动**，**绝对不能**被本护栏误判隔离！
  - RIVER 类薄池脏报价的特征是**非单调 V 形 / 倒 V 形往返剧烈跳变**（连续观察中出现**异号**剧烈跳动，且两侧单步变化幅度均超过阈值，发生在中小流动性 DEX 池上）。
- **契约要求**：
  1. 在 `ThresholdsConfig` 新增向后兼容字段：
     - `enable_pool_price_stability_guard: bool = True`
     - `pool_stability_window_s: float = 360.0`（6 分钟滚动窗口）
     - `pool_stability_reversal_pct: float = 0.20`（20% 单步变动幅度）
     - `pool_stability_exempt_liquidity_usd: float = 100_000.0`（流动性 `>= $100k` 的深池免于薄池 V 形误判）
  2. 在 `src/arb_monitor/engine/sanity_guard.py` 实现纯状态工具类 `PoolPriceStabilityTracker`：
     - 维护 `dict[tuple[str, str, str], deque[tuple[datetime, float]]]`，键为 `(chain_id, venue_name.lower(), pool_or_pair.lower())`；
     - 提供方法 `record_and_detect_unstable(quotes: Sequence[CoarseQuote], *, now_ts: datetime, window_s: float = 360.0, reversal_pct: float = 0.20, exempt_liquidity_usd: float = 100_000.0) -> set[tuple[str, str, str]]`：
       - 仅针对 `quote.venue_type == "DEX"` 且 `quote.chain_id` 非空、`quote.price_usd > 0` 的报价记录 `(now_ts, quote.price_usd)` 并裁剪早于 `now_ts - window_s` 的旧点（同池同时间戳去重，每池最多保留 20 点）；
       - 若当前 `quote.liquidity_usd is not None and quote.liquidity_usd >= exempt_liquidity_usd`，不判定为薄池抖动；
       - 否则检查该池窗内价格序列 `p[0..k-1]`（`k >= 3`）：若存在连续三点 `(p0, p1, p2)` 满足 `r1 = (p1 - p0) / p0` 与 `r2 = (p2 - p1) / p1` **异号**（`r1 * r2 < 0`）且 `abs(r1) >= reversal_pct` 且 `abs(r2) >= reversal_pct`，则将该池键加入返回集合（标记不稳定）；
       - 纯单调变动（如 `1.00 → 0.70 → 0.50`，`r1=-0.30, r2=-0.286`，`r1 * r2 > 0`）**不触发**。
  3. 在 `MonitorPipeline`（`src/arb_monitor/pipeline.py`）接入 `self._pool_stability_tracker = PoolPriceStabilityTracker()`：
     - 每轮 Stage 1 清洗后调用 `unstable_pools = self._pool_stability_tracker.record_and_detect_unstable(...)`（当 `thresholds.enable_pool_price_stability_guard` 为 True）；
     - 在 Stage 2 构建 `dislocation_flags` 时，若该 `CandidatePath` 任一 `DEX_SWAP` 腿引用的池键命中 `unstable_pools`，追加 `"UNSTABLE_THIN_POOL_QUOTE"` 到 `dislocation_flags`（由 `scoring.py:206` 自动归入 `QUARANTINED`，保留完整审计记录、严禁升入 `TIER_A`/`TIER_B` 或进入 paper）。
- **TDD 检查**：
  - [ ] RED：
    1. 回放 RIVER 3 轮价格（`0.9891 → 0.5584 → 0.7891`，`liquidity_usd=8800` 及 `40000`）→ 断言命中 `unstable_pools`，路径获得 `"UNSTABLE_THIN_POOL_QUOTE"` 并分类为 `QUARANTINED`；
    2. 回放 LUNA 式单调暴跌（`1.00 → 0.70 → 0.50`，`liquidity_usd=40000`）→ 断言**不命中** `unstable_pools`；
    3. 深池（`liquidity_usd=250000`）即使剧烈反弹 → 断言因超过 `exempt_liquidity_usd` **不误杀**。
  - [ ] GREEN：实现并通过 `test_dynamic_mapping_and_sanity_guard.py`。

---

### Task 4 [D4 / P1]：持续性静态偏离护栏（防 VANA 类多小时同名异合约/不可互通假机会误升 `TIER_A`）
- **修改文件**：`src/arb_monitor/config.py`、`src/arb_monitor/engine/scoring.py`
- **测试文件**：`tests/unit/test_cycle_stability_and_scoring.py`
- **线上证据**：VANA 在 Binance 恒高于 Uniswap/Aerodrome `8%–14%` 且持续数小时不收口。（注：线上 `asset_mapping.parquet` 中 VANA 合约核查由运维在服务器执行；本 Task 落地通用确定性代码护栏。）
- **契约要求**：
  1. 在 `ThresholdsConfig` 新增向后兼容字段：
     - `persistent_dislocation_min_minutes: int = 60`
     - `persistent_dislocation_max_abs_decay_slope: float = 0.001`
     - `persistent_dislocation_min_spread_pct: float = 0.05`
  2. 在 `src/arb_monitor/engine/scoring.py:score_and_classify_candidate()` 中：
     - 当 `stability.consecutive_duration_min >= thresholds.persistent_dislocation_min_minutes` 且 `abs(stability.decay_slope_10m) <= thresholds.persistent_dislocation_max_abs_decay_slope` 且 `trigger_net_spread_pct >= thresholds.persistent_dislocation_min_spread_pct` 时：
       - 向 `execution_risk_flags` 追加 `"PERSISTENT_STATIC_DISLOCATION"`；
       - 向 `downstream_checks` 追加 `"verify_token_contract_and_cross_venue_bridgeability_for_persistent_gap"`；
       - 在 `TIER_A_TRIAL_EXEC` 判定条件中增加 `"PERSISTENT_STATIC_DISLOCATION" not in execution_risk_flags`，使其最多进入 `TIER_B_AI_AUDIT_FIRST`（强制经过 AI 与人工核对合约/充提真伪），绝不自动晋升 `TIER_A`。
- **TDD 检查**：
  - [ ] RED：构造原本满足全部 `TIER_A` 条件（25% 净价差、`score > 80`、钱包已验证）但 `consecutive_duration_min=65`、`decay_slope_10m=0.0` 的候选，断言 `"PERSISTENT_STATIC_DISLOCATION"` 存在且 `tier == "TIER_B_AI_AUDIT_FIRST"`（非 `TIER_A`）；同时断言 `consecutive_duration_min=5` 的正常新发错价仍晋升 `TIER_A`。
  - [ ] GREEN：实现并通过 `test_cycle_stability_and_scoring.py`。

---

### Task 5 [D5 / D6 / D7 / P2]：容量曲线落盘、调用失败遥测透明化、Paper 钱包验证细分
- **修改文件**：
  - **D7**：`src/arb_monitor/models/handoff.py`、`src/arb_monitor/engine/scoring.py`
  - **D6**：`src/arb_monitor/collectors/base.py`、`src/arb_monitor/models/handoff.py`、`src/arb_monitor/storage/sink.py`、`src/arb_monitor/pipeline.py`、`src/arb_monitor/diagnostics/report.py`
  - **D5**：`src/arb_monitor/paper/models.py`、`src/arb_monitor/paper/storage.py`、`src/arb_monitor/paper/simulator.py`、`src/arb_monitor/paper/report.py`
- **测试文件**：
  - `tests/unit/test_failure_attribution_and_schema_evolution.py`
  - `tests/unit/test_m1_diagnostics_cli.py`
  - `tests/unit/test_paper_drift_simulator.py`
  - `tests/unit/test_paper_cli_and_report.py`
- **契约要求**：
  1. **D7（容量阶梯曲线落盘，零顶层 Parquet schema 变更）**：
     - 在 `ExecutionCandidatePacket`（`models/handoff.py`）增加可选字段：`capacity: CapacityProfile | None = None`（从 `arb_monitor.models.analysis` 导入 `CapacityProfile`；默认 `None` 保证历史 `packet_json` 100% 兼容反序列化）；
     - 在 `scoring.py:build_execution_candidate_packet()` 中将传入的 `capacity=capacity` 写入返回的 `ExecutionCandidatePacket`；
     - 序列化后 `json.loads(packet_json)["capacity"]["simulations"]` 完整保留 `$100–$5,000` 每档的 `capital_usd`、`feasible`、`net_spread_pct`、`net_profit_usd`、`infeasible_reason`。
  2. **D6（`collector_call_failed` 遥测透明化，不污染 M1 `error_cycle_ratio`）**：
     - 在 `AbstractBaseCollector`（`collectors/base.py`）新增 `self.cycle_call_failed_count: int = 0`，在 `reset_cycle_rate_limit_counters()`（或周期重置处）清零；在 `_call_with_partition_guards_result` 中当 `_should_record_breaker_failure(exc)` 为真且 `cooldown_s is None`（即记录 `"collector_call_failed"` 日志分支）时 `self.cycle_call_failed_count += 1`；
     - 在 `CycleTelemetryRecord` 增加 `collector_call_failed_count: int = 0`，在 `CYCLE_TELEMETRY_ARROW_SCHEMA` 增加 `pa.field("collector_call_failed_count", pa.int32(), nullable=False)`（依赖已有 `union_by_name=True` + `_missing_field_projection` 自动将历史 Parquet 缺省为 `0`），在 `pipeline.py` 汇总并写入；
     - 在 `ShadowRunReport` 增加 `total_collector_call_failed_count: int = 0`、`call_failed_cycles: int = 0` 并在 Markdown 表中紧邻 `Total Collector 429s / Cooldowns` 展示，**不改变** `error_cycle_ratio` 计算口径。
  3. **D5（Paper 报告区分钱包已验证 vs 未验证腿，如 `aster`）**：
     - 在 `PaperTradeRecord` 增加 `wallet_status_verified: bool | None = None`；
     - 在 `PAPER_TRADES_ARROW_SCHEMA` 增加 `pa.field("wallet_status_verified", pa.bool_(), nullable=True)`（必须 `nullable=True`，确保旧 Parquet 分区读取为 `None` 而非误判为 `False`！）；
     - 在 `PaperDriftSimulator` 构建 `PaperTradeRecord` 时写入 `wallet_status_verified=bool(packet.wallet_status_verified)`；
     - 在 `PaperDriftReport` 增加 `verified_wallet_trades: int = 0`、`unverified_wallet_trades: int = 0`（`None` 记作 unknown 不计入 unverified）并在 Markdown 汇总表展示。
- **TDD 检查**：
  - [ ] RED：
    1. 断言 `ExecutionCandidatePacket` 序列化 JSON 后 `data["capacity"]["simulations"]` 非空且历史无 `capacity` 键的旧 JSON 仍可 `model_validate_json`；
    2. 模拟一次非 429 的 `collector_call_failed` 异常，断言 `cycle_call_failed_count == 1`，写入新 Parquet 后与不含该列的旧 Parquet 混合读取 0 错误且报告正确汇总；
    3. 模拟 `wallet_status_verified=False`（如 aster 路径）与 `True` 的 paper 交易各 1 笔，以及不含该列的旧 Parquet 1 笔混合读取，断言 `verified_wallet_trades == 1`、`unverified_wallet_trades == 1` 且读取 0 错误。
  - [ ] GREEN：实现并通过全部相关单测。

---

### Task 6：双轨示例配置模板（`validation` vs `production`）与配置自检测试
- **新增 / 修改文件**：
  - 新增：`config/profiles/validation.example.yaml`（常态小价差功能与漂移验证档，`data_dir: "data/validation"`）
  - 新增：`config/profiles/production.example.yaml`（20% 高空间异常生产值守档，`data_dir: "data"`）
  - 修改：`config/settings.example.yaml`（将 `min_dex_liquidity_usd` 同步更新为 `50000.0`，保持生产 20% 阈值、`enable_zerox: false`、`symbol_denylist: ["SNDKB"]`）
- **新增测试**：在 `tests/unit/test_phase2_models_and_config.py` 新增配置模板校验测试。
- **两份模板关键参数契约**：
  - **`config/profiles/validation.example.yaml`**：
    - 继承 `config/settings.example.yaml` 的 venues / 7 chains / proxies / aggregators（`enable_zerox: false`）/ scheduler（`enable_two_stage_dex_probing: true`）；
    - `storage.data_dir: "data/validation"`；
    - `thresholds`：
      - `symbol_denylist: ["SNDKB"]`
      - `min_dex_liquidity_usd: 30000.0`、`min_volume_24h_usd: 20000.0`
      - `coarse_spread_pct: 0.015`、`multihop_coarse_spread_pct: 0.010`
      - `min_handoff_net_spread_pct: 0.010`、`net_spread_pct: 0.020`、`marginal_capacity_spread_pct: 0.005`
      - `min_projected_arrival_spread_pct: 0.003`
      - `trial_capital_usd: 500.0`、`min_net_profit_usd: 2.0`、`tier_a_min_profit_usd: 5.0`
      - `tier_b_min_score: 50.0`、`tier_a_min_score: 65.0`
      - `max_stage2_candidates_per_cycle: 40`
  - **`config/profiles/production.example.yaml`**：
    - `storage.data_dir: "data"`；
    - `thresholds`：
      - `symbol_denylist: ["SNDKB"]`
      - `min_dex_liquidity_usd: 50000.0`、`min_volume_24h_usd: 20000.0`
      - `coarse_spread_pct: 0.15`、`multihop_coarse_spread_pct: 0.12`
      - `min_handoff_net_spread_pct: 0.15`、`net_spread_pct: 0.20`、`marginal_capacity_spread_pct: 0.05`
      - `min_projected_arrival_spread_pct: 0.05`
      - `trial_capital_usd: 500.0`、`min_net_profit_usd: 25.0`、`tier_a_min_profit_usd: 35.0`
      - `tier_b_min_score: 60.0`、`tier_a_min_score: 75.0`
      - `max_stage2_candidates_per_cycle: 40`
  - **安全检查**：所有密钥字段均为 `null`，不得出现真实 Key 或代理密码。
- **TDD 检查**：
  - [ ] RED：编写测试加载 `config/settings.example.yaml`、`config/profiles/validation.example.yaml`、`config/profiles/production.example.yaml`，断言均通过 `AppSettings.from_yaml()`，满足 `marginal <= min_handoff <= net_spread`，`validation.storage.data_dir != production.storage.data_dir`，`enable_zerox is False`，且所有敏感密钥字段为 `None`。
  - [ ] GREEN：创建模板并通过测试。

---

### Task 7 [M3-B]：离线确定性黑天鹅回放测试套件（20% 生产配置压测）
- **新增文件**：`tests/integration/test_black_swan_replay.py`
- **目标**：在**精确加载 `config/profiles/production.example.yaml`（20% 生产配置）**且零网络调用的条件下，验证 5 类典型黑天鹅/异常场景的行为完全符合预期：
  - **S1（真实大所小币 35% 可执行断层）**：大所充提正常（`wallet_status_verified=True`）、双边充足 15m 成交额、连续 `>= 2` 轮稳定、无硬/软安全标记 → 晋升 `TIER_A_TRIAL_EXEC`，`packet.capacity` 非空且包含 `$100–$5,000` 阶梯明细，`packet.legs` 与 `packet.trial_legs` 均非空；
  - **S2（LUNA 式死亡螺旋急跌）**：当前净价差 35%，但 `decay_slope_10m = -0.08/min`、在途 `300s`（`projected_arrival_spread_pct = -0.05 < 0.05`）→ 触发 `LATENCY_DECAY_RISK`，**阻止自动晋升 `TIER_A_TRIAL_EXEC`**（降级至 `TIER_B_AI_AUDIT_FIRST`），且确认单调下跌价格序列**不会被 D3 V 形抖动护栏误杀为 `QUARANTINED`**；
  - **S3（危机中合约暂停转账 / 高税蜜罐）**：`TRANSFER_PAUSABLE` 或 `HONEYPOT` → 硬拒 `REJECTED`，`hard_reject_passed is False`；
  - **S4（跨链桥拥堵超时）**：`bridge_latency_exceeded` / `total_path_latency_exceeded` → 硬拒 `REJECTED`；
  - **S5（代币化股票 8× 单位错配 + RIVER 薄池 V 形闪崩）**：分别触发 `TOKENIZED_STOCK_UNIT_MISMATCH` / `CORP_ACTION_SPLIT_SUSPECT` 与 `UNSTABLE_THIN_POOL_QUOTE`，全部落入 `QUARANTINED`，严禁进入 `TIER_A`/`TIER_B`。
- **TDD 检查**：
  - [ ] RED → GREEN：编写并 100% 通过 `tests/integration/test_black_swan_replay.py`。

---

### 1.8 本地验收与交付门禁（`agy-b` 完成标准）

全部 Tasks 1–7 完成后，必须在本地依次运行以下命令并确认全绿：

```powershell
$env:PYTHONPATH="E:/arbitrage/src"

# 1. 全量 pytest（0 failed, 0 skipped）
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m pytest -q -p no:cacheprovider --basetemp=E:/arbitrage/.tmp-pytest

# 2. 离线 preflight（同时校验 validation 与 production 两套模板）
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/profiles/production.example.yaml --offline --json --required-venues binance
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.diagnostics.preflight --config config/profiles/validation.example.yaml --offline --json --required-venues binance

# 3. 离线多跳 dry-run 冒烟（确认生产配置 50k 池深下回放无回归）
& "C:\Users\Administrator\miniconda3\envs\alpha311\python.exe" -m arb_monitor.main --once --dry-run --config config/profiles/production.example.yaml --fixture-bundle tests/fixtures/recorded_multihop_bundle.json --data-dir .tmp-pytest/post_m1_dryrun
```

建议 commit message：
```text
feat(post-m1): fix D1-D7 hardening gaps, add dual-track profile templates, and add M3-B black-swan replay suite
```

---

## 2. 阶段 2（M3-A）：服务器常态小价差功能与漂移验证冲刺（人工运维阶段，Out-of-Scope for `agy-b`）

> 在 `agy-b` 的 PR/commit 验收合并并部署至 `43.173.122.28` 后执行。

### 2.1 部署前运维准备
1. 服务器 `.env` 安全配置只读 `ARB_MONITOR__LLM__API_KEY`、`ARB_MONITOR__LLM__MODEL`（及可选 Tavily Key）、Telegram / Feishu Webhook，用 `preflight --json` 验证零明文泄露；
2. 用 DuckDB 核查线上 `data/mapping/asset_mapping.parquet` 中 `VANA` 的 `(chain_id, contract_address)` 与来源，若为同名异合约则纳入修复或 `canonical_id_denylist`；
3. 复制 `config/profiles/validation.example.yaml` 为服务器验证配置（保留 `binance -> http://127.0.0.1:7897`、其余 `direct` 的代理路由），数据目录严格指向 `data/validation/`。

### 2.2 并行验证运行方式（24–72h 隔离窗口）
1. 启动验证档 `arb-monitor`（写 `data/validation/`，绝不触碰生产 `data/`）；
2. 同时（或分两段各 24h）启动两组只读 `arb-paper` 消费 `data/validation/handoff/latest_candidates.json`：
   - **Trial 组**：`--tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST --capital-mode trial --data-dir data/validation/paper_trial`
   - **Optimal 组**：`--tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST --capital-mode optimal --data-dir data/validation/paper_optimal`
3. 专门导出并复盘本次窗内 `drift_bps < -200`（类似 Phase A 的 3 笔 ACT `-775 ~ -788 bps`）的逐笔明细，校准 `leg_slippage_guard_bps` 与按路由 `max_wait_s`。

### 2.3 M3-A 签收门禁（输出 `reports/m3a_validation_calibration_<date>.md`）
1. `TIER_B_AI_AUDIT_FIRST >= 1` 且 `TIER_A_TRIAL_EXEC >= 1` 实网触发；
2. `AIAnalyst` 实网调用 `>= 1` 次且 Webhook 卡片送达 `>= 1` 次；
3. 累计完成 `>= 30` 笔（目标 `50` 笔）实网 paper 交易，覆盖 `>= 3` 种路由类型（含 `MULTI_HOP`）及 `trial`/`optimal` 双资金模式；
4. `exit_feasible >= 95%`，抽检 **0 笔**来自 D3 薄池噪声或 D4 错配映射；
5. 按路由产出 `p10 / p50 / mean / p90` 漂移包络与 `exit_quote_rtt_ms`，量化证明尾部滑点远小于 20% 生产安全垫。

---

## 3. 阶段 3（M2 运维闭环）：切回 20% 生产静默值守与 7 天签收（人工运维阶段）

1. M3-A 签收后，服务器切回 `production`（20%）配置与 `data_dir: data`，`arb-paper` 订阅 `--tiers TIER_A_TRIAL_EXEC,TIER_B_AI_AUDIT_FIRST --capital-mode optimal`（平静期 0 笔为正常稳态），`pm2 save` 持久化；
2. 配置每日 cron 压缩历史分区：
   ```bash
   PYTHONPATH=src ./.venv/bin/python -m arb_monitor.storage.compaction --data-dir data --json
   ```
3. 演练 `ops.health` 告警（`< 5m` 送达），连续运行 **7 天**完成 M2 无人值守运维签收。

---

## 4. 阶段 4（M3.5）：大平台小币种扩容蓝图（后续独立迭代）

| 波次 | 扩容目标 | 关键工程动作 | 24h 影子验收门禁 |
| :--- | :--- | :--- | :--- |
| **Wave 1** | 激活 **OKX**（`okx: enabled=true`） | 配置只读 Key/Secret/Passphrase 与代理路由；验证 `fetch_currencies` 实时充提；解锁 Binance↔OKX 直连与多跳 | OKX 可执行率可验证；0 假映射；regular p95 `< 50s`；error_cycle `<= 2%` |
| **Wave 2** | 新增 **Bybit** + **Bitget** | 新增 `CEXVenueConfig` 与只读凭据注入；强化 Stage 0 大所长尾小币官方合约映射；`max_stage2_candidates_per_cycle` 视余量扩至 `60–80` | 3–4 家大所齐活；单所故障隔离；regular p95 `< 85s`；429/冷却率受控 |
| **Wave 3** | 按需评估 **Gate** + 高空间充提即时复检 | Gate 配合高成交额下限与 D4 持续偏离护栏评估；对 `>= 15%` 候选在 Stage 2/3 触发单币种实时充提状态复检 | 无垃圾币刷屏；regular p95 `< 100s` |

---

## 5. 阶段 5（M4）：独立执行仓与分级实盘衔接边界

- **`E:/arbitrage` 永久保持只读**；独立执行仓库仅消费 `GET /api/v1/candidates/top` / `latest_candidates.json`。
- 采用 **AI 尽调 + 人工确认（Human-in-the-Loop）+ `$100` 试单原子执行**起步，隔离热钱包与白名单提币地址，完成 `>= 2` 种路由（含多跳）零卡单实盘闭环后，按 D7 真实容量曲线分级放大至 `$500–$5,000`。
