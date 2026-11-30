# Phase 3 M2 Hardening (Batch-1) & M3 Paper-Execution Drift Simulator — TDD Spec & Implementation Plan

> **Date**: `2026-11-30`
> **Repository**: `gorgonheart/arb-monitor`
> **Execution Rule**: Execute Tasks 1–5 strictly in order via TDD (`RED -> minimal implementation -> targeted pytest -> full pytest + offline smoke -> commit`). Work in an isolated branch/worktree; **DO NOT** touch or restart the live `pm2 arb-monitor` process on `43.173.122.28`.

## Global Constraints

- **Read-Only Invariant (Mandatory for M2 & M3)**: Zero private keys, zero wallet signing, zero `create_order` / `withdraw` / swap broadcast calls anywhere in `src/arb_monitor/` (including `src/arb_monitor/paper/`).
- **Zero Environment Mutation**: Never run `pip install` during execution or tests. Updates to `pyproject.toml` are declarative for fresh deployments.
- **Zero Secret Leakage**: Never log API keys, proxy credentials, or webhook URLs.
- **Zero Parquet Regression**: Existing Hive partitions lacking newly added `cycle_telemetry` columns MUST remain readable alongside new Parquet files in the same `dt=` directory via `union_by_name=True` and deterministic default projection.
- **Zero Offline Replay Regression**: `tests/fixtures/recorded_market_bundle.json` and `recorded_multihop_bundle.json` `--dry-run` must stay 100% deterministic and green.

## Review Focus (Must Be Pinned by Tests)

1. **0x Read-Only `/price` Semantics** — 0x v2 must query `/swap/allowance-holder/price` (not `/quote`), omit `taker` when unset, treat `liquidityAvailable: false` as `no_route` and fall through to KyberSwap/LI.FI without blacking out the chain.
2. **Concurrent Failure Attribution Isolation** — Failure reasons MUST travel via return tuple `tuple[T | None, FetchFailureReason | None]`, NEVER via a mutable instance attribute that concurrent `asyncio.gather` calls can overwrite. Multi-provider fallthrough (0x -> KyberSwap -> LI.FI) must apply precedence `rate_limited > circuit_open > timeout > transport > http_5xx > parse > no_route`.
3. **Mixed-Schema Parquet Partition Compatibility** — A `dt=` directory containing one legacy `cycle_telemetry` Parquet file (without the 3 new 429 columns) AND one new file (with them) MUST query cleanly in `DuckDBRepository` and `diagnostics/report.py` with missing columns defaulted to `0`.
4. **Two-Stage Anchor Probing Zero Signal Drift** — For all viable routes (including `$100` micro-pool arbs and `min_withdraw_usd > $500` routes), `enable_two_stage_dex_probing=True` MUST produce bit-identical `handoff_tier`, `actionability_score`, `optimal_capital_usd`, `expected_net_profit_usd`, and `max_leg_price_impact_pct` compared to `enable_two_stage_dex_probing=False`, while cutting DEX quote calls by `>= 50%` on noisy universes.
5. **M3 Paper-Trade Transit Fidelity & Read-Only Boundary** — `PaperDriftSimulator` MUST lock entry leg(s) at `t0`, await exact settlement `estimated_seconds` (injectable sleep), re-fetch live exit orderbook / DEX ladder at `t_exit` using `q_arrived`, record negative/positive `drift_bps` accurately, handle exit `quote_rate_limited` cleanly (`exit_feasible=False, win=False`), and deduplicate concurrent identical `path_signature`s.

---

### Task 1: M2-P0/P1 Operational & Dependency Hardening (0x `/price`, `pyproject.toml`/`ccxt`, `report.py` `ts`-Ordering)

**Files:**
- Modify: `src/arb_monitor/collectors/dex_quote.py`
- Modify: `src/arb_monitor/collectors/cex_ccxt.py`
- Modify: `src/arb_monitor/diagnostics/report.py`
- Modify: `config/settings.example.yaml`, `pyproject.toml`
- Modify Tests:
  - `tests/unit/test_multisource_dex_quotes_and_amm_fallback.py`
  - `tests/unit/test_models_and_chain_normalizer.py`
  - `tests/unit/test_m1_diagnostics_cli.py`

**Contracts:**
1. **0x `/price` Endpoint (`dex_quote.py`)**:
   - Switch URL from `{self.zerox_base_url}/swap/allowance-holder/quote` to `{self.zerox_base_url}/swap/allowance-holder/price`.
   - Build `params` without `"taker"` by default; only include `"taker": self.zerox_taker_address` when `self.zerox_taker_address` is explicitly configured and non-empty.
   - If response JSON contains `payload.get("liquidityAvailable") is False` or missing/non-positive `buyAmount`, treat as no-route and fall through to KyberSwap / LI.FI.
2. **Dependencies & CCXT `gate` Compatibility (`pyproject.toml`, `config/settings.example.yaml`, `cex_ccxt.py`)**:
   - Declare missing runtime packages in `pyproject.toml` `[project.dependencies]`: `rich>=13.0`, `fastapi>=0.110`, `uvicorn[standard]>=0.29`, `python-dotenv>=1.0`, and constrain `ccxt>=4.0,<5.0`.
   - Update `gate` entry in `config/settings.example.yaml` from `ccxt_id: "gateio"` to `ccxt_id: "gate"`.
   - In `CEXCollector._build_ccxt_client(cfg)`: resolve `exchange_cls = getattr(ccxt_async, cfg.ccxt_id, None)`; if `None` and `cfg.ccxt_id == "gateio"`, fall back to `getattr(ccxt_async, "gate")` so existing user YAML files keep working on both `ccxt 4.5.53` and `4.5.94+`.
3. **Restart-Safe `ts` Ordering (`diagnostics/report.py`)**:
   - Audit all SQL / Polars queries over `cycle_telemetry` in `report.py` to ensure ordering, span calculation, and gap checks sort strictly by `ts ASC` (never `cycle_number`).

- [ ] **Step 1 (RED): Write failing tests**
  - `test_zerox_uses_readonly_price_endpoint_optional_taker_and_liquidity_available_fallthrough`: assert request hits `/swap/allowance-holder/price`, omits `taker` when `zerox_taker_address=None`, and falls through to KyberSwap when `liquidityAvailable: false`.
  - `test_ccxt_gateio_alias_falls_back_to_gate_when_missing`: monkeypatch `ccxt_async` without `gateio` attribute and assert `CEXCollector._build_ccxt_client(CEXVenueConfig(id="gate", ccxt_id="gateio"))` resolves `ccxt_async.gate`.
  - `test_shadow_run_report_handles_restarted_duplicate_cycle_numbers_in_same_partition`: write 10 telemetry rows across 2 restarts (`cycle_number` 1..5 at `t0..t0+4m`, then 1..5 at `t0+10m..t0+14m`) into one `dt=` partition and assert total cycles == `10`, accurate `span_hours`, and accurate p50/p95.
  - Update `tests/unit/test_models_and_chain_normalizer.py` assertion `gate_cfg.ccxt_id == "gate"` and verify `pyproject.toml` declares `rich`, `fastapi`, `uvicorn`, `python-dotenv`.
- [ ] **Step 2: Run targeted pytest to confirm RED.**
- [ ] **Step 3 (GREEN): Implement contracts cleanly.**
- [ ] **Step 4: Run targeted + full pytest to confirm GREEN.**
- [ ] **Step 5: Commit (`fix(m2): switch 0x to /price, harden ccxt gate & pyproject deps, and ensure ts-ordered reports`).**

---

### Task 2: M2-Item 5 — Stateless Failure Attribution, Telemetry Counters & Schema-Safe DuckDB Union

**Files:**
- Modify: `src/arb_monitor/collectors/base.py`, `src/arb_monitor/collectors/dex_quote.py`, `src/arb_monitor/collectors/bridge_lifi.py`
- Modify: `src/arb_monitor/engine/edge_cache.py`, `src/arb_monitor/engine/multihop_sim.py`
- Modify: `src/arb_monitor/storage/sink.py`, `src/arb_monitor/storage/repository.py`
- Modify: `src/arb_monitor/pipeline.py`, `src/arb_monitor/diagnostics/report.py`
- Create Test: `tests/unit/test_failure_attribution_and_schema_evolution.py`

**Contracts:**
1. **`collectors/base.py`**:
   - Define `FetchFailureReason = Literal["rate_limited", "circuit_open", "timeout", "transport", "http_5xx", "no_route", "parse"]` and helper `merge_failure_reasons(reasons: Sequence[FetchFailureReason | None]) -> FetchFailureReason | None` enforcing strict precedence:
     `rate_limited > circuit_open > timeout > transport > http_5xx > parse > no_route`.
   - Add per-cycle counters on `AbstractBaseCollector`: `cycle_429_count: int = 0`, `cycle_cooldown_count: int = 0`, and `reset_cycle_telemetry_counters() -> None`.
   - Implement:
     - `async def _call_with_partition_guards_result(self, partition_key: str | None, op_name: str, coro_factory: Callable[[], Awaitable[T]]) -> tuple[T | None, FetchFailureReason | None]`
     - `async def _get_json_with_reason(...) -> tuple[Any | None, FetchFailureReason | None]`
     - `async def _post_json_with_reason(...) -> tuple[Any | None, FetchFailureReason | None]`
   - Classification mapping:
     - Breaker open before call -> `(None, "circuit_open")` (increment `cycle_cooldown_count += 1`).
     - HTTP `429` or `ccxt.RateLimitExceeded` -> `(None, "rate_limited")` (increment `cycle_429_count += 1`).
     - `asyncio.TimeoutError` / `TimeoutError` -> `(None, "timeout")`.
     - `httpx.TransportError` / `ccxt.NetworkError` / `OSError` -> `(None, "transport")`.
     - HTTP `>= 500` -> `(None, "http_5xx")`.
     - Non-429 `4xx` -> `(None, "no_route")`.
     - JSON / decode error -> `(None, "parse")`.
   - Keep `_call_with_partition_guards`, `_get_json`, `_post_json` delegating to the `*_with_reason` methods and returning `res[0]`.
2. **`collectors/dex_quote.py` & `bridge_lifi.py`**:
   - Add `fetch_pair_ladder_with_reason(...) -> tuple[DexQuoteLadder | None, FetchFailureReason | None]` on `DexQuoteCollector` (collecting per-provider failure reasons across fallthroughs; if ladder succeeds with `>= 1` tier, return `(ladder, None)`; if all tiers/providers fail, return `(None, merge_failure_reasons(reasons))`). Keep `fetch_pair_ladder` returning `[0]`.
   - Add `fetch_bridge_ladder_with_reason(...) -> tuple[BridgeQuoteLadder | None, FetchFailureReason | None]` on `LifiBridgeCollector`. Keep `fetch_bridge_ladder` returning `[0]`.
3. **`engine/edge_cache.py` & `multihop_sim.py`**:
   - Add `dex_ladder_failures: dict[tuple[str, str, str], str] = Field(default_factory=dict)` and `bridge_ladder_failures: dict[tuple[str, str, str, str], str] = Field(default_factory=dict)` to `Stage2EdgeCache` and `ResolvedEdgeData` (copied in `to_resolved_edge_data()`).
   - In `simulate_multihop_path()`:
     - When `DEX_SWAP` ladder is missing (`None`), inspect `edge_data.dex_ladder_failures.get((chain_id, in_c, out_c))`:
       - `"rate_limited"` -> `"quote_rate_limited"`
       - `"circuit_open"` -> `"quote_circuit_open"`
       - `"timeout"` -> `"quote_timeout"`
       - `"transport"` / `"http_5xx"` -> `"quote_upstream_error"`
       - `"no_route"` / `None` -> `"insufficient_dex_liquidity"`
     - When `CROSSCHAIN_BRIDGE` ladder is missing (`None`), inspect `edge_data.bridge_ladder_failures.get(br_key)`:
       - `"rate_limited"` -> `"bridge_rate_limited"`
       - `"circuit_open"` -> `"bridge_circuit_open"`
       - `"timeout"` -> `"bridge_timeout"`
       - `"transport"` / `"http_5xx"` -> `"bridge_upstream_error"`
       - `"no_route"` / `None` -> `"no_bridge_route"`
4. **`storage/sink.py`, `storage/repository.py`, `pipeline.py`, `diagnostics/report.py`**:
   - Add `collector_429_count: int = 0`, `collector_cooldown_count: int = 0`, `rate_limited_edge_count: int = 0` to `CycleTelemetryRecord` and `CYCLE_TELEMETRY_ARROW_SCHEMA` (`pa.int32()`, nullable=False).
   - In `DuckDBRepository._open_table_connection()`:
     - Use `conn.read_parquet(file_paths, hive_partitioning=True, union_by_name=True).create_view(f"disk_{table_name}")`.
     - Inspect columns present in `disk_{table_name}` via `conn.execute(f"DESCRIBE disk_{table_name}").fetchall()`.
     - Build `disk_select_cols`: if `field.name` exists in `disk_cols`, select `field.name`; else project `CAST(0 AS INTEGER) AS {field.name}` for integer telemetry fields (or `CAST(NULL AS <sql_type>) AS {field.name}` for nullable fields).
   - In `MonitorPipeline.run_cycle()`: reset collector telemetry counters at cycle start, populate `dex_ladder_failures` / `bridge_ladder_failures` in `_prefetch_edge_cache()`, aggregate `collector_429_count`, `collector_cooldown_count`, and `rate_limited_edge_count` into `CycleTelemetryRecord`.
   - In `diagnostics/report.py`: surface `total_collector_429_count`, `total_collector_cooldown_count`, `rate_limited_cycles`, and `rate_limited_cycle_ratio` as dedicated operational metrics separate from `error_cycle_ratio` and market illiquidity.

- [ ] **Step 1 (RED): Write failing tests in `tests/unit/test_failure_attribution_and_schema_evolution.py`**
  - `test_dex_quote_fallthrough_preserves_rate_limited_over_no_route_and_never_clobbers_concurrent_tasks`: 0x hits 429 + Kyber returns 404 + LI.FI hits 429 -> `(None, "rate_limited")`; concurrent healthy token in same `asyncio.gather` returns `(ladder, None)`.
  - `test_multihop_sim_splits_quote_and_bridge_rate_limited_from_true_illiquidity`: verify `quote_rate_limited`, `quote_circuit_open`, `bridge_rate_limited`, and true `no_route` -> `insufficient_dex_liquidity` / `no_bridge_route`.
  - `test_duckdb_repository_reads_mixed_old_and_new_cycle_telemetry_schemas_in_same_partition`: write a legacy Parquet file missing the 3 new int32 columns + a new Parquet file with `collector_429_count=5` into `dt=2026-11-30`, then call `repo.query_cycle_telemetry()` and `generate_shadow_run_report()` -> assert both rows load, legacy row defaults to `0`, total `429` == `5`, zero DuckDB binder errors.
- [ ] **Step 2: Run targeted pytest to confirm RED.**
- [ ] **Step 3 (GREEN): Implement Task 2 across collectors, edge cache, simulator, storage, pipeline, and report.**
- [ ] **Step 4: Run targeted + full pytest to confirm GREEN.**
- [ ] **Step 5: Commit (`feat(observability): propagate stateless quote failure reasons, add 429 telemetry, and support union_by_name Parquet evolution`).**

---

### Task 3: M2-Item 4 — Two-Stage DEX Anchor Probing + Full-Ladder Golden Test

**Files:**
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Modify: `src/arb_monitor/pipeline.py`
- Create Test: `tests/unit/test_two_stage_dex_probing_golden.py`

**Contracts:**
1. **Config (`SchedulerConfig` in `config.py` & `config/settings.example.yaml`)**:
   - `enable_two_stage_dex_probing: bool = True`
   - `two_stage_probe_capital_usd: float = 500.0`
   - `two_stage_coarse_min_net_spread_pct: float = -0.02`
2. **Two-Stage Algorithm (`MonitorPipeline._prefetch_edge_cache()` / `run_cycle()`)**:
   - When `enable_two_stage_dex_probing` is `False`, execute the exact existing full-ladder fetch (`[100.0, 500.0, 5000.0, 5500.0]`).
   - When `enable_two_stage_dex_probing` is `True`:
     1. **Wave A (Single-Anchor Probe)**:
        - Compute required probe capital per DEX edge: default `probe_usd = two_stage_probe_capital_usd` (`500.0`).
        - **High `min_withdraw` Guard**: If any candidate path using this DEX edge has an `ONCHAIN_WITHDRAW` leg whose `min_amount_tokens * ref_price_usd > probe_usd`, automatically promote that path's DEX edges to fetch the full anchor set immediately (or probe at `min(max_ladder_usd, min_withdraw_usd)`) so high-minimum-withdrawal routes are never falsely rejected by `below_min_withdraw` at `$500`.
        - Fetch 1 anchor tier per non-promoted DEX edge (concurrently with CEX books, bridges, GoPlus).
     2. **Coarse Probe Gate**:
        - Run `simulate_multihop_path(probe_usd, path, probe_edge_data, ...)` for every candidate path.
        - A path **passes Wave A** if:
          - `sim.simulation.feasible` AND `sim.simulation.net_spread_pct >= two_stage_coarse_min_net_spread_pct` (`-2%` wide gate preserves `$100` micro-pool winners whose `$500` tier has higher slippage), **OR**
          - `sim.simulation.infeasible_reason == "below_min_withdraw"` (needs larger tier check).
     3. **Wave B (Full-Ladder Expansion)**:
        - Collect unique DEX edges belonging to Wave-A passing paths that only have 1 tier fetched so far; fetch the remaining anchors (`anchor_sizes` excluding the already-fetched probe tier), merge `DexQuoteTier`s sorted by `amount_in` into `cache.dex_ladders[d_key]`.
        - Run standard 6-tier `simulate_multihop_ladder()` across all paths. Ensure Wave-A rejected paths are never promoted to `TIER_A`/`TIER_B`/`WATCHLIST`.

- [ ] **Step 1 (RED): Write failing Golden Test in `tests/unit/test_two_stage_dex_probing_golden.py`**
  - Build a synthetic multi-path cycle containing:
    1. Viable `$100` micro-pool DEX-CEX arb (profitable at `$100`, slight `-0.5%` slippage at `$500`);
    2. Viable `$2,500` high-`min_withdraw` (`$1,200` min withdraw) CEX-DEX arb;
    3. Viable `$5,000` multi-hop arb;
    4. 15 negative-spread (`-5%` to `-12%`) noise DEX paths.
  - Run `MonitorPipeline.run_cycle()` twice on identical mock transport: once with `enable_two_stage_dex_probing=False` (baseline) and once with `enable_two_stage_dex_probing=True`.
  - Assert:
    - All passing/actionable `ExecutionCandidatePacket`s match baseline **identically** on `handoff_tier`, `actionability_score`, `optimal_capital_usd`, `expected_net_profit_usd`, `max_leg_price_impact_pct`;
    - Total DEX quote HTTP requests drop by **`>= 50%`** (`two_stage_calls <= 0.5 * baseline_calls`).
- [ ] **Step 2: Run targeted pytest to confirm RED.**
- [ ] **Step 3 (GREEN): Implement two-stage probing in `config.py`, `settings.example.yaml`, and `pipeline.py`.**
- [ ] **Step 4: Run targeted + full pytest to confirm GREEN.**
- [ ] **Step 5: Commit (`perf(stage2): add min_withdraw-safe two-stage DEX anchor probing with full-ladder golden test`).**

---

### Task 4: M3-Core — Read-Only Paper-Execution Drift Simulator Engine & Parquet Storage

**Files:**
- Create: `src/arb_monitor/paper/__init__.py`
- Create: `src/arb_monitor/paper/models.py`
- Create: `src/arb_monitor/paper/storage.py`
- Create: `src/arb_monitor/paper/simulator.py`
- Create Test: `tests/unit/test_paper_drift_simulator.py`

**Contracts:**
1. **`src/arb_monitor/paper/models.py`**:
   - `class PaperTradeLegEval(BaseModel)`: `step`, `kind`, `venue`, `chain_id`, `pair_or_route`, `phase: Literal["ENTRY_LOCKED", "TRANSIT", "EXIT_REQUOTED"]`, `in_amount`, `predicted_out_amount`, `realized_out_amount`, `fee_usd`, `estimated_seconds`, `status: str` (`"ok"` or infeasible reason).
   - `class PaperTradeRecord(BaseModel)`:
     - `trade_id: str`, `candidate_id: str`, `path_signature: str`, `route_type: RouteType`, `target_canonical_id: str`, `target_symbol: str`, `handoff_tier: HandoffTier`, `capital_mode: Literal["trial", "optimal"]`
     - `t0_ts: datetime`, `t_exit_ts: datetime`, `simulated_transit_s: float`, `capital_usd: float`
     - `predicted_net_spread_pct: float`, `predicted_net_profit_usd: float`
     - `realized_v_out_usd: float`, `realized_net_spread_pct: float`, `realized_net_profit_usd: float`
     - `drift_usd: float` (`realized_net_profit_usd - predicted_net_profit_usd`)
     - `drift_bps: float` (`(realized_net_spread_pct - predicted_net_spread_pct) * 10_000.0`)
     - `exit_feasible: bool`, `exit_infeasible_reason: str | None = None`, `win: bool` (`exit_feasible and realized_net_profit_usd > 0.0`)
     - `legs_json: str` (serialized `list[PaperTradeLegEval]`)
2. **`src/arb_monitor/paper/storage.py`**:
   - `PAPER_TRADES_ARROW_SCHEMA` matching `PaperTradeRecord`.
   - `class PaperTradeSink`: writes atomic Hive-partitioned Parquet (`{base_dir}/timeseries/paper_trades/dt=YYYY-MM-DD/part-{epoch_ms}-{seq}.parquet` via `.tmp` + `os.replace`).
   - `def query_paper_trades(base_dir: Path, *, hours: float | None = None) -> pl.DataFrame`: DuckDB read over `timeseries/paper_trades/**/*.parquet` with `hive_partitioning=True, union_by_name=True`, ordered by `t0_ts ASC`.
3. **`src/arb_monitor/paper/simulator.py`**:
   - `class PaperDriftSimulator`:
     - Constructor accepts `settings`, `chain_registry`, `cex_collectors: dict[str, CEXCollector]`, `dex_quote: DexQuoteCollector`, `sink: PaperTradeSink`, plus injectable `fetch_candidates_fn`, `sleep_fn=asyncio.sleep`, `clock=lambda: datetime.now(timezone.utc)`.
     - **Candidate Sources**:
       - HTTP mode: `GET {api_base_url}/api/v1/candidates/top?tiers={tiers}&limit={limit}` (`trust_env=False`).
       - File mode: read `data/handoff/latest_candidates.json` (`HandoffCycleSnapshot`), filter `handoff_tier in allowed_tiers`.
     - **Deduplication & Concurrency**:
       - `in_flight_signatures: set[str]`, `last_traded_at: dict[str, datetime]`, `min_repeat_interval_s: float = 300.0`, `max_concurrent_trades: int = 5`.
     - **Transit Splitting & `t_exit` Re-Quoting (`execute_paper_trade(packet)`)**:
       - Select leg list: `packet.trial_legs` if `capital_mode == "trial"` and `packet.trial_legs` non-empty (with `capital_usd = packet.recommended_trial_capital_usd`), else `packet.legs` (with `capital_usd = packet.optimal_capital_usd`).
       - Locate first settlement leg (`kind in {"ONCHAIN_WITHDRAW", "ONCHAIN_DEPOSIT", "ONCHAIN_TRANSFER", "CROSSCHAIN_BRIDGE"}`):
         - Legs before settlement = `ENTRY_LOCKED` (preserve `expected_out_amount` & `fee_usd` from `t0`).
         - Settlement legs = `TRANSIT` (sum `estimated_seconds` -> `transit_wait_s`, capped by `max_wait_s: int = 900`; preserve `expected_out_amount` & `fee_usd`).
         - Legs after settlement = `EXIT_REQUOTED`.
         - If a path has **no** settlement legs (atomic / same-venue), lock leg 0 as `ENTRY_LOCKED`, wait `atomic_reaction_delay_s: float = 3.0`, and mark remaining legs as `EXIT_REQUOTED`.
       - `await self._sleep_fn(transit_wait_s)`.
       - At `t_exit`: for each `EXIT_REQUOTED` leg, re-fetch live liquidity using the exact arrived amount `current_amount`:
         - `CEX_SPOT_SELL` / `CEX_SPOT_BUY`: call `cex_collector.fetch_raw_orderbook_and_vol15m(...)` and walk bids/asks (`_walk_bids_for_tokens` / `_walk_asks_for_usd`) applying `leg` taker fee (`cex.cfg.taker_fee`).
         - `DEX_SWAP`: resolve `ChainInfo` and call `dex_quote.fetch_pair_ladder_with_reason(..., anchor_inputs=[current_amount], side=...)`; propagate exact failure reason (`quote_rate_limited`, `quote_timeout`, `insufficient_dex_liquidity`) if `None`.
       - Compute `realized_net_profit_usd`, `realized_net_spread_pct`, `drift_usd`, `drift_bps`, `win`, and write `PaperTradeRecord` via `PaperTradeSink`.

- [ ] **Step 1 (RED): Write failing tests in `tests/unit/test_paper_drift_simulator.py`**
  - `test_multihop_paper_trade_locks_t0_waits_transit_and_measures_negative_exit_drift`: CEX buy at `t0`, 60s withdraw transit, DEX sell price drops 5% at `t_exit` -> asserts `slept == [60.0]`, exact `realized_net_profit_usd`, negative `drift_bps`, and Parquet round-trip via `query_paper_trades()`.
  - `test_paper_trade_exit_rate_limited_records_infeasible_loss_without_crashing`: exit DEX returns `429` -> `exit_feasible=False`, `exit_infeasible_reason="quote_rate_limited"`, `win=False`, record persisted.
  - `test_paper_simulator_deduplicates_inflight_and_cooldown_routes`: polling same candidate twice within `300s` triggers only 1 paper trade.
  - `test_paper_package_maintains_strict_readonly_boundary`: AST scan of `src/arb_monitor/paper/*.py` asserts zero calls to `create_order`, `withdraw`, `send_raw_transaction`, `sign_transaction`.
- [ ] **Step 2: Run targeted pytest to confirm RED.**
- [ ] **Step 3 (GREEN): Implement `src/arb_monitor/paper/` (`models.py`, `storage.py`, `simulator.py`, `__init__.py`).**
- [ ] **Step 4: Run targeted + full pytest to confirm GREEN.**
- [ ] **Step 5: Commit (`feat(m3): add read-only PaperDriftSimulator engine and Hive Parquet paper_trades store`).**

---

### Task 5: M3-CLI, Exit Gate Report & Documentation Sync

**Files:**
- Create: `src/arb_monitor/paper/report.py`
- Create: `src/arb_monitor/paper/cli.py`
- Create: `src/arb_monitor/paper/__main__.py`
- Modify: `README.md`, `docs/superpowers/specs/2026-11-27-arb-monitor-phase3-roadmap-and-m1-design.md`
- Create Test: `tests/unit/test_paper_cli_and_report.py`

**Contracts:**
1. **`src/arb_monitor/paper/report.py`**:
   - `MIN_M3_TRADES = 30`
   - `class M3ExitGateVerdict(BaseModel)`: `min_trades_ok: bool`, `positive_expectancy_ok: bool`, `passed: bool`
   - `class PaperDriftReport(BaseModel)`: `total_trades`, `multihop_trades`, `feasible_exits`, `win_count`, `win_rate`, `mean_predicted_profit_usd`, `mean_realized_profit_usd`, `cumulative_realized_profit_usd`, `mean_drift_bps`, `median_drift_bps`, `p10_drift_bps`, `by_route_type: dict[str, dict[str, float | int]]`, `exit_failure_counts: dict[str, int]`, `exit_gate: M3ExitGateVerdict`.
   - `generate_paper_drift_report(data_dir: Path, *, hours: float = 168.0, min_trades: int = MIN_M3_TRADES) -> PaperDriftReport` + `render_paper_report_markdown(report) -> str`.
2. **`src/arb_monitor/paper/cli.py` & `__main__.py`**:
   - `python -m arb_monitor.paper run --config config/settings.yaml [--api-url http://127.0.0.1:8790 | --handoff-file data/handoff/latest_candidates.json] [--tiers TIER_A_TRIAL_EXEC] [--capital-mode trial] [--data-dir data] [--poll-interval-s 10] [--max-trades N] [--max-duration-hours H]`
     - Calls `load_env_file()` + `resolve_proxy_routes(settings)` on startup so Ubuntu per-site proxy routing (e.g. `binance -> 127.0.0.1:7897`, DEX aggregators `direct`) works automatically without extra config.
   - `python -m arb_monitor.paper report --data-dir data [--hours 168] [--min-trades 30] [--json] [--output reports/m3_paper_report.md]`
3. **Docs**: Document M2 telemetry/two-stage config and M3 `python -m arb_monitor.paper` `run` / `report` usage in `README.md`.

- [ ] **Step 1 (RED): Write failing tests in `tests/unit/test_paper_cli_and_report.py`**
  - Seed 30 synthetic `PaperTradeRecord`s (24 wins, 6 losses, positive mean realized profit, mixed `MULTI_HOP` & `CEX_DEX`) -> assert `exit_gate.passed is True`, exact `win_rate == 0.8`, exact `mean_drift_bps` and `p10_drift_bps`, Markdown renders cleanly.
  - Seed 30 trades with negative net expectancy -> assert `exit_gate.positive_expectancy_ok is False` and `exit_gate.passed is False`.
  - CLI `--json` report stdout is valid JSON and exits `0`.
- [ ] **Step 2: Run targeted pytest to confirm RED.**
- [ ] **Step 3 (GREEN): Implement `paper/report.py`, `paper/cli.py`, `paper/__main__.py`, and sync `README.md`.**
- [ ] **Step 4: Run full pytest suite + offline preflight + multihop `--dry-run` + `python -m arb_monitor.paper report --help` smoke check.**
- [ ] **Step 5: Commit & Push branch (`feat(m3): add paper-execution CLI, M3 exit-gate drift report, and docs`).**