```markdown
# Per-Site Proxy Routing & Auto-Discovery Implementation Plan (Ubuntu / No-TUN)

> **For agentic workers:** Execute Tasks 1–4 via strict TDD (RED -> minimal GREEN -> full pytest & offline smoke checks -> commit). Zero `pip install`.
> **Spec:** [2026-11-30-arb-monitor-per-site-proxy-routing-design.md](../specs/2026-11-30-arb-monitor-per-site-proxy-routing-design.md)

**Goal:** Enable per-site `"auto"` / `"direct"` / `"<proxy_url>"` routing across all CEX, Hybrid DEX, DEX quote providers, and on-chain services, with fast cross-platform local proxy discovery, strict `trust_env=False` isolation, multi-egress pooling in `DexQuoteCollector`, startup auto-assignment, and a standalone `proxy_probe` diagnostic CLI.

## Global Constraints
- **Zero New Dependencies**: Use Python stdlib (`asyncio`, `importlib.util`, `urllib.parse`) + existing `httpx`, `pydantic`, `structlog`, `rich`. NEVER run `pip install`.
- **Zero Secret Leakage**: Always redact credentials in proxy URLs (`redact_proxy_url`) before logging or printing CLI output.
- **Zero Offline / Existing Test Regression**: Legacy `proxies: {default: null}` must deserialize cleanly to `default="direct"`, `auto_discover=False`, without network calls; `--dry-run` and `--offline` must never trigger live proxy probing.

## Review Focus
1. **Strict `trust_env=False` Isolation** — Even when `HTTP_PROXY` / `HTTPS_PROXY` are exported in `os.environ`, a client created for `"direct"` (`proxy=None`) MUST set `trust_env=False` (and CCXT `aiohttp_trust_env=False`) so shell proxies never hijack direct requests.
2. **Status-Code Strictness Against Geo-Block & Dirty Proxies** — `binance` returning `HTTP 451` or `403` on direct MUST be rejected (`ok=False`) and routed to a proxy returning `200`; `kyberswap` and `lifi` returning `HTTP 400` on direct MUST be accepted (`ok=True`) while `ConnectError`/`TimeoutError`/`403`/`429`/`5xx` are rejected.
3. **Prefer-Direct Margin** — When direct succeeds in `320ms` and proxy succeeds in `200ms` with `prefer_direct_margin_ms=300.0`, router MUST pick `direct` (`None`); when direct takes `1200ms` and proxy takes `200ms`, router MUST pick the proxy.
4. **Provider-Scoped Egress Multiplexing in `DexQuoteCollector`** — With `provider_proxies={"jupiter": "http://127.0.0.1:7897", "kyberswap": None, "lifi": None}`, Jupiter requests MUST use the proxy client while KyberSwap and LI.FI requests MUST use the direct client, sharing only 2 `httpx.AsyncClient` instances total, and `close()` MUST close every created client.
5. **Credential Redaction** — `http://alice:supersecret@127.0.0.1:7890` MUST render as `http://***@127.0.0.1:7890` in logs, CLI output, and `--json` reports.

---

### Task 1: Three-State `ProxiesConfig` Schema & Legacy Compatibility

**Files:**
- Modify: `src/arb_monitor/config.py`, `config/settings.example.yaml`
- Create Test: `tests/unit/test_proxy_config_and_router.py`

**Interfaces:**
- Produces in `src/arb_monitor/config.py`:
  - `class ProxiesConfig(BaseModel)`:
    - `auto_discover: bool = True`
    - `candidates: list[str] = Field(default_factory=list)`
    - `discover_ports: list[int] = Field(default_factory=lambda: [7897, 7890, 7891, 10808, 10809, 1080])`
    - `probe_timeout_s: float = 5.0`
    - `prefer_direct_margin_ms: float = 300.0`
    - `default: str = "direct"` (in `settings.example.yaml` set `default: "auto"` with per-site `routes`)
    - `routes: dict[str, str] = Field(default_factory=dict)`
    - `get(self, key: str, default: str | None = None) -> str | None`
    - `policy_for(self, site: str) -> str` (returns `"direct"`, `"auto"`, or URL)
    - `resolve_static(self, site: str) -> str | None` (`None` for `"direct"`/`"auto"`, URL otherwise)
  - `@model_validator(mode="before")` adapting legacy flat dicts (`{"default": None, "binance": "http://..."}` -> `ProxiesConfig(auto_discover=False, default="direct", routes={"binance": "http://..."})`).

- [ ] **Step 1: Write failing tests in `tests/unit/test_proxy_config_and_router.py`**
  - Test legacy flat dict `AppSettings(proxies={"default": None, "binance": "http://127.0.0.1:7890"})`: `auto_discover is False`, `policy_for("binance") == "http://127.0.0.1:7890"`, `policy_for("kyberswap") == "direct"`, `settings.proxies.get("default") is None`.
  - Test structured YAML from `config/settings.example.yaml`: `auto_discover is True`, `default == "auto"`, `policy_for("kyberswap") == "auto"`, `prefer_direct_margin_ms == 300.0`.
- [ ] **Step 2: Run pytest to verify RED failure**
- [ ] **Step 3: Implement `ProxiesConfig` in `src/arb_monitor/config.py` and update `proxies:` block in `config/settings.example.yaml`**
- [ ] **Step 4: Run pytest (`test_proxy_config_and_router.py` + `test_models_and_chain_normalizer.py` + `test_hybrid_dex_config_and_networks.py`) to verify GREEN**
- [ ] **Step 5: Commit (`feat(config): add three-state per-site ProxiesConfig with legacy dict compatibility`)**

---

### Task 2: Local Proxy Discovery, Concurrent Site Router & `proxy_probe` CLI

**Files:**
- Create: `src/arb_monitor/ops/proxy_router.py`
- Modify: `src/arb_monitor/ops/__init__.py`
- Create: `src/arb_monitor/diagnostics/proxy_probe.py`
- Modify Test: `tests/unit/test_proxy_config_and_router.py`

**Interfaces:**
- Produces in `src/arb_monitor/ops/proxy_router.py` (re-exported in `ops/__init__.py`):
  - `redact_proxy_url(url: str | None) -> str`
  - `ProbeResult(BaseModel)`: `site`, `egress`, `ok`, `status_code`, `latency_ms`, `error`
  - `RouteDecision(BaseModel)`: `site`, `policy`, `selected`, `reason`, `latency_ms`
  - `ProxyRoutingPlan(BaseModel)`: `discovered_proxies`, `routes: dict[str, str | None]`, `decisions: dict[str, RouteDecision]`, `matrix: list[ProbeResult]`
  - `async def discover_local_proxies(config: ProxiesConfig, *, environ: Mapping[str, str] | None = None, tcp_probe_fn: Callable[[str, int], Awaitable[bool]] | None = None) -> list[str]`
  - `async def resolve_proxy_routes(settings: AppSettings, *, include_all_sites: bool = False, environ: Mapping[str, str] | None = None, tcp_probe_fn=None, http_probe_fn=None) -> ProxyRoutingPlan`
- Produces in `src/arb_monitor/diagnostics/proxy_probe.py`:
  - `python -m arb_monitor.diagnostics.proxy_probe --config <path> [--json] [--export-yaml] [--all-sites]`

- [ ] **Step 1: Write failing tests in `tests/unit/test_proxy_config_and_router.py`**
  - `test_discover_local_proxies_dedups_candidates_env_and_live_tcp_ports`: verifies dead loopback ports are dropped, live ports and env proxies kept in priority order, and `socks5://` skipped when `socksio` unavailable.
  - `test_resolve_proxy_routes_rejects_451_accepts_400_and_prefers_direct_within_margin`:
    - `binance`: direct returns `451`, proxy `:7897` returns `200 (180ms)` -> selects `:7897`.
    - `kyberswap`: direct returns `400 (320ms)`, proxy `:7897` raises `ConnectError` -> selects `None` (`direct`).
    - `lifi`: direct returns `400 (420ms)`, proxy `:7897` returns `400 (250ms)` (within `300ms` margin) -> selects `None` (`auto_prefer_direct`).
    - `dexscreener`: direct takes `1500ms`, proxy `:7897` takes `200ms` (exceeds `300ms` margin) -> selects `:7897` (`auto_fastest_proxy`).
    - `okx` (`enabled=False`) is NOT probed unless `include_all_sites=True`.
  - `test_redact_proxy_url_masks_credentials_and_proxy_probe_cli_exports_yaml_and_json`: verifies `http://user:pass@127.0.0.1:7890` -> `http://***@127.0.0.1:7890` and CLI `--json` / `--export-yaml` output parses cleanly.
- [ ] **Step 2: Run pytest to verify RED failure**
- [ ] **Step 3: Implement `ops/proxy_router.py`, export in `ops/__init__.py`, and implement `diagnostics/proxy_probe.py`**
- [ ] **Step 4: Run pytest to verify GREEN**
- [ ] **Step 5: Commit (`feat(ops): add local proxy auto-discovery, per-site connectivity router, and proxy_probe CLI`)**

---

### Task 3: `trust_env=False` Isolation & Multi-Egress Pooling in Collectors

**Files:**
- Modify: `src/arb_monitor/collectors/base.py`
- Modify: `src/arb_monitor/collectors/dex_quote.py`
- Modify: `src/arb_monitor/collectors/cex_ccxt.py`
- Create Test: `tests/unit/test_per_site_collector_egress.py`

**Interfaces:**
- `AbstractBaseCollector.create_httpx_client(..., proxy_override=...)` sets `trust_env=False`.
- `DexQuoteCollector.__init__(..., provider_proxies: dict[str, str | None] | None = None)` multiplexes `httpx.AsyncClient` by egress URL (`_clients_by_proxy`) and closes all owned clients in `close()`.
- `CEXCollector._build_ccxt_client(cfg)` always sets `aiohttp_trust_env: False`.

- [ ] **Step 1: Write failing tests in `tests/unit/test_per_site_collector_egress.py`**
  - Export `HTTP_PROXY=http://127.0.0.1:9999` via `monkeypatch.setenv`; assert `AbstractBaseCollector(name="t", proxy=None).create_httpx_client()._trust_env is False` (or verify request does not route to `9999`), and `CEXCollector._build_ccxt_client` sets `aiohttp_trust_env is False`.
  - Instantiate `DexQuoteCollector(provider_proxies={"jupiter": "http://127.0.0.1:7897", "kyberswap": None, "lifi": None}, enable_kyberswap=True)`: verify `_ensure_client_for_provider("jupiter")` uses proxy `http://127.0.0.1:7897`, `_ensure_client_for_provider("kyberswap")` and `_ensure_client_for_provider("lifi")` share the exact same direct client (`proxy=None`), `len(_clients_by_proxy) == 2`, and `await collector.close()` closes both.
- [ ] **Step 2: Run pytest to verify RED failure**
- [ ] **Step 3: Implement `trust_env=False`, multi-egress pooling in `DexQuoteCollector`, and `aiohttp_trust_env=False` in `CEXCollector`**
- [ ] **Step 4: Run pytest (`test_per_site_collector_egress.py` + `test_multisource_dex_quotes_and_amm_fallback.py` + `test_collectors_and_storage.py`) to verify GREEN**
- [ ] **Step 5: Commit (`feat(collectors): enforce trust_env=False and multiplex DexQuoteCollector clients by egress`)**

---

### Task 4: Pipeline, ConnectivityGuard, Startup Entrypoints & Docs Wiring

**Files:**
- Modify: `src/arb_monitor/pipeline.py`
- Modify: `src/arb_monitor/ops/connectivity.py`
- Modify: `src/arb_monitor/main.py`
- Modify: `src/arb_monitor/diagnostics/preflight.py`
- Modify: `src/arb_monitor/ai/analyst.py` (or LLM client creation site, adding `proxy` + `trust_env=False` if applicable)
- Modify: `src/arb_monitor/notifier/webhook.py` (adding `proxy` + `trust_env=False` if applicable)
- Modify: `README.md`
- Modify Tests: `tests/unit/test_per_site_collector_egress.py`, `tests/unit/test_connectivity_guard_and_pause.py`

- [ ] **Step 1: Write failing tests**
  - Verify `MonitorPipeline.from_settings(settings, resolved_proxies={"binance": "http://127.0.0.1:7897", "dexscreener": None, "jupiter": "http://127.0.0.1:7897", "kyberswap": None, "lifi": None, "coingecko": "http://127.0.0.1:7897"})` wires each collector and Stage 0 (`coingecko` vs `lifi`) with its exact assigned egress, while explicit `CEXVenueConfig.proxy` still wins over `resolved_proxies`.
  - Verify `ConnectivityGuard` probes each URL in `network_probe_urls` with its matched site proxy and `trust_env=False`.
  - Verify `--dry-run` in `main.py` and `--offline` in `preflight.py` do NOT invoke live `resolve_proxy_routes()`.
- [ ] **Step 2: Run pytest to verify RED failure**
- [ ] **Step 3: Wire `resolved_proxies` through `main.py`, `preflight.py`, `MonitorPipeline.from_settings()`, Stage 0 `_fetch_live_mappings()`, `ConnectivityGuard`, `AIAnalyst`/`WebhookNotifier`, and document `proxy_probe` + per-site `proxies:` config in `README.md`**
- [ ] **Step 4: Run full pytest suite + offline preflight + multihop `--dry-run` smoke check to verify 100% GREEN**
- [ ] **Step 5: Commit & Push to `main`**

---

## Ubuntu Deployment Verification Runbook (Post-Task-4)

1. Pull latest `main` on the Ubuntu host and copy `config/settings.example.yaml` to git-ignored `config/settings.yaml` (applying calibrated thresholds `multihop_coarse_spread_pct: 0.02`, `max_transform_hops: 3`, `max_total_legs: 5`, `max_cycle_gap_s: 300.0`).
2. Run standalone proxy probe to verify local proxy discovery and per-site reachability matrix:
   ```bash
   PYTHONPATH=src python -m arb_monitor.diagnostics.proxy_probe --config config/settings.yaml --export-yaml
Run online strict preflight (confirms Binance 200, Hyperliquid load_markets, and redacted proxy_routes):

Bash
PYTHONPATH=src python -m arb_monitor.diagnostics.preflight --config config/settings.yaml --json --strict --required-venues binance
Run a 5-cycle probe (data/m1_ubuntu_probe) and verify:

Zero kyberswap / lifi TimeoutError and zero collector_circuit_open on ETH/BSC;

Live Solana Jupiter (swap/v1), KyberSwap EVM, and TronGrid SunSwap V2 quotes all succeeding;

Regular cycle latency ~15–35s (well below 120s p95 gate).

Launch the clean 26h M1 shadow run (data/m1_ubuntu_24h) and generate the calibration report.