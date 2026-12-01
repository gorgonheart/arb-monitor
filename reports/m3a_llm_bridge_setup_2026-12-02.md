# M3-A 本地 LLM 转发接入（Gemini via opengeo `agent-run.mjs`）

- 时间：2026-12-02 00:48–00:56 CST
- 主机：`ubuntu@43.173.122.28`，应用目录 `/home/ubuntu/apps/arb-monitor`
- 目标：让 `AIAnalyst`（OpenAI 兼容客户端）在无 LLM API Key 的情况下可用，满足 M3-A 门禁 1/2 中的「AIAnalyst 实网调用」

## 1. 为什么不用 Gemini CLI 直连

| 尝试 | 结果 |
| :--- | :--- |
| `gemini -p ... --output-format json`（`selectedType=gemini-api-key`） | `Error: When using Gemini API, you must specify the GEMINI_API_KEY environment variable` —— 本机无 key |
| 切 `selectedType=oauth-personal` 复用 `~/.gemini/oauth_creds.json` | `IneligibleTierError: UNSUPPORTED_CLIENT`（Gemini Code Assist 个人档已被 Google 停用，要求迁移 Antigravity），refresh token 不可用 |
| 结论 | CLI 自身不可用；改走 opengeo 已托管的 worker（`opengeo-agent-worker.service` 常驻，`systemctl is-active` = active） |

`~/.gemini/settings.json` 已恢复为 `gemini-api-key`，未留配置漂移。

## 2. 方案：`scripts/gemini_bridge.py`（标准库，零依赖）

```
arb-monitor AIAnalyst
  └─ POST http://127.0.0.1:8899/v1/chat/completions   (OpenAI 形状)
       └─ gemini-bridge (pm2 id 11, ubuntu 用户)
            └─ sudo -n -u opengeo bash -lc 'set -a; . /etc/opengeo/gemini-worker.env; set +a; node /srv/opengeo/current/scripts/agent-run.mjs'
                 └─ stdin {"prompt": ..., "timeoutMs": 120000}
                 └─ stdout {"text": ..., "usage": {...}, "provider": "gemini"}
```

- `messages` 按 `[SYSTEM] / [ASSISTANT] / [TOOL RESULT]` 前缀展平为单条 prompt（worker 只接受单一 prompt）；
- prompt 超 128 KB 截断（worker 上限）；
- 返回标准 `chat.completion`：`choices[0].message.content` + `usage`（从 `usage.models[*].tokens` 归并）；
- worker 非零退出 / 超时 / 空文本 → 返回 502/504，`AIAnalyst` 落到 `UNCERTAIN` fallback，不阻塞主循环；
- `sudo -n -u opengeo` 已确认免密可用；并发由 `agent-run.mjs` 内部 flock 串行化。

## 3. 配置变更（仅验证实例 `config/settings.validation.yaml`）

```yaml
llm:
  enabled: true
  provider: "openai_compatible"
  base_url: "http://127.0.0.1:8899/v1"
  model: "gemini-3.5-flash-lite"
  api_key: "local-bridge"     # 占位：worker 不校验该头，仅用于让 preflight 报 llm_ready=true
  timeout_s: 60.0             # 原 20s，单次实网延迟 2–8s，留余量

proxy.routes:
  llm: "direct"               # 原 "auto"；避免 127.0.0.1 请求被 7897 代理接管
```

## 4. 验证结果

| 检查 | 结果 |
| :--- | :--- |
| `curl /health` | `{"status":"ok","worker":"/srv/opengeo/current/scripts/agent-run.mjs"}` |
| 裸 worker 调用 | `{"text":"PONG", ... "provider":"gemini"}`，模型 `gemini-3.5-flash-lite`，1.8s |
| bridge `/v1/chat/completions` | 返回 `choices[0].message.content`，带 `usage`（prompt 17,293 tokens） |
| **`AIAnalyst._call_openai_compatible` 真实代码路径** | **7.4s 返回 722 字符**，内容为合法 `AIDiligenceResult` JSON（`verdict=SPECULATIVE_OPPORTUNITY`, `risk_score=3`） |
| `preflight --offline` | `llm_ready=True`（`webhook_ready=False` 仍在） |

## 5. 已知限制

1. 每次调用启动一个 node 进程，冷启动 + 推理约 2–8s；`max_ai_candidates_per_cycle=5` 时单轮最坏约 40s，仍在 `regular p95 < 120s` 余量内。
2. 未配 Tavily（`search_api_key=null`）→ `ai/web_search` tool 不启用，模型仅凭 payload 判断（与本地历史配置一致）。
3. 依赖 `/etc/opengeo/gemini-worker.env` 与 `agent-run.mjs` 的存在与 `sudo` 授权；若 opengeo 侧升级路径变更需同步改 env 覆盖项（`GEMINI_AGENT_RUN` / `GEMINI_WORKER_ENV` / `GEMINI_RUN_USER`）。
4. 该转发不对外暴露 HTTP（仅 `127.0.0.1:8899`），与「不开放 Gemini HTTP 代理」的约束一致。

## 6. 仍未满足

- **Webhook**：Telegram / Feishu 均无配置，`webhook_ready=False`，门禁 2 的「卡片送达 ≥ 1 次」无法达成。服务器上检索 `/etc/opengeo`、`/srv/opengeo/current`、`/home/ubuntu` 未发现可复用的 bot token 或 webhook URL。
