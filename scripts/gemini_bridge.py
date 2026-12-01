#!/usr/bin/env python3
"""OpenAI-compatible bridge to opengeo's agent-run.mjs (Gemini worker).

arb-monitor's AIAnalyst speaks POST /v1/chat/completions. This process accepts
that shape, flattens the messages into a single prompt, runs

    sudo -u opengeo bash -lc 'set -a; . /etc/opengeo/gemini-worker.env; set +a; node agent-run.mjs'

with the JSON envelope on stdin, and re-emits the model text as an OpenAI
completion. Stdlib only; no third-party dependencies.

Env overrides:
  GEMINI_AGENT_RUN   default /srv/opengeo/current/scripts/agent-run.mjs
  GEMINI_WORKER_ENV  default /etc/opengeo/gemini-worker.env
  GEMINI_RUN_USER    default opengeo
  GEMINI_BRIDGE_HOST default 127.0.0.1
  GEMINI_BRIDGE_PORT default 8899
  GEMINI_BRIDGE_TIMEOUT_MS default 120000
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

AGENT_RUN = os.environ.get("GEMINI_AGENT_RUN", "/srv/opengeo/current/scripts/agent-run.mjs")
WORKER_ENV = os.environ.get("GEMINI_WORKER_ENV", "/etc/opengeo/gemini-worker.env")
RUN_USER = os.environ.get("GEMINI_RUN_USER", "opengeo")
HOST = os.environ.get("GEMINI_BRIDGE_HOST", "127.0.0.1")
PORT = int(os.environ.get("GEMINI_BRIDGE_PORT", "8899"))
DEFAULT_TIMEOUT_MS = int(os.environ.get("GEMINI_BRIDGE_TIMEOUT_MS", "120000"))
MAX_PROMPT_BYTES = 128 * 1024


def _flatten(messages: list[dict[str, Any]]) -> str:
    """Collapse OpenAI messages into one prompt string for the CLI worker."""
    chunks: list[str] = []
    for msg in messages or []:
        role = str(msg.get("role") or "user")
        content = msg.get("content")
        if isinstance(content, list):
            content = "".join(
                str(part.get("text") or "") for part in content if isinstance(part, dict)
            )
        text = (content or "").strip()
        if not text:
            continue
        if role == "system":
            chunks.append(f"[SYSTEM]\n{text}")
        elif role == "assistant":
            chunks.append(f"[ASSISTANT]\n{text}")
        elif role == "tool":
            chunks.append(f"[TOOL RESULT]\n{text}")
        else:
            chunks.append(text)
    prompt = "\n\n".join(chunks)
    raw = prompt.encode("utf-8")
    if len(raw) > MAX_PROMPT_BYTES:
        prompt = raw[:MAX_PROMPT_BYTES].decode("utf-8", "ignore")
    return prompt


def _run_worker(prompt: str, timeout_ms: int) -> dict[str, Any]:
    payload = json.dumps(
        {"prompt": prompt, "timeoutMs": timeout_ms, "maxOutputBytes": 1048576}
    )
    inner = (
        f"set -a; . {shlex.quote(WORKER_ENV)}; set +a; "
        f"exec node {shlex.quote(AGENT_RUN)}"
    )
    cmd = ["sudo", "-n", "-u", RUN_USER, "bash", "-lc", inner]
    proc = subprocess.run(
        cmd,
        input=payload,
        text=True,
        capture_output=True,
        timeout=timeout_ms / 1000.0 + 30.0,
    )
    stdout = (proc.stdout or "").strip()
    if proc.returncode != 0:
        detail = (proc.stderr or stdout or "").strip()[:600]
        raise RuntimeError(f"worker_exit={proc.returncode}: {detail}")
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        for line in reversed(stdout.splitlines()):
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue
    raise RuntimeError(f"unparsable_worker_output: {stdout[:400]}")


def _usage_counts(payload: dict[str, Any]) -> tuple[int, int]:
    usage = payload.get("usage") or {}
    models = usage.get("models") if isinstance(usage, dict) else None
    prompt_tokens = completion_tokens = 0
    if isinstance(models, dict):
        for stats in models.values():
            tokens = (stats or {}).get("tokens") or {}
            prompt_tokens += int(tokens.get("prompt") or 0)
            completion_tokens += int(tokens.get("candidates") or 0)
    if not prompt_tokens:
        prompt_tokens = int(usage.get("input_tokens") or 0)
    if not completion_tokens:
        completion_tokens = int(usage.get("output_tokens") or 0)
    return prompt_tokens, completion_tokens


class Handler(BaseHTTPRequestHandler):
    server_version = "gemini-bridge/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:  # keep pm2 logs quiet
        return

    def _send(self, code: int, body: dict[str, Any]) -> None:
        data = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        if self.path.rstrip("/") in ("/health", "/healthz"):
            self._send(200, {"status": "ok", "worker": AGENT_RUN})
        else:
            self._send(404, {"error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        if not self.path.rstrip("/").endswith("/chat/completions"):
            self._send(404, {"error": "not_found"})
            return
        try:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
        except (ValueError, json.JSONDecodeError) as exc:
            self._send(400, {"error": f"bad_request: {exc}"})
            return

        prompt = _flatten(body.get("messages") or [])
        if not prompt:
            self._send(400, {"error": "empty_prompt"})
            return

        model = str(body.get("model") or "gemini")
        started = time.time()
        try:
            result = _run_worker(prompt, DEFAULT_TIMEOUT_MS)
        except subprocess.TimeoutExpired:
            self._send(504, {"error": "worker_timeout"})
            return
        except Exception as exc:  # surfaced to AIAnalyst, which falls back to UNCERTAIN
            self._send(502, {"error": str(exc)[:800]})
            return

        text = result.get("text")
        if not isinstance(text, str) or not text.strip():
            self._send(502, {"error": "empty_completion"})
            return

        prompt_tokens, completion_tokens = _usage_counts(result)
        self._send(
            200,
            {
                "id": f"chatcmpl-{uuid.uuid4().hex[:24]}",
                "object": "chat.completion",
                "created": int(started),
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": text},
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            },
        )


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    print(f"gemini-bridge listening on http://{HOST}:{PORT} -> {AGENT_RUN}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
