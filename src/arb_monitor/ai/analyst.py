"""Stage 3 AI due-diligence analyst supporting OpenAI-compatible, Anthropic, and Tavily search."""

from __future__ import annotations

import json
import re
import ssl
from typing import Any, Literal
from urllib.parse import urlparse

import httpx
import structlog

from arb_monitor.ai.prompts import SYSTEM_PROMPT_DIRECTIVE, build_analyst_user_payload
from arb_monitor.config import LLMConfig
from arb_monitor.models import AIDiligenceResult, AIVerdictLabel, AnomalyCandidate

_MAX_TOOL_ROUNDS = 2
_TAVILY_SEARCH_URL = "https://api.tavily.com/search"
_LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "0.0.0.0", "::1", "host.docker.internal"})
_FENCE_RE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.DOTALL | re.IGNORECASE)

_SHARED_SSL_CONTEXT: ssl.SSLContext | None = None


def _get_shared_ssl_context() -> ssl.SSLContext:
    global _SHARED_SSL_CONTEXT
    if _SHARED_SSL_CONTEXT is None:
        _SHARED_SSL_CONTEXT = httpx.create_ssl_context()
    return _SHARED_SSL_CONTEXT


def _is_local_endpoint(base_url: str) -> bool:
    host = (urlparse(base_url).hostname or "").lower()
    return host in _LOCAL_HOSTS or host.endswith(".local")


def _strip_markdown_fences(raw_text: str) -> str:
    stripped = raw_text.strip()
    match = _FENCE_RE.match(stripped)
    if match:
        return match.group(1).strip()
    return stripped


_FATAL_DISLOCATION_CLAMP_FLAGS = frozenset(
    {
        "UNIT_PARITY_UNVERIFIED",
        "PHANTOM_PERSISTENT_SPREAD",
        "UNVERIFIED_PERSISTENT_CHANNEL",
        "QUOTE_CONSISTENCY_MISMATCH",
    }
)
_FATAL_TRAP_ROOT_CAUSES = frozenset(
    {
        "UNIT_OR_MULTIPLIER_MISMATCH",
        "PHANTOM_LIQUIDITY_TRAP",
        "TOKEN_MIGRATION_MISMATCH",
        "WALLET_MAINTENANCE_OR_DELISTING",
        "CONTRACT_EXPLOIT_OR_MINT",
        "HONEYPOT_OR_HIDDEN_TAX",
        "DOMINATED_OR_STALE_ROUTE",
    }
)


def map_diligence_to_verdict_label(
    result: AIDiligenceResult,
    candidate: AnomalyCandidate | None = None,
) -> Literal["OPPORTUNITY", "TRAP"]:
    """Map detailed LLM verdict into coarse FSM/audit label with deterministic safety clamps."""
    if result.root_cause_category in _FATAL_TRAP_ROOT_CAUSES:
        return "TRAP"
    if result.falsification_matrix is not None and (
        result.falsification_matrix.U1_unit_parity.status == "FAIL"
        or result.falsification_matrix.U2_settlement_path.status == "FAIL"
    ):
        return "TRAP"
    if candidate is not None:
        if candidate.trigger_net_spread_pct <= 0.0:
            return "TRAP"
        if candidate.risk_profile is not None and (
            set(candidate.risk_profile.dislocation_flags) & _FATAL_DISLOCATION_CLAMP_FLAGS
        ):
            return "TRAP"
    if result.verdict in ("HIGH_CONFIDENCE_OPPORTUNITY", "SPECULATIVE_OPPORTUNITY"):
        return "OPPORTUNITY"
    return "TRAP"


class AIAnalyst:
    """Async LLM risk auditor with bounded web search and non-throwing fallback."""

    def __init__(self, config: LLMConfig, proxy: str | None = None) -> None:
        self.config = config
        self.proxy = proxy
        self._logger = structlog.get_logger().bind(component="ai_analyst", provider=config.provider)

    def _fallback(self, error: str, candidate: AnomalyCandidate) -> tuple[AIVerdictLabel, None, str]:
        self._logger.warning(
            "ai_analyst_fallback",
            canonical_id=candidate.raw_candidate.canonical_id,
            error=error,
        )
        return ("UNCERTAIN", None, json.dumps({"source": "ai_fallback", "error": error}))

    async def _run_tavily_search(self, client: httpx.AsyncClient, query: str) -> str:
        """Execute a bounded Tavily search query and return JSON results."""
        try:
            resp = await client.post(
                _TAVILY_SEARCH_URL,
                json={
                    "api_key": self.config.search_api_key,
                    "query": query,
                    "max_results": 5,
                    "search_depth": "basic",
                },
            )
            resp.raise_for_status()
            data = resp.json()
            results = [
                {
                    "title": item.get("title"),
                    "url": item.get("url"),
                    "content": item.get("content"),
                }
                for item in data.get("results", [])[:5]
                if isinstance(item, dict)
            ]
            return json.dumps({"query": query, "results": results})
        except Exception as exc:
            self._logger.warning("ai_tavily_search_failed", query=query, error=str(exc))
            return json.dumps({"query": query, "results": [], "error": str(exc)})

    async def _call_openai_compatible(
        self,
        client: httpx.AsyncClient,
        user_payload: dict[str, Any],
    ) -> str:
        """Call OpenAI-compatible /chat/completions with up to 2 web_search tool rounds."""
        url = f"{self.config.base_url.rstrip('/')}/chat/completions"
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"

        messages: list[dict[str, Any]] = [
            {"role": "system", "content": SYSTEM_PROMPT_DIRECTIVE},
            {"role": "user", "content": json.dumps(user_payload)},
        ]
        tools = (
            [
                {
                    "type": "function",
                    "function": {
                        "name": "web_search",
                        "description": (
                            "Search for CEX/Hybrid-DEX delisting, deposit/withdraw maintenance or freeze notices, "
                            "tokenized-stock/RWA issuer rules, token migrations, bridge incidents, or project exploits."
                        ),
                        "parameters": {
                            "type": "object",
                            "properties": {
                                "query": {"type": "string", "description": "Search query string"}
                            },
                            "required": ["query"],
                        },
                    },
                }
            ]
            if (self.config.search_api_key and not self.config.native_search_enabled)
            else None
        )

        for round_idx in range(_MAX_TOOL_ROUNDS + 1):
            body: dict[str, Any] = {
                "model": self.config.model,
                "messages": messages,
                "temperature": 0.0,
            }
            if tools is not None and round_idx < _MAX_TOOL_ROUNDS:
                body["tools"] = tools

            resp = await client.post(url, headers=headers, json=body)
            resp.raise_for_status()
            data = resp.json()
            message = data["choices"][0]["message"]
            tool_calls = message.get("tool_calls") or []

            if tool_calls and round_idx < _MAX_TOOL_ROUNDS:
                messages.append(message)
                for call in tool_calls:
                    fn = call.get("function", {})
                    name = fn.get("name")
                    raw_args = fn.get("arguments") or "{}"
                    parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                    if name == "web_search" and self.config.search_api_key:
                        tool_output = await self._run_tavily_search(
                            client, str(parsed_args.get("query", ""))
                        )
                    else:
                        tool_output = json.dumps({"error": f"unsupported_tool:{name}"})
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": call["id"],
                            "content": tool_output,
                        }
                    )
                continue

            content = message.get("content") or ""
            if isinstance(content, list):
                content = "\n".join(
                    str(part.get("text", "")) for part in content if isinstance(part, dict)
                )
            return str(content)

        raise RuntimeError("Exceeded maximum OpenAI tool rounds without final response")

    async def _call_anthropic(
        self,
        client: httpx.AsyncClient,
        user_payload: dict[str, Any],
    ) -> str:
        """Call Anthropic /messages with up to 2 web_search tool rounds."""
        url = f"{self.config.base_url.rstrip('/')}/messages"
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "anthropic-version": "2023-06-01",
        }
        if self.config.api_key:
            headers["x-api-key"] = self.config.api_key

        messages: list[dict[str, Any]] = [
            {"role": "user", "content": json.dumps(user_payload)},
        ]
        tools = (
            [
                {
                    "name": "web_search",
                    "description": (
                        "Search for CEX/Hybrid-DEX delisting, deposit/withdraw maintenance or freeze notices, "
                        "tokenized-stock/RWA issuer rules, token migrations, bridge incidents, or project exploits."
                    ),
                    "input_schema": {
                        "type": "object",
                        "properties": {
                            "query": {"type": "string", "description": "Search query string"}
                        },
                        "required": ["query"],
                    },
                }
            ]
            if (self.config.search_api_key and not self.config.native_search_enabled)
            else None
        )

        for round_idx in range(_MAX_TOOL_ROUNDS + 1):
            body: dict[str, Any] = {
                "model": self.config.model,
                "max_tokens": 1536,
                "system": SYSTEM_PROMPT_DIRECTIVE,
                "messages": messages,
            }
            if tools is not None and round_idx < _MAX_TOOL_ROUNDS:
                body["tools"] = tools

            resp = await client.post(url, headers=headers, json=body)
            resp.raise_for_status()
            data = resp.json()
            content_blocks = data.get("content") or []
            tool_uses = [
                block
                for block in content_blocks
                if isinstance(block, dict) and block.get("type") == "tool_use"
            ]

            if tool_uses and round_idx < _MAX_TOOL_ROUNDS:
                messages.append({"role": "assistant", "content": content_blocks})
                tool_results: list[dict[str, Any]] = []
                for block in tool_uses:
                    name = block.get("name")
                    tool_input = block.get("input") or {}
                    if name == "web_search" and self.config.search_api_key:
                        tool_output = await self._run_tavily_search(
                            client, str(tool_input.get("query", ""))
                        )
                    else:
                        tool_output = json.dumps({"error": f"unsupported_tool:{name}"})
                    tool_results.append(
                        {
                            "type": "tool_result",
                            "tool_use_id": block["id"],
                            "content": tool_output,
                        }
                    )
                messages.append({"role": "user", "content": tool_results})
                continue

            text_parts = [
                str(block.get("text", ""))
                for block in content_blocks
                if isinstance(block, dict) and block.get("type") == "text"
            ]
            return "\n".join(text_parts)

        raise RuntimeError("Exceeded maximum Anthropic tool rounds without final response")

    async def analyze(
        self,
        candidate: AnomalyCandidate,
    ) -> tuple[AIVerdictLabel, AIDiligenceResult | None, str]:
        """Run Stage 3 LLM due diligence and strictly validate into AIDiligenceResult."""
        if not self.config.enabled:
            return self._fallback("llm_disabled", candidate)

        if not self.config.api_key and not _is_local_endpoint(self.config.base_url):
            return self._fallback("missing_api_key", candidate)

        user_payload = build_analyst_user_payload(candidate)

        try:
            async with httpx.AsyncClient(
                proxy=self.proxy,
                trust_env=False,
                timeout=self.config.timeout_s,
                verify=_get_shared_ssl_context(),
            ) as client:
                if self.config.provider == "openai_compatible":
                    raw_content = await self._call_openai_compatible(client, user_payload)
                elif self.config.provider == "anthropic":
                    raw_content = await self._call_anthropic(client, user_payload)
                else:
                    return self._fallback(
                        f"unsupported_provider:{self.config.provider}", candidate
                    )

            cleaned_json = _strip_markdown_fences(raw_content)
            diligence = AIDiligenceResult.model_validate_json(cleaned_json)
            verdict_label = map_diligence_to_verdict_label(diligence, candidate)
            return (verdict_label, diligence, diligence.model_dump_json())
        except Exception as exc:
            return self._fallback(f"{type(exc).__name__}: {exc}", candidate)
