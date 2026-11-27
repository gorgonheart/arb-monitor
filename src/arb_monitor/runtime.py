"""Runtime helpers shared by CLI entrypoints (Windows event loop + CLI-safe log routing)."""

from __future__ import annotations

import asyncio
import sys

import structlog


def configure_event_loop_policy() -> None:
    """Use SelectorEventLoop on Windows so aiohttp/aiodns works in CCXT."""
    if sys.platform == "win32" and hasattr(asyncio, "WindowsSelectorEventLoopPolicy"):
        policy = asyncio.get_event_loop_policy()
        if not isinstance(policy, asyncio.WindowsSelectorEventLoopPolicy):
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def route_structlog_to_stderr() -> None:
    """Send structlog event lines to stderr so machine-readable stdout (``--json``) stays pure."""
    structlog.configure(logger_factory=structlog.PrintLoggerFactory(file=sys.stderr))
