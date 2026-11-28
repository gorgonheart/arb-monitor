"""Runtime helpers shared by CLI entrypoints (Windows event loop + CLI-safe log routing)."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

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


def load_env_file(path: str | Path | None = None) -> bool:
    """Load a ``.env`` file into ``os.environ`` before settings are built.

    Two independent readers depend on the process environment: ``AppSettings`` picks up
    ``ARB_MONITOR__*`` through pydantic-settings (which only consults a dotenv file when
    ``env_file`` is configured), and ``hydrate_cex_credentials_from_env`` calls
    ``os.environ.get`` directly. Neither one sees a ``.env`` on its own, so a populated
    file was silently ignored and keys read back as ``None`` (observed 2026-11-28).

    Loaded with ``override=False``: an explicitly exported variable still wins over the
    file, so ``set FOO=... && python -m ...`` keeps working as documented.

    Returns ``True`` when the file existed and was parsed, ``False`` otherwise (missing
    file, or ``python-dotenv`` unavailable) — callers treat absence as "no dotenv setup".
    """
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover - python-dotenv ships with pydantic-settings
        return False

    target = Path(path) if path is not None else Path.cwd() / ".env"
    if not target.is_file():
        return False
    return load_dotenv(target, override=False)
