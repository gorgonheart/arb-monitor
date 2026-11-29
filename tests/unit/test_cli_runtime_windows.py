"""Windows CLI runtime regressions: selector event loop + machine-readable JSON stdout.

Both behaviors mutate process-global state (asyncio policy, structlog logger factory), so they are
verified in isolated subprocesses to avoid leaking into other tests in the same session.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = REPO_ROOT / "config" / "settings.example.yaml"
PYTHON = sys.executable


def _run(code: str) -> subprocess.CompletedProcess[str]:
    env = {"PYTHONPATH": str(REPO_ROOT / "src"), "PATH": ""}
    return subprocess.run(
        [PYTHON, "-c", code],
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
        env={**env, "SYSTEMROOT": "C:\\Windows"},
        timeout=120,
    )


def test_selector_policy_installed_on_windows() -> None:
    proc = _run(
        "import asyncio, sys\n"
        "from arb_monitor.runtime import configure_event_loop_policy\n"
        "configure_event_loop_policy()\n"
        "print(type(asyncio.get_event_loop_policy()).__name__)\n"
    )
    assert proc.returncode == 0, proc.stderr
    if sys.platform == "win32":
        assert proc.stdout.strip() == "WindowsSelectorEventLoopPolicy"


def test_structlog_routed_to_stderr_keeps_stdout_clean() -> None:
    proc = _run(
        "import structlog\n"
        "from arb_monitor.runtime import route_structlog_to_stderr\n"
        "route_structlog_to_stderr()\n"
        "structlog.get_logger().warning('collector_call_failed', collector='binance')\n"
    )
    assert proc.returncode == 0, proc.stderr
    assert "collector_call_failed" in proc.stderr
    assert proc.stdout.strip() == ""


def test_duration_budget_and_relaxed_p95_flags_parse() -> None:
    """Staged rollouts need a wall-clock budget and a relocatable p95 gate."""
    from arb_monitor.diagnostics.report import (
        MAX_REGULAR_CYCLE_P95_S,
        build_arg_parser as build_report_parser,
    )
    from arb_monitor.main import build_arg_parser

    run_args = build_arg_parser().parse_args(["--max-duration-s", "3600"])
    assert run_args.max_duration_s == 3600.0
    assert build_arg_parser().parse_args([]).max_duration_s is None

    default_report = build_report_parser().parse_args([])
    assert default_report.max_regular_p95_s == MAX_REGULAR_CYCLE_P95_S
    relaxed = build_report_parser().parse_args(["--max-regular-p95-s", "120"])
    assert relaxed.max_regular_p95_s == 120.0


def test_preflight_json_stdout_is_parseable_and_strict_blocks_without_keys(
    tmp_path: Path,
) -> None:
    proc = subprocess.run(
        [
            PYTHON,
            "-m",
            "arb_monitor.diagnostics.preflight",
            "--config",
            str(CONFIG_PATH),
            "--offline",
            "--json",
            "--strict",
        ],
        capture_output=True,
        text=True,
        cwd=tmp_path,
        env={"PYTHONPATH": str(REPO_ROOT / "src"), "SYSTEMROOT": "C:\\Windows"},
        timeout=180,
    )
    payload = json.loads(proc.stdout)
    assert payload["observation_only"] is True
    assert isinstance(payload["venues"], list)
    # No read-only CEX credentials in the environment => strict preflight must refuse to start.
    assert proc.returncode == 2
