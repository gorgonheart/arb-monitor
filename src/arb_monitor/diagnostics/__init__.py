"""Read-only M1 diagnostics: preflight checks and 24-72h DuckDB shadow-run calibration reports."""

from __future__ import annotations

from typing import Any

_EXPORTS = {
    "PreflightReport": ("arb_monitor.diagnostics.preflight", "PreflightReport"),
    "VenuePreflightStatus": ("arb_monitor.diagnostics.preflight", "VenuePreflightStatus"),
    "run_preflight": ("arb_monitor.diagnostics.preflight", "run_preflight"),
    "M1ExitGateStatus": ("arb_monitor.diagnostics.report", "M1ExitGateStatus"),
    "ShadowRunReport": ("arb_monitor.diagnostics.report", "ShadowRunReport"),
    "generate_shadow_run_report": ("arb_monitor.diagnostics.report", "generate_shadow_run_report"),
    "render_shadow_report_markdown": (
        "arb_monitor.diagnostics.report",
        "render_shadow_report_markdown",
    ),
}

__all__ = list(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = _EXPORTS[name]
    module = __import__(mod_name, fromlist=[attr_name])
    return getattr(module, attr_name)
