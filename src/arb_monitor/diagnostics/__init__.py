"""Read-only M1 diagnostics: preflight checks and 24-72h DuckDB shadow-run calibration reports."""

from arb_monitor.diagnostics.preflight import (
    PreflightReport,
    VenuePreflightStatus,
    run_preflight,
)
from arb_monitor.diagnostics.report import (
    M1ExitGateStatus,
    ShadowRunReport,
    generate_shadow_run_report,
    render_shadow_report_markdown,
)

__all__ = [
    "M1ExitGateStatus",
    "PreflightReport",
    "ShadowRunReport",
    "VenuePreflightStatus",
    "generate_shadow_run_report",
    "render_shadow_report_markdown",
    "run_preflight",
]
