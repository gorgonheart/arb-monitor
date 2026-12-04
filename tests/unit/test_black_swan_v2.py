"""Unit tests for expanded Black-Swan Replay Suite (S1-S13) covering Opportunity Recognition V2."""

from __future__ import annotations

from arb_monitor.diagnostics.black_swan import run_black_swan_suite


def test_black_swan_suite_passes_all_13_scenarios_including_s10_to_s13() -> None:
    report = run_black_swan_suite()
    assert report.passed is True
    assert report.total_scenarios == 13
    assert report.passed_scenarios == 13
    by_id = {s.scenario_id: s for s in report.scenarios}
    for sid in ("S10", "S11", "S12", "S13"):
        assert sid in by_id
        assert by_id[sid].passed is True
