"""Pure deterministic quantitative computation engine (zero network or disk I/O)."""

from arb_monitor.engine.capacity_calc import compute_capacity_profile
from arb_monitor.engine.coarse_scanner import scan_coarse_candidates
from arb_monitor.engine.normalizer import (
    normalize_cex_ticker_to_coarse_quote,
    normalize_orderbook_snapshot,
)
from arb_monitor.engine.sanity_guard import (
    detect_price_dislocation_suspect,
    estimate_mev_exposure,
)
from arb_monitor.engine.spread_calc import (
    ExecutionContext,
    simulate_ladder,
    simulate_net_spread,
)
from arb_monitor.engine.stability_calc import compute_stability_metrics

__all__ = [
    "ExecutionContext",
    "compute_capacity_profile",
    "compute_stability_metrics",
    "detect_price_dislocation_suspect",
    "estimate_mev_exposure",
    "normalize_cex_ticker_to_coarse_quote",
    "normalize_orderbook_snapshot",
    "scan_coarse_candidates",
    "simulate_ladder",
    "simulate_net_spread",
]
