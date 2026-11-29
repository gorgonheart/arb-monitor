"""Pure deterministic quantitative computation engine (zero network or disk I/O)."""

from arb_monitor.engine.capacity_calc import compute_capacity_profile
from arb_monitor.engine.coarse_scanner import scan_coarse_candidates
from arb_monitor.engine.edge_cache import (
    GoPlusTTLCache,
    Stage2EdgeCache,
    build_amm_reserve_fallback_ladder,
)
from arb_monitor.engine.multihop_sim import (
    ResolvedEdgeData,
    simulate_multihop_ladder,
    simulate_multihop_path,
)
from arb_monitor.engine.normalizer import (
    normalize_cex_ticker_to_coarse_quote,
    normalize_orderbook_snapshot,
)
from arb_monitor.engine.path_graph import discover_multihop_paths, select_active_hub_ids
from arb_monitor.engine.sanity_guard import (
    detect_price_dislocation_suspect,
    estimate_mev_exposure,
    filter_noisy_stage1_quotes,
)
from arb_monitor.engine.scoring import (
    build_execution_candidate_packet,
    score_and_classify_candidate,
)
from arb_monitor.engine.spread_calc import (
    ExecutionContext,
    simulate_ladder,
    simulate_net_spread,
)
from arb_monitor.engine.stability_calc import compute_stability_metrics

__all__ = [
    "ExecutionContext",
    "GoPlusTTLCache",
    "ResolvedEdgeData",
    "Stage2EdgeCache",
    "build_amm_reserve_fallback_ladder",
    "build_execution_candidate_packet",
    "compute_capacity_profile",
    "compute_stability_metrics",
    "detect_price_dislocation_suspect",
    "discover_multihop_paths",
    "estimate_mev_exposure",
    "filter_noisy_stage1_quotes",
    "normalize_cex_ticker_to_coarse_quote",
    "normalize_orderbook_snapshot",
    "scan_coarse_candidates",
    "score_and_classify_candidate",
    "select_active_hub_ids",
    "simulate_ladder",
    "simulate_multihop_ladder",
    "simulate_multihop_path",
    "simulate_net_spread",
]
