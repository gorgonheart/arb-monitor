"""Pure ladder capacity profiling and sweet-spot tier classification."""

from collections.abc import Sequence

from arb_monitor.models.analysis import CapacityProfile, SpreadSimulation, SweetSpotLabel


def _classify_sweet_spot(optimal_size_usd: float) -> SweetSpotLabel:
    """Classify optimal capital tier into MICRO / SMALL / MEDIUM."""
    if optimal_size_usd <= 500.0:
        return "MICRO"
    if optimal_size_usd <= 2500.0:
        return "SMALL"
    return "MEDIUM"


def compute_capacity_profile(
    simulations: Sequence[SpreadSimulation],
    min_marginal_spread_pct: float = 0.05,
) -> CapacityProfile:
    """Summarize optimal capital tier and max viable capacity from ladder simulations."""
    sim_list = list(simulations)
    viable = [
        sim for sim in sim_list if sim.feasible and sim.net_spread_pct >= min_marginal_spread_pct
    ]
    if not viable:
        return CapacityProfile(
            simulations=sim_list,
            optimal_size_usd=0.0,
            max_viable_capital_usd=0.0,
            max_single_profit_usd=0.0,
            sweet_spot_label="NONE",
        )

    optimal = max(viable, key=lambda sim: (sim.net_profit_usd, -sim.capital_usd))
    max_viable = max(sim.capital_usd for sim in viable)

    return CapacityProfile(
        simulations=sim_list,
        optimal_size_usd=optimal.capital_usd,
        max_viable_capital_usd=max_viable,
        max_single_profit_usd=optimal.net_profit_usd,
        sweet_spot_label=_classify_sweet_spot(optimal.capital_usd),
    )
