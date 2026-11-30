"""Read-only M3 paper-execution drift simulator, Parquet store, and exit-gate reports."""

from arb_monitor.paper.models import PaperTradeLegEval, PaperTradeRecord
from arb_monitor.paper.simulator import PaperDriftSimulator
from arb_monitor.paper.storage import (
    PAPER_TRADES_ARROW_SCHEMA,
    PaperTradeSink,
    query_paper_trades,
)

__all__ = [
    "PAPER_TRADES_ARROW_SCHEMA",
    "PaperDriftSimulator",
    "PaperTradeLegEval",
    "PaperTradeRecord",
    "PaperTradeSink",
    "query_paper_trades",
]
