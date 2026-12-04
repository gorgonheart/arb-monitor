"""Pydantic v2 domain models for arb_monitor."""

from arb_monitor.models.alert import (
    AIDiligenceResult,
    AnomalyCandidate,
    AutomationComplexityAssessment,
    SecurityReport,
    TradeScaleAssessment,
    VenueAssetRiskAssessment,
)
from arb_monitor.models.analysis import (
    AIVerdictLabel,
    CapacityProfile,
    RawSpreadCandidate,
    RouteType,
    SpreadSimulation,
    StabilityMetrics,
    SweetSpotLabel,
    VerifiedSpreadRecord,
)
from arb_monitor.models.asset import (
    CanonicalAsset,
    ChainInfo,
    QuoteTokenInfo,
    VenueAssetMapping,
)
from arb_monitor.models.handoff import (
    CycleTelemetryRecord,
    ExecutionCandidatePacket,
    ExecutionLegSpec,
    HandoffCycleSnapshot,
    HandoffTier,
    MEVExposureLevel,
    RiskProfile,
    ScoreBreakdown,
)
from arb_monitor.models.market import (
    BridgeQuoteLadder,
    BridgeQuoteTier,
    CoarseQuote,
    DexQuoteLadder,
    DexQuoteTier,
    OrderBookLevel,
    OrderBookSnapshot,
)
from arb_monitor.models.path import (
    CandidatePath,
    LegKind,
    MultiHopSimulation,
    PathLegSpec,
    SimulatedLegResult,
)

AnomalyCandidate.model_rebuild()

__all__ = [
    "AIDiligenceResult",
    "AIVerdictLabel",
    "AnomalyCandidate",
    "AutomationComplexityAssessment",
    "BridgeQuoteLadder",
    "BridgeQuoteTier",
    "CandidatePath",
    "CanonicalAsset",
    "CapacityProfile",
    "ChainInfo",
    "CoarseQuote",
    "CycleTelemetryRecord",
    "DexQuoteLadder",
    "DexQuoteTier",
    "ExecutionCandidatePacket",
    "ExecutionLegSpec",
    "HandoffCycleSnapshot",
    "HandoffTier",
    "LegKind",
    "MEVExposureLevel",
    "MultiHopSimulation",
    "OrderBookLevel",
    "OrderBookSnapshot",
    "PathLegSpec",
    "QuoteTokenInfo",
    "RawSpreadCandidate",
    "RiskProfile",
    "RouteType",
    "ScoreBreakdown",
    "SecurityReport",
    "SimulatedLegResult",
    "SpreadSimulation",
    "StabilityMetrics",
    "SweetSpotLabel",
    "TradeScaleAssessment",
    "VenueAssetMapping",
    "VenueAssetRiskAssessment",
    "VerifiedSpreadRecord",
]
