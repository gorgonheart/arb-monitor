"""Security audit, AI due diligence, and alert payload models."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

from arb_monitor.models.analysis import CapacityProfile, RawSpreadCandidate, StabilityMetrics

if TYPE_CHECKING:
    from arb_monitor.models.handoff import ExecutionLegSpec, RiskProfile


class SecurityReport(BaseModel):
    """On-chain token security & tax checks (GoPlus EVM + Solana Token-2022)."""

    chain_id: str
    contract_address: str
    buy_tax: float = 0.0
    sell_tax: float = 0.0
    transfer_tax: float = 0.0
    transfer_fee: float = 0.0
    is_honeypot: bool = False
    transfer_pausable: bool = False
    is_mintable: bool = False
    can_take_back_ownership: bool = False
    is_blacklisted: bool = False
    max_combined_tax_threshold: float = 0.15

    @property
    def effective_transfer_tax(self) -> float:
        """Effective transfer tax combining EVM transfer_tax and Solana Token-2022 transfer_fee."""
        return max(self.transfer_tax, self.transfer_fee)

    @property
    def hard_reject(self) -> bool:
        """Whether the token fails mandatory hard-reject safety gates."""
        combined_tax = self.buy_tax + self.sell_tax + self.effective_transfer_tax
        return (
            self.is_honeypot
            or self.transfer_pausable
            or combined_tax > self.max_combined_tax_threshold
        )

    @property
    def risk_flags(self) -> list[str]:
        """Structured list of triggered security and tax risk flags."""
        flags: list[str] = []
        if self.is_honeypot:
            flags.append("HONEYPOT")
        if self.transfer_pausable:
            flags.append("TRANSFER_PAUSABLE")
        if (self.buy_tax + self.sell_tax + self.effective_transfer_tax) > self.max_combined_tax_threshold:
            flags.append("HIGH_COMBINED_TAX")
        if self.is_mintable:
            flags.append("MINTABLE")
        if self.can_take_back_ownership:
            flags.append("OWNERSHIP_RECLAIMABLE")
        if self.is_blacklisted:
            flags.append("BLACKLIST_ENABLED")
        return flags


class VenueAssetRiskAssessment(BaseModel):
    """Stage 3 LLM assessment of venue counterparty/wallet risk and token/asset structural risk."""

    risk_level: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    asset_risks: list[str] = Field(default_factory=list)
    venue_risks: list[str] = Field(default_factory=list)
    search_findings: str = Field(default="", max_length=400)


class AutomationComplexityAssessment(BaseModel):
    """Stage 3 LLM assessment of engineering complexity to automate this arbitrage route."""

    complexity_level: Literal["LOW", "MEDIUM", "HIGH", "PROHIBITIVE"]
    estimated_build_effort: str = Field(default="", max_length=200)
    key_blockers: list[str] = Field(default_factory=list)


class TradeScaleAssessment(BaseModel):
    """Stage 3 LLM assessment of realistic single-clip and daily tradable capacity."""

    estimated_single_trade_usd: float = Field(default=0.0, ge=0.0)
    estimated_daily_capacity_usd: float = Field(default=0.0, ge=0.0)
    scale_tier: Literal[
        "MICRO_<1K",
        "SMALL_1K_10K",
        "MEDIUM_10K_100K",
        "LARGE_>100K",
    ] = "MICRO_<1K"
    scaling_bottleneck: str = Field(default="", max_length=300)


class FalsificationAxisResult(BaseModel):
    """Single adversarial falsification check result (PASS / FAIL / UNKNOWN)."""

    status: Literal["PASS", "FAIL", "UNKNOWN"] = "UNKNOWN"
    evidence: str = Field(default="", max_length=240)


class FalsificationMatrix(BaseModel):
    """Mandatory 5-axis adversarial falsification checklist for Stage 3 AI audit."""

    U1_unit_parity: FalsificationAxisResult = Field(default_factory=FalsificationAxisResult)
    U2_settlement_path: FalsificationAxisResult = Field(default_factory=FalsificationAxisResult)
    U3_liquidity_reality: FalsificationAxisResult = Field(default_factory=FalsificationAxisResult)
    U4_route_dominance: FalsificationAxisResult = Field(default_factory=FalsificationAxisResult)
    U5_offchain_events: FalsificationAxisResult = Field(default_factory=FalsificationAxisResult)


class AIDiligenceResult(BaseModel):
    """Strict structured output contract for the Stage 3 AI risk auditor."""

    verdict: Literal[
        "HIGH_CONFIDENCE_OPPORTUNITY",
        "SPECULATIVE_OPPORTUNITY",
        "LIKELY_TRAP",
        "CONFIRMED_SCAM_OR_BLOCKED",
    ]
    risk_score: int = Field(ge=1, le=10, description="1=lowest risk, 10=certain trap")
    root_cause_category: Literal[
        "NEW_LISTING_FRAGMENTATION",
        "BRIDGE_LIQUIDITY_IMBALANCE",
        "TAIL_EXCHANGE_PUMP",
        "WALLET_MAINTENANCE_OR_DELISTING",
        "CONTRACT_EXPLOIT_OR_MINT",
        "HONEYPOT_OR_HIDDEN_TAX",
        "TOKEN_MIGRATION_MISMATCH",
        "UNIT_OR_MULTIPLIER_MISMATCH",
        "PHANTOM_LIQUIDITY_TRAP",
        "DOMINATED_OR_STALE_ROUTE",
        "UNKNOWN",
    ]
    recommended_max_capital_usd: float
    venue_asset_risk: VenueAssetRiskAssessment | None = None
    automation_complexity: AutomationComplexityAssessment | None = None
    trade_scale: TradeScaleAssessment | None = None
    falsification_matrix: FalsificationMatrix | None = None
    stability_assessment: str = Field(default="", max_length=300)
    red_flags: list[str] = Field(default_factory=list)
    evidence_summary: str = Field(default="", max_length=500)
    verification_checklist_for_human: list[str] = Field(default_factory=list)


class AnomalyCandidate(BaseModel):
    """Verified Stage 2 anomaly passed to the FSM and Stage 3 AI analyst."""

    raw_candidate: RawSpreadCandidate
    capacity: CapacityProfile
    stability: StabilityMetrics
    security: SecurityReport | None = None
    trigger_net_spread_pct: float
    wallet_status_verified: bool = True
    price_trajectory: list[dict] = Field(default_factory=list)
    path_summary: str | None = None
    multihop_legs: list[ExecutionLegSpec] | None = None
    risk_profile: RiskProfile | None = None
    token_parity: dict[str, Any] | None = None
