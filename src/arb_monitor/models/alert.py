"""Security audit, AI due diligence, and alert payload models."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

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
        "UNKNOWN",
    ]
    recommended_max_capital_usd: float
    stability_assessment: str = Field(max_length=300)
    red_flags: list[str]
    evidence_summary: str = Field(max_length=500)
    verification_checklist_for_human: list[str]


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
