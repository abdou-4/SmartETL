"""Structured response models of the AI Data Quality Assistant (4.3).

These pydantic models are the structured-output contract between the model
and SmartETL, exactly like the Phase 4.1 mapping and Phase 4.2
transformation contracts. Every AI answer passes through
``AIService.generate_structured(request, QualityAnalysis)``, so the
validation here runs on EVERY response - a provider that claims structured
output does NOT bypass it (Phase 4.0 rule: local validation is always
authoritative).

The hard rule of this phase: the deterministic quality engine produces the
FACTS (rule names, columns, counts, severities). The model produces only
the INTERPRETATION (explanations, hypotheses, priorities, recommended
actions). Enforced by construction:

- every model has ``extra="forbid"`` - a fabricated metric field
  (``affected``, ``checked``, ``affected_pct``, ``severity`` ...) makes the
  WHOLE answer fail schema validation, so fabricated counts can never
  reach the interface;
- there is no count field in the contract at all: the deterministic counts
  are attached by ``ai.quality.validation`` from the real report;
- ``PossibleCause.type`` only accepts ``"hypothesis"`` - model hypotheses
  can never be presented as verified facts;
- ``priority`` is a recommendation vocabulary (critical/high/medium/low),
  clearly separated from the deterministic severity;
- nothing here is ever executed: transformation recommendations become
  CONFIGURATION DATA validated against the real registry, quality-rule
  recommendations become CONFIGURATION DATA validated against the real
  rule registry.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

# Action vocabulary of the assistant. Only these types can be approved:
ACTION_TYPES = ("inspect_records", "transformation", "quality_rule",
                "investigate_source", "process_change")

# Recommendation vocabulary of the assistant (NOT the deterministic
# severities error/warning/info of the quality engine).
PRIORITIES = ("critical", "high", "medium", "low")


class PossibleCause(BaseModel):
    """One possible cause of a finding - ALWAYS a labeled hypothesis.

    The model cannot ship a cause without the ``"hypothesis"`` type: the
    interface can therefore show every cause under an explicit
    "hypothesis - not verified" label without trusting its prose.
    """

    model_config = ConfigDict(extra="forbid")

    description: str = Field(min_length=1)
    type: Literal["hypothesis"] = "hypothesis"


class RecommendedAction(BaseModel):
    """One recommended next step (configuration data, never code).

    ``transformation`` is the name of a REGISTERED transformation (checked
    against the real registry in ``ai.quality.validation``); ``parameters``
    must contain only the option keys that transformation declares.
    ``rule`` is a proposed quality-rule configuration dict (its ``type``
    is checked against the real quality rule registry). An action the
    registry cannot express must set ``supported=false`` and explain why -
    inventing a name fails deterministic validation instead.
    """

    model_config = ConfigDict(extra="forbid")

    action_type: Literal[ACTION_TYPES]  # type: ignore[valid-type]
    description: str = Field(min_length=1)
    transformation: str | None = None
    parameters: dict[str, Any] = Field(default_factory=dict)
    rule: dict[str, Any] | None = None
    supported: bool = True
    unsupported_reason: str | None = None


class QualityFindingAnalysis(BaseModel):
    """The AI interpretation of ONE deterministic quality finding.

    ``rule_name`` must reference a rule of the deterministic report
    (validated locally). The model has NO count fields - the real
    affected/checked numbers are attached from the report by the validator.
    """

    model_config = ConfigDict(extra="forbid")

    rule_name: str = Field(min_length=1)
    column: str | None = None
    stage: str | None = None
    dataset: str | None = None
    summary: str = Field(min_length=1)
    explanation: str = Field(min_length=1)
    possible_causes: list[PossibleCause] = Field(default_factory=list)
    consequences: list[str] = Field(default_factory=list)
    recommended_actions: list[RecommendedAction] = Field(default_factory=list)
    priority: Literal["critical", "high", "medium", "low"]
    priority_reason: str = Field(default="")
    confidence: float = Field(ge=0.0, le=1.0)


class QualityAnalysis(BaseModel):
    """The complete structured answer expected from the model.

    ``overall_notes`` is free context (no scores, no invented problems);
    ``warnings`` lets the model report what it could NOT address.
    """

    model_config = ConfigDict(extra="forbid")

    findings: list[QualityFindingAnalysis] = Field(default_factory=list)
    overall_notes: str | None = None
    warnings: list[str] = Field(default_factory=list)


__all__ = ["ACTION_TYPES", "PRIORITIES", "PossibleCause", "RecommendedAction",
           "QualityFindingAnalysis", "QualityAnalysis"]
