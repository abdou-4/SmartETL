"""Structured response models of the transformation assistant (Phase 4.2).

These pydantic models are the structured-output contract between the
model and SmartETL, exactly like the Phase 4.1 mapping contract. Every
AI answer passes through
``AIService.generate_structured(request, TransformationProposal)``, so
the validation here runs on EVERY response - a provider that claims
structured output does NOT bypass it (Phase 4.0 rule: local validation
is always authoritative).

The model-reported ``confidence`` is NOT treated as a calibrated
probability anywhere in SmartETL: the interface displays it as a plain
model estimate next to the deterministic checks.

The AI proposes transformations as CONFIGURATION DATA (a name from the
registry plus a parameter object). Nothing here is ever executed as
code: the only execution path is the engine's own deterministic
transformations, applied by the dry-run preview and by the normal
pipeline run.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ProposedTransformation(BaseModel):
    """One proposed transformation step (configuration data, not code).

    ``column`` is the PRIMARY affected column - ``None`` for
    dataset-level recommendations (``deduplicate`` without a subset,
    for example). ``parameters`` must contain ONLY the option keys the
    registry declares for ``transformation`` (no ``step`` key - the
    assistant builds the final step dict itself).
    """

    model_config = ConfigDict(extra="forbid")

    column: str | None = None
    transformation: str = Field(min_length=1)
    parameters: dict[str, Any] = Field(default_factory=dict)
    reason: str = Field(default="")
    expected_benefit: str = Field(default="")
    risks: list[str] = Field(default_factory=list)
    confidence: float = Field(ge=0.0, le=1.0)


class TransformationProposal(BaseModel):
    """The complete structured answer expected from the model.

    ``warnings`` lets the model report needs it could NOT express with
    the registered transformations (the assistant explains the
    limitation instead of generating executable code). The deterministic
    validator recomputes everything checkable and treats model warnings
    as additional context, never as a validation verdict.
    """

    model_config = ConfigDict(extra="forbid")

    recommendations: list[ProposedTransformation] = Field(
        default_factory=list)
    warnings: list[str] = Field(default_factory=list)


__all__ = ["ProposedTransformation", "TransformationProposal"]
