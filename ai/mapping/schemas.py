"""Structured response models of the schema mapping assistant (Phase 4.1).

These pydantic models are the structured-output contract between the model
and SmartETL. Every AI answer passes through
``AIService.generate_structured(request, MappingProposal)``, so the
validation here runs on EVERY response - a provider that claims structured
output does NOT bypass it (Phase 4.0 rule: local validation is always
authoritative).

The model-reported ``confidence`` is NOT treated as a calibrated
probability anywhere in SmartETL: the interface displays it as a plain
model estimate next to the deterministic checks.

Model-generated content is returned as DATA - nothing here is ever
executed (no SQL, no Python, no code generation).
"""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

#: The compatibility vocabulary of a proposed mapping. The AI estimates it;
#: the deterministic validator recomputes it and its verdict wins.
CompatibilityStatus = Literal["compatible", "review_required", "incompatible"]


class ProposedMapping(BaseModel):
    """One proposed source column -> destination column link."""

    model_config = ConfigDict(extra="forbid")

    source_column: str = Field(min_length=1)
    destination_column: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    rationale: str = Field(default="")
    compatibility_status: CompatibilityStatus = "review_required"


class MappingProposal(BaseModel):
    """The complete structured answer expected from the model.

    ``unmapped_*`` lists and ``warnings`` let the model report columns it
    deliberately left out and concerns it noticed - the deterministic
    validator recomputes the missing columns itself and treats model
    warnings as additional context, never as a validation verdict.
    """

    model_config = ConfigDict(extra="forbid")

    mappings: list[ProposedMapping] = Field(default_factory=list)
    unmapped_source_columns: list[str] = Field(default_factory=list)
    unmapped_destination_columns: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
