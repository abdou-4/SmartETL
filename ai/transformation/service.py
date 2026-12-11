"""Transformation Recommendation Assistant service (Phase 4.2).

The facade the interface talks to. It sits ON TOP of the Phase 4.0
``AIService`` - it never talks to a provider SDK, never reads config.yaml
or ``.env`` and never decides anything the user must approve. It extends
the Phase 4.1 Schema Mapping Assistant (it consumes its approved
mappings); it does not modify it.

Flow of one recommendation request:

1. the caller builds the payload (``ai.transformation.request``) from
   the real dataset profile, the deterministic quality findings, the
   REAL transformation registry, the existing transformation
   configuration and the (optional) destination context;
2. ``generate()`` renders the shared prompt template
   (``ai.prompts.transformation
   .TRANSFORMATION_RECOMMENDATION_TEMPLATE``) with the payload and sends
   ONE ``AIService.generate_structured`` request - provider, model,
   timeout and usage tracking are the AI service's job;
3. the answer is validated locally against the pydantic contract
   (``TransformationProposal``) by the AI service itself;
4. ``validate()`` re-checks the parsed proposal deterministically
   against the real registry and schemas - errors block, warnings are
   displayed.

Nothing is saved anywhere by this module: the approved steps go back to
the interface, and saving is done through the existing configuration
service after explicit user approval. No ETL is ever executed here.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ai.exceptions import AIError
from ai.prompts.transformation import TRANSFORMATION_RECOMMENDATION_TEMPLATE
from ai.schemas import AIRequest
from ai.transformation import request as request_module
from ai.transformation import validation as validation_module
from ai.transformation.schemas import TransformationProposal
from ai.transformation.validation import (TransformationValidation,
                                          validate_proposal)


@dataclass
class TransformationResult:
    """What one generation attempt produced (display-safe)."""

    proposal: TransformationProposal | None = None
    response_meta: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    error_category: str | None = None

    @property
    def ok(self) -> bool:
        return self.proposal is not None and self.error is None


class TransformationAssistantService:
    """One assistant instance per app run, built on the shared AI service."""

    def __init__(self, ai_service: Any) -> None:
        self._ai = ai_service

    # ---- generation -------------------------------------------------------- #

    def generate(self, payload: dict,
                 provider: str | None = None,
                 timeout: float = 120.0) -> TransformationResult:
        """Run ONE recommendation request through the shared AI service.

        ``provider`` selects an enabled provider (``None`` = the
        configured default). No fallback, no retry, no provider
        switching: every AI error surfaces with its category for the
        interface.
        """
        if not isinstance(payload, dict) \
                or not payload.get("dataset") \
                or not payload.get("transformation_registry"):
            return TransformationResult(
                error="The recommendation payload is incomplete - load "
                      "the dataset profile and the transformation "
                      "registry first.",
                error_category="config")
        try:
            system_instructions, user_content = \
                TRANSFORMATION_RECOMMENDATION_TEMPLATE.format(
                    dataset_profile=request_module.payload_as_text(
                        payload.get("dataset")),
                    quality_findings=request_module.payload_as_text(
                        payload.get("quality_findings") or []),
                    transformation_registry=request_module.payload_as_text(
                        payload.get("transformation_registry") or []),
                    existing_transforms=request_module.payload_as_text(
                        payload.get("existing_transforms") or []),
                    destination_context=request_module.payload_as_text(
                        payload.get("destination")))
        except Exception as exc:  # PromptError and template problems
            return TransformationResult(
                error=f"The recommendation prompt could not be built: "
                      f"{exc}",
                error_category="config")
        request = AIRequest(
            task_name="transformation_recommendation",
            system_instructions=system_instructions,
            user_content=user_content,
            provider=provider,
            schema=TransformationProposal,
            timeout=timeout)
        try:
            response = self._ai.generate_structured(
                request, TransformationProposal)
        except AIError as exc:
            return TransformationResult(
                error=str(exc),
                error_category=getattr(exc, "category", "error"))
        return TransformationResult(
            proposal=response.structured
            if isinstance(response.structured, TransformationProposal)
            else None,
            response_meta={
                "provider": response.provider,
                "model": response.model,
                "duration_ms": response.duration_ms,
                "input_tokens": (response.usage.input_tokens
                                 if response.usage else None),
                "output_tokens": (response.usage.output_tokens
                                  if response.usage else None),
                "total_tokens": (response.usage.total_tokens
                                 if response.usage else None),
                "finish_reason": response.finish_reason,
            })

    # ---- validation -------------------------------------------------------- #

    def validate(self, proposal: TransformationProposal,
                 source_columns: list[str],
                 existing_transforms: list[dict] | None = None,
                 source_profile: dict | None = None,
                 destination_schema: dict | None = None,
                 approved_mapping: dict | None = None,
                 ) -> TransformationValidation:
        """Deterministic validation (delegated, kept here for symmetry)."""
        return validate_proposal(proposal, source_columns,
                                 existing_transforms=existing_transforms,
                                 source_profile=source_profile,
                                 destination_schema=destination_schema,
                                 approved_mapping=approved_mapping)


__all__ = ["TransformationResult", "TransformationAssistantService",
           "TransformationValidation", "validate_proposal",
           "validation_module"]
