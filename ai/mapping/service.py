"""Schema Mapping Assistant service (Phase 4.1).

The facade the interface talks to. It sits ON TOP of the Phase 4.0
``AIService`` - it never talks to a provider SDK, never reads config.yaml
or ``.env`` and never decides anything the user must approve.

Flow of one mapping generation:

1. the caller builds the payload (``ai.mapping.request``) from the real
   source profile and the connector-inspected destination schema;
2. ``generate()`` renders the shared prompt template
   (``ai.prompts.mapping.SCHEMA_MAPPING_TEMPLATE``) with the payload and
   sends ONE ``AIService.generate_structured`` request - provider, model,
   timeout and usage tracking are the AI service's job;
3. the answer is validated locally against the pydantic contract
   (``MappingProposal``) by the AI service itself;
4. ``validate()`` re-checks the parsed proposal deterministically against
   the real schemas - errors block, warnings are displayed.

Nothing is saved anywhere by this module: the approved mapping goes back
to the interface, and saving is done through the existing
configuration-management service after explicit user approval.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ai.exceptions import AIError
from ai.mapping import request as request_module
from ai.mapping import validation as validation_module
from ai.mapping.schemas import MappingProposal
from ai.mapping.validation import (MappingValidation, validate_proposal,
                                   final_mapping_from)
from ai.prompts.mapping import SCHEMA_MAPPING_TEMPLATE
from ai.schemas import AIRequest


@dataclass
class MappingResult:
    """What one generation attempt produced (display-safe)."""

    proposal: MappingProposal | None = None
    response_meta: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    error_category: str | None = None

    @property
    def ok(self) -> bool:
        return self.proposal is not None and self.error is None


class SchemaMappingService:
    """One assistant instance per app run, built on the shared AI service."""

    def __init__(self, ai_service: Any) -> None:
        self._ai = ai_service

    # ---- generation -------------------------------------------------------- #

    def generate(self, payload: dict,
                 provider: str | None = None,
                 timeout: float = 120.0) -> MappingResult:
        """Run ONE schema-mapping request through the shared AI service.

        ``provider`` selects an enabled provider (``None`` = the configured
        default). No fallback, no retry, no provider switching: every AI
        error surfaces with its category for the interface.
        """
        if not isinstance(payload, dict) \
                or not payload.get("source") or not payload.get("destination"):
            return MappingResult(
                error="The mapping payload is incomplete - load the source "
                      "and the destination schemas first.",
                error_category="config")
        try:
            system_instructions, user_content = SCHEMA_MAPPING_TEMPLATE.format(
                source_schema=request_module.payload_as_text(
                    payload.get("source")),
                destination_schema=request_module.payload_as_text(
                    payload.get("destination")),
                existing_mapping=request_module.payload_as_text(
                    payload.get("existing_mapping") or {}))
        except Exception as exc:  # PromptError and template problems
            return MappingResult(error=f"The mapping prompt could not be "
                                       f"built: {exc}",
                                 error_category="config")
        request = AIRequest(
            task_name="schema_mapping",
            system_instructions=system_instructions,
            user_content=user_content,
            provider=provider,
            schema=MappingProposal,
            timeout=timeout)
        try:
            response = self._ai.generate_structured(request, MappingProposal)
        except AIError as exc:
            return MappingResult(error=str(exc),
                                 error_category=getattr(exc, "category",
                                                        "error"))
        return MappingResult(
            proposal=response.structured
            if isinstance(response.structured, MappingProposal) else None,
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

    def validate(self, proposal: MappingProposal,
                 source_columns: list[str],
                 destination_schema: dict,
                 existing_mapping: dict | None = None,
                 source_dtypes: dict[str, str] | None = None,
                 ) -> MappingValidation:
        """Deterministic validation (delegated, kept here for symmetry)."""
        return validate_proposal(proposal, source_columns,
                                 destination_schema,
                                 existing_mapping=existing_mapping,
                                 source_dtypes=source_dtypes)

    # ---- final mapping ----------------------------------------------------- #

    @staticmethod
    def final_mapping(validation: MappingValidation,
                      decisions: dict[str, dict] | None = None) -> dict[str, str]:
        """The approved mapping after manual corrections (see
        ``ai.mapping.validation.final_mapping_from``)."""
        return final_mapping_from(validation, decisions)


__all__ = ["MappingResult", "SchemaMappingService", "MappingValidation",
           "validate_proposal", "final_mapping_from",
           "validation_module"]
