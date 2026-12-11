"""AI Data Quality Assistant service (Phase 4.3).

The facade the interface talks to. It sits ON TOP of the Phase 4.0
``AIService`` - it never talks to a provider SDK, never reads config.yaml
or ``.env`` and never decides anything the user must approve. It consumes
the REAL deterministic quality results (the prerequisite engine); it does
not modify the engine and never re-computes any quality metric.

Flow of one analysis request:

1. the caller builds the payload (``ai.quality.request``) from the real
   quality report of the selected dataset, its schema statistics, the
   REAL rule-type and transformation registries and the (optional)
   destination prioritization metadata;
2. ``generate()`` renders the prompt template
   (``ai.prompts.quality.QUALITY_ANALYSIS_TEMPLATE``) with the payload
   and sends ONE ``AIService.generate_structured`` request - provider,
   model, timeout and usage tracking are the AI service's job;
3. the answer is validated locally against the pydantic contract
   (``QualityAnalysis``) by the AI service itself;
4. ``validate()`` re-checks the parsed analysis deterministically: every
   finding must reference a rule of the real report, the REAL counts are
   attached from the report, transformation actions are checked against
   the real transformation registry and quality-rule actions against the
   real rule registry (``ai.quality.validation``).

Nothing is saved anywhere by this module: approved recommendations go
back to the interface, and saving happens through the existing
configuration-management service after explicit user approval. No data
is ever modified, no ETL is ever executed here. AI failure never affects
deterministic profiling or ordinary ETL execution.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ai.exceptions import AIError
from ai.prompts.quality import QUALITY_ANALYSIS_TEMPLATE
from ai.quality import history as history_module
from ai.quality import request as request_module
from ai.quality import validation as validation_module
from ai.quality.schemas import QualityAnalysis
from ai.quality.validation import (QualityValidation, validate_analysis)
from ai.schemas import AIRequest


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class QualityResult:
    """What one generation attempt produced (display-safe)."""

    analysis: QualityAnalysis | None = None
    response_meta: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    error_category: str | None = None

    @property
    def ok(self) -> bool:
        return self.analysis is not None and self.error is None


class QualityAssistantService:
    """One assistant instance per app run, built on the shared AI service."""

    def __init__(self, ai_service: Any) -> None:
        self._ai = ai_service

    # ---- generation -------------------------------------------------------- #

    def generate(self, payload: dict,
                 provider: str | None = None,
                 timeout: float = 120.0) -> QualityResult:
        """Run ONE analysis request through the shared AI service.

        ``provider`` selects an enabled provider (``None`` = the
        configured default). No fallback, no retry, no provider
        switching: every AI error surfaces with its category for the
        interface. The payload must be the output of
        ``ai.quality.request.build_payload``.
        """
        if not isinstance(payload, dict) \
                or not payload.get("quality_report") \
                or "rule_descriptions" not in payload:
            return QualityResult(
                error="The analysis payload is incomplete - run the "
                      "deterministic quality checks first.",
                error_category="config")
        try:
            system_instructions, user_content = \
                QUALITY_ANALYSIS_TEMPLATE.format(
                    quality_report=request_module.payload_as_text(
                        payload.get("quality_report")),
                    dataset_schema=request_module.payload_as_text(
                        payload.get("dataset")),
                    rule_descriptions=request_module.payload_as_text(
                        payload.get("rule_descriptions") or []),
                    action_registry=request_module.payload_as_text(
                        payload.get("action_registry") or {}),
                    destination_context=request_module.payload_as_text(
                        (payload.get("destinations") or []) or None),
                    sample_values=request_module.payload_as_text(
                        payload.get("sample_values"))
                    if payload.get("include_sample_values") else "null")
        except Exception as exc:  # PromptError and template problems
            return QualityResult(
                error=f"The analysis prompt could not be built: {exc}",
                error_category="config")
        request = AIRequest(
            task_name="quality_analysis",
            system_instructions=system_instructions,
            user_content=user_content,
            provider=provider,
            schema=QualityAnalysis,
            timeout=timeout)
        try:
            response = self._ai.generate_structured(request, QualityAnalysis)
        except AIError as exc:
            return QualityResult(
                error=str(exc),
                error_category=getattr(exc, "category", "error"))
        return QualityResult(
            analysis=response.structured
            if isinstance(response.structured, QualityAnalysis) else None,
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

    def validate(self, analysis: QualityAnalysis,
                 deterministic_results: list[dict],
                 dataset_columns: list[str] | None = None,
                 dataset_label: str = "",
                 stage: str | None = None,
                 metrics: dict | None = None,
                 existing_check_names: list[str] | None = None,
                 ) -> QualityValidation:
        """Deterministic validation (delegated, kept here for symmetry)."""
        return validate_analysis(
            analysis, deterministic_results,
            dataset_columns=dataset_columns, dataset_label=dataset_label,
            stage=stage, metrics=metrics,
            existing_check_names=existing_check_names)

    # ---- decision history --------------------------------------------------- #

    def record_decisions(self, entries: list[dict],
                         config_path: str | Path,
                         history_path: str | Path | None = None,
                         ) -> str | None:
        """Append decision records to the JSONL history (best effort).

        Returns the path when the records were written, ``None`` when
        history could not be written (never raises - history must not
        break the interface).
        """
        if not entries:
            return None
        target = history_path or history_module.default_history_path(
            config_path)
        return history_module.append_entries(target, entries)

    def history_recent(self, config_path: str | Path,
                       limit: int = 10) -> list[dict]:
        """Recent decision records, newest first (identifiers only)."""
        return history_module.read_entries(
            history_module.default_history_path(config_path), limit)


__all__ = ["QualityResult", "QualityAssistantService", "QualityValidation",
           "validate_analysis", "validation_module", "request_module",
           "history_module", "QualityAnalysis"]
