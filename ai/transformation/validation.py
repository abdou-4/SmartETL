"""Deterministic validation of AI transformation recommendations (4.2).

After the model answers, SmartETL re-checks EVERYTHING locally. The AI
never overrides deterministic validation:

- transformation names are checked against the REAL registry
  (``ai.transformation.registry``) - an invented name is rejected;
- parameters are validated with the engine's own ``register_transform``
  validators (the same checks ``etl.py validate-config`` runs);
- column references must exist in the column state AT THE STEP'S
  POSITION: the validator simulates the column-set evolution through the
  existing steps and the preceding recommendations (rename /
  select_columns / add_column change it), so both missing columns and
  incorrect ordering are caught deterministically;
- duplicate recommendations (same transformation + same parameters) are
  rejected; a recommendation that merely repeats an existing configured
  step is reported as a warning (redundant, not harmful);
- destination compatibility is recomputed when a destination schema and
  an approved Phase 4.1 mapping are available: type compatibility,
  uncovered destination columns, unmapped source columns and value
  lengths that may exceed destination character limits.

Issues are split into ``errors`` (the affected recommendation cannot be
approved, previewed or saved) and ``warnings`` (displayed). No automatic
type conversion is generated, no SQL, no Python - a recommendation the
registry cannot express is explained instead.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

from ai.mapping.validation import type_compatibility
from ai.transformation import registry as registry_module
from ai.transformation.schemas import (ProposedTransformation,
                                       TransformationProposal)

# Destination type tokens that may carry a character-length limit.
_LENGTH_TYPE_TOKENS = ("varchar", "character varying", "char", "string")
_LENGTH_PATTERN = re.compile(r"\((\d+)\)")


def build_step(recommendation: ProposedTransformation) -> dict[str, Any]:
    """The engine step dict of one recommendation (``{"step": name, ...}``).

    The parameters the model returned become CONFIGURATION DATA of a
    registered transformation - nothing else is ever built from an AI
    answer.
    """
    return {"step": str(recommendation.transformation),
            **dict(recommendation.parameters or {})}


def _parameters_key(name: str, parameters: dict) -> str:
    """A stable identity of one step (transformation + parameters)."""
    try:
        normalized = json.dumps(parameters, sort_keys=True, default=str)
    except (TypeError, ValueError):
        normalized = repr(parameters)
    return f"{name}::{normalized}"


# ---- the validation result ------------------------------------------------- #


@dataclass
class TransformationIssue:
    """One deterministic validation finding (safe to display)."""

    level: str          # "error" | "warning"
    code: str           # short machine-readable tag
    message: str
    column: str | None = None
    index: int | None = None    # position in the proposal (1-based)

    def as_dict(self) -> dict[str, Any]:
        return {"level": self.level, "code": self.code,
                "message": self.message, "column": self.column,
                "index": self.index}


@dataclass
class ValidatedTransformation:
    """One recommendation with the deterministic verdicts attached."""

    index: int                          # 1-based position in the proposal
    column: str | None
    transformation: str
    parameters: dict[str, Any]
    reason: str
    expected_benefit: str
    risks: list[str]
    confidence: float
    step: dict[str, Any]                # the engine step dict
    issues: list[TransformationIssue] = field(default_factory=list)
    already_configured: bool = False    # duplicates an existing step
    matches_existing: bool = False      # an existing step does this exact work

    @property
    def valid(self) -> bool:
        """True when no ERROR-level issue was found for THIS entry."""
        return not any(issue.level == "error" for issue in self.issues)


@dataclass
class TransformationValidation:
    """The complete deterministic validation of one proposal."""

    recommendations: list[ValidatedTransformation] = field(
        default_factory=list)
    issues: list[TransformationIssue] = field(default_factory=list)

    @property
    def valid(self) -> bool:
        """True when no ERROR-level issue was found at all."""
        return not any(issue.level == "error" for issue in self.issues)

    def errors(self) -> list[TransformationIssue]:
        return [issue for issue in self.issues if issue.level == "error"]

    def warnings(self) -> list[TransformationIssue]:
        return [issue for issue in self.issues if issue.level == "warning"]


# ---- destination compatibility helpers ------------------------------------- #


def _destination_length_limit(destination_type: str | None) -> int | None:
    """The character limit of a destination text type (``varchar(50)``),
    or ``None`` when the type has none or is not a text type."""
    lowered = str(destination_type or "").lower()
    if not any(token in lowered for token in _LENGTH_TYPE_TOKENS):
        return None
    match = _LENGTH_PATTERN.search(lowered)
    return int(match.group(1)) if match else None


def destination_compatibility_warnings(
        destination_schema: dict | None,
        approved_mapping: dict | None,
        source_columns: list[str],
        source_dtypes: dict[str, str] | None = None,
        text_max_lengths: dict[str, int] | None = None,
        ) -> list[TransformationIssue]:
    """Deterministic destination-compatibility findings (warnings only).

    Requires an AVAILABLE destination schema - an unavailable destination
    produces no findings (there is nothing reliable to check, and columns
    are never invented). All findings are warnings: they describe
    preparation needs, never automatic changes.
    """
    issues: list[TransformationIssue] = []
    if not destination_schema or not destination_schema.get("available"):
        return issues
    mapping = {str(source): str(dest)
               for source, dest in (approved_mapping or {}).items()}
    destination_names = [str(column["name"])
                         for column in destination_schema.get("columns") or []
                         if isinstance(column, dict) and column.get("name")]
    destination_types = {str(column["name"]): str(column.get("type", ""))
                         for column in destination_schema.get("columns") or []
                         if isinstance(column, dict) and column.get("name")}
    dtypes = {str(name): str(dtype)
              for name, dtype in (source_dtypes or {}).items()}
    lengths = {str(name): int(value)
               for name, value in (text_max_lengths or {}).items()}

    covered = set(mapping.values())
    for name in destination_names:
        if name not in covered:
            issues.append(TransformationIssue(
                "warning", "destination_not_covered",
                f"Destination column '{name}' receives no source column in "
                f"the approved mapping - make sure something populates it "
                f"(or that the destination fills it itself).",
                column=name))
    mapped_sources = set(mapping)
    for name in source_columns:
        if name not in mapped_sources:
            issues.append(TransformationIssue(
                "warning", "source_not_mapped",
                f"Source column '{name}' is not part of the approved "
                f"mapping - it can be dropped with select_columns if it "
                f"is unnecessary.",
                column=name))
    for source, destination in mapping.items():
        if source not in source_columns:
            continue
        verdict = type_compatibility(dtypes.get(source),
                                     destination_types.get(destination))
        if verdict == "incompatible":
            issues.append(TransformationIssue(
                "warning", "incompatible_types",
                f"Mapped pair '{source}' -> '{destination}' is type-"
                f"incompatible ({dtypes.get(source, 'unknown type')} into "
                f"{destination_types.get(destination, '?')}) - no "
                f"registered transformation converts types, so this needs "
                f"a different data preparation.",
                column=source))
        limit = _destination_length_limit(destination_types.get(destination))
        observed = lengths.get(source)
        if limit is not None and observed is not None and observed > limit:
            issues.append(TransformationIssue(
                "warning", "value_exceeds_destination_length",
                f"Values of '{source}' reach {observed} characters but "
                f"'{destination}' is {destination_types.get(destination)} "
                f"(limit {limit}) - values may be rejected or truncated on "
                f"load.",
                column=source))
    return issues


# ---- the validator ---------------------------------------------------------- #


def validate_proposal(proposal: TransformationProposal,
                      source_columns: list[str],
                      existing_transforms: list[dict] | None = None,
                      source_profile: dict | None = None,
                      destination_schema: dict | None = None,
                      approved_mapping: dict | None = None,
                      ) -> TransformationValidation:
    """Validate a proposal against the REAL registry and the REAL schemas.

    ``source_columns`` - the column names of the selected dataset (from
    the profiling engine); ``existing_transforms`` - the configured
    ``pipeline.transforms`` (the recommendations are checked as if they
    ran AFTER them, which is how the interface saves them by default);
    ``source_profile`` - the profile of the selected dataset (used for
    the destination length checks); ``destination_schema`` /
    ``approved_mapping`` - the inspected destination and its Phase 4.1
    ``column_mapping`` when one was selected.
    """
    initial = [str(name) for name in source_columns]
    source_set = set(initial)
    existing = [dict(step) for step in (existing_transforms or [])
                if isinstance(step, dict)]
    existing_keys = {_parameters_key(str(step.get("step")),
                                     {key: value for key, value
                                      in step.items() if key != "step"})
                     for step in existing}

    validation = TransformationValidation()
    seen_keys: dict[str, int] = {}

    # Column state: the existing configuration runs first.
    column_state = registry_module.columns_after_steps(existing, initial)

    for index, recommendation in enumerate(proposal.recommendations,
                                           start=1):
        issues: list[TransformationIssue] = []
        step = build_step(recommendation)
        name = str(recommendation.transformation)
        column = (str(recommendation.column)
                  if recommendation.column is not None else None)

        # 1. Registry + parameter checks (the engine's own validators).
        for message in registry_module.validate_step(step):
            issues.append(TransformationIssue(
                "error", "invalid_recommendation",
                message, column=column, index=index))

        # 2. Column references must exist at this position (missing
        #    columns AND wrong ordering are caught here).
        if registry_module.has_transformation(name):
            referenced = registry_module.step_referenced_columns(step)
            if column is not None:
                referenced = list(dict.fromkeys(referenced + [column]))
            for referenced_column in referenced:
                if referenced_column not in column_state:
                    issues.append(TransformationIssue(
                        "error", "column_not_available",
                        f"'{name}' references column "
                        f"'{referenced_column}', which does not exist at "
                        f"this position of the pipeline (available: "
                        f"{', '.join(column_state) or '(none)'}). Check "
                        f"the step order and the column names.",
                        column=referenced_column, index=index))

        # 3. Duplicate recommendations inside the proposal.
        key = _parameters_key(name, dict(recommendation.parameters or {}))
        if key in seen_keys:
            issues.append(TransformationIssue(
                "error", "duplicate_recommendation",
                f"'{name}' was recommended more than once with the same "
                f"parameters (first at position {seen_keys[key]}) - keep "
                f"one.",
                column=column, index=index))
        else:
            seen_keys[key] = index

        # 4. Redundant with the existing configuration (warning).
        if key in existing_keys:
            issues.append(TransformationIssue(
                "warning", "already_configured",
                f"'{name}' with these parameters is already configured in "
                f"the pipeline - approving it again would add a redundant "
                f"step.",
                column=column, index=index))

        validation.recommendations.append(ValidatedTransformation(
            index=index, column=column, transformation=name,
            parameters=dict(recommendation.parameters or {}),
            reason=str(recommendation.reason),
            expected_benefit=str(recommendation.expected_benefit),
            risks=[str(risk) for risk in recommendation.risks],
            confidence=float(recommendation.confidence),
            step=step, issues=issues,
            already_configured=key in existing_keys,
            matches_existing=key in existing_keys))
        validation.issues.extend(issues)

        # 5. The proposal runs after the existing steps: evolve the state.
        column_state = registry_module.columns_after_steps([step],
                                                           column_state)

    # 6. Destination compatibility (deterministic, warnings only).
    validation.issues.extend(destination_compatibility_warnings(
        destination_schema, approved_mapping, initial,
        source_dtypes=(request_module_source_dtypes(source_profile)),
        text_max_lengths=(request_module_text_lengths(source_profile))))

    # 7. Model warnings as context (never a verdict).
    for message in proposal.warnings:
        validation.issues.append(TransformationIssue(
            "warning", "model_warning", str(message)))

    return validation


def request_module_source_dtypes(profile: dict | None) -> dict[str, str]:
    """dtypes per column from the profiling-engine profile."""
    from ai.transformation import request as request_module  # local: no cycle

    return request_module.source_dtypes_of(profile)


def request_module_text_lengths(profile: dict | None) -> dict[str, int]:
    """Observed maximum text length per column from the profile."""
    from ai.transformation import request as request_module  # local: no cycle

    return request_module.column_max_lengths(profile)


# ---- the final transformation list ------------------------------------------ #


def approved_step_map(validation: TransformationValidation,
                      decisions: dict[int, dict]) -> dict[int, dict]:
    """The approved steps keyed by their 1-based proposal index.

    Same rules as :func:`approved_steps` (explicitly approved, valid
    configuration after manual corrections); the interface uses the map
    for the "replace selected existing steps" mode and to mark which
    steps are NEW in the proposed order.
    """
    steps: dict[int, dict] = {}
    for validated in validation.recommendations:
        decision = decisions.get(validated.index, {})
        if decision.get("decision") != "approved":
            continue
        parameters = decision.get("parameters")
        has_errors = any(issue.level == "error"
                         for issue in validated.issues)
        if has_errors and not isinstance(parameters, dict):
            continue  # invalid as proposed and not manually corrected
        step = ({"step": validated.transformation, **dict(parameters)}
                if isinstance(parameters, dict)
                else dict(validated.step))
        if registry_module.validate_step(step):
            continue  # an invalid manual correction is never saved
        steps[validated.index] = step
    return steps


def approved_steps(validation: TransformationValidation,
                   decisions: dict[int, dict]) -> list[dict]:
    """The approved engine steps after manual review, in proposal order.

    Same rules as :func:`approved_step_map` (explicitly approved, error-
    free unless manually corrected, registry-valid configuration)."""
    steps_by_index = approved_step_map(validation, decisions)
    order = [validated.index for validated in validation.recommendations]
    return [steps_by_index[index] for index in order
            if index in steps_by_index]


def merged_steps(existing_transforms: list[dict],
                 approved: list[dict],
                 replacements: dict[int, dict] | None = None) -> list[dict]:
    """The complete proposed transformation list, in order.

    ``existing_transforms`` - the currently configured steps;
    ``approved`` - the approved recommendations (appended at the end);
    ``replacements`` - optional mapping of EXISTING step index (0-based)
    to the approved step that replaces it (the interface's "replace
    selected existing transformations" mode). The result is a plain
    ordered list - the interface shows it completely before saving and
    the full list is validated again before it reaches the YAML.
    """
    replacements = {int(index): dict(step)
                    for index, step in (replacements or {}).items()}
    result: list[dict] = []
    replaced = set()
    for index, step in enumerate(existing_transforms):
        if index in replacements:
            result.append(dict(replacements[index]))
            replaced.add(index)
        else:
            result.append(dict(step))
    for index in sorted(replacements):
        if index not in replaced:  # replacement beyond the existing list
            result.append(dict(replacements[index]))
    result.extend(dict(step) for step in approved)
    return result


def validate_step_sequence(steps: list[dict],
                           initial_columns: list[str]) -> list[str]:
    """Validate the COMPLETE ordered step list before it is saved.

    This is the final gate of the "Validate the full transformation
    list" workflow step, independent of where the steps came from
    (AI-approved, manually corrected or untouched existing ones):

    - every step passes the registry check (name, options, parameter
      validators - the engine's own rules);
    - every column a step READS exists in the column state AT ITS
      POSITION (rename / select_columns / add_column evolve the state),
      which catches broken orderings across the whole list.

    Returns the list of error messages (empty = the list is valid).
    """
    errors: list[str] = list(registry_module.validate_steps(steps))
    column_state = [str(column) for column in initial_columns]
    for index, step in enumerate(steps, start=1):
        if not isinstance(step, dict) \
                or not registry_module.has_transformation(step.get("step")):
            continue  # already reported by validate_steps
        for referenced in registry_module.step_referenced_columns(step):
            if referenced not in column_state:
                errors.append(
                    f"Transform step {index} ('{step.get('step')}') "
                    f"references column '{referenced}', which does not "
                    f"exist at this position (available: "
                    f"{', '.join(column_state) or '(none)'}).")
        column_state = registry_module.columns_after_steps([step],
                                                           column_state)
    return errors


__all__ = ["TransformationIssue", "ValidatedTransformation",
           "TransformationValidation", "build_step",
           "destination_compatibility_warnings", "validate_proposal",
           "approved_steps", "approved_step_map", "merged_steps",
           "validate_step_sequence",
           "_destination_length_limit", "ProposedTransformation"]
