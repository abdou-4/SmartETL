"""Phase 4.2 tests: the AI Transformation Recommendation Assistant.

Everything runs with MOCKED AI responses - no SDK, no network, no API key:

- pydantic response contract (confidence bounds, forbidden extra fields,
  missing transformation name);
- the REAL transformation registry discovery (names, options,
  docstrings read from ``etl.TRANSFORMS`` - nothing hardcoded);
- payload construction from the profiling-engine report (metadata only,
  deterministic quality findings, the registry as data, existing
  transforms, optional destination context, opt-in redacted samples,
  sensitive-key stripping);
- the assistant service on top of a mocked AIService (request shape,
  success, AI error, structured-output failure, incomplete payload);
- deterministic validation: unknown transformations, invalid
  parameters, missing columns, incorrect ordering (column-state
  simulation), duplicates, redundant-with-existing warnings,
  destination compatibility findings;
- the final transformation list: approved steps, manual parameter
  corrections, append and replace modes, full-list validation.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from ai.exceptions import AIError, AIStructuredOutputError  # noqa: E402
from ai.schemas import AIResponse  # noqa: E402
from ai.transformation import registry as transform_registry  # noqa: E402
from ai.transformation import request as transform_request  # noqa: E402
from ai.transformation import validation as transform_validation  # noqa: E402
from ai.transformation.schemas import (ProposedTransformation,  # noqa: E402
                                       TransformationProposal)
from ai.transformation.service import (TransformationAssistantService,  # noqa: E402,E501
                                       TransformationResult)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def recommendation(**overrides) -> dict:
    """A well-formed recommendation (the shape of the phase document)."""
    payload = {
        "column": "email",
        "transformation": "trim",
        "parameters": {"columns": ["email"]},
        "reason": "The profile detected leading or trailing whitespace.",
        "expected_benefit": "Standardizes email formatting.",
        "risks": [],
        "confidence": 0.97,
    }
    payload.update(overrides)
    return payload


def proposal_doc(recommendations=None, warnings=None) -> TransformationProposal:
    return TransformationProposal.model_validate({
        "recommendations": recommendations
        if recommendations is not None
        else [recommendation()],
        "warnings": warnings or [],
    })


def profile_report() -> dict:
    """A minimal profile_dataframe-shaped report (as the engine produces)."""
    return {
        "dataset": {"rows": 4, "columns": 3, "missing_cells": 1,
                    "duplicate_rows": 1, "duplicate_records": 2,
                    "empty_rows": 0, "cell_completeness_pct": 91.7},
        "columns": {
            "nom": {"name": "nom", "dtype": "object", "kind": "text",
                    "non_null": 4, "missing": 0, "missing_pct": 0.0,
                    "unique": 4, "min_length": 3, "max_length": 12,
                    "avg_length": 7.5, "leading_trailing_whitespace_count": 2,
                    "top_values": [["  Alice  ", 1], ["Bob", 1]]},
            "email": {"name": "email", "dtype": "object", "kind": "text",
                      "non_null": 3, "missing": 1, "missing_pct": 0.25,
                      "unique": 3, "min_length": 8, "max_length": 20,
                      "avg_length": 14.0,
                      "leading_trailing_whitespace_count": 1,
                      "top_values": [["Alice@Example.COM", 1],
                                     ["bob@example.com", 1]]},
            "ville": {"name": "ville", "dtype": "object", "kind": "text",
                      "non_null": 4, "missing": 0, "missing_pct": 0.0,
                      "unique": 2, "top_values": [["Paris", 2],
                                                  ["paris", 1],
                                                  ["PARIS", 1]]},
        },
        "duplicates": {"duplicate_rows": 1, "duplicate_records": 2,
                       "keys": []},
        "issues": [
            {"category": "whitespace", "column": "email", "count": 1,
             "total": 4, "severity": "warning",
             "detail": "1 value(s) with leading or trailing whitespace."},
            {"category": "categorical_inconsistency", "column": "ville",
             "count": 4, "total": 4, "severity": "info",
             "detail": "1 value group(s) written in different ways."},
        ],
        "quality": None,
    }


SOURCE_COLUMNS = ["nom", "email", "ville"]
SOURCE_DTYPES = {"nom": "object", "email": "object", "ville": "object"}


def destination_schema() -> dict:
    return {
        "type": "postgres", "display_name": "PostgreSQL", "kind": "database",
        "schema": "public", "table": "dim_clients", "file": None,
        "available": True, "error": None,
        "columns": [
            {"name": "client_id", "type": "INTEGER", "nullable": False},
            {"name": "nom_complet", "type": "VARCHAR(10)", "nullable": True},
            {"name": "email", "type": "VARCHAR", "nullable": True},
            {"name": "ville", "type": "VARCHAR", "nullable": True},
        ],
        "primary_key": ["client_id"],
    }


class FakeAIService:
    """Records the request, answers with a fixed structured proposal."""

    def __init__(self, proposal=None, error=None, text=None):
        self.proposal = proposal if proposal is not None else proposal_doc()
        self.error = error
        self.text = text if text is not None else '{"recommendations": []}'
        self.calls = []

    def generate_structured(self, request, schema):
        self.calls.append(request)
        if self.error is not None:
            raise self.error
        return AIResponse(provider="groq", model="llama-3.3-70b",
                          text=self.text, structured=self.proposal,
                          usage=None, duration_ms=15.0)


def transformation_payload() -> dict:
    catalog = transform_registry.transformation_catalog()
    return transform_request.build_payload(
        transform_request_payload_source(),
        transform_request.build_quality_findings(profile_report()),
        catalog,
        existing_transforms=[{"step": "trim", "columns": ["email"]}])


def transform_request_payload_source() -> dict:
    from ai.mapping import source as source_module

    return source_module.build_source_schema(profile_report(), "Combined")


# --------------------------------------------------------------------------- #
# Pydantic response contract
# --------------------------------------------------------------------------- #


def test_proposal_accepts_the_documented_shape():
    proposal = proposal_doc(recommendations=[
        recommendation(),
        recommendation(column="email", transformation="lower",
                       parameters={"columns": ["email"]},
                       reason="Inconsistent capitalization.",
                       expected_benefit="Consistent text representation.",
                       confidence=0.95),
    ])
    assert len(proposal.recommendations) == 2
    assert proposal.recommendations[1].confidence == 0.95
    assert proposal.warnings == []


def test_confidence_outside_bounds_is_rejected():
    with pytest.raises(Exception):
        TransformationProposal.model_validate({
            "recommendations": [recommendation(confidence=1.5)],
            "warnings": []})
    with pytest.raises(Exception):
        TransformationProposal.model_validate({
            "recommendations": [recommendation(confidence=-0.1)],
            "warnings": []})


def test_extra_fields_and_missing_name_are_rejected():
    with pytest.raises(Exception):
        TransformationProposal.model_validate({
            "recommendations": [recommendation(sql="DROP TABLE x")],
            "warnings": []})
    with pytest.raises(Exception):
        TransformationProposal.model_validate({
            "recommendations": [{"column": "email",
                                 "parameters": {"columns": ["email"]}}],
            "warnings": []})


def test_dataset_level_recommendation_allows_null_column():
    entry = ProposedTransformation.model_validate({
        "column": None, "transformation": "deduplicate",
        "parameters": {}, "confidence": 0.8})
    assert entry.column is None


# --------------------------------------------------------------------------- #
# REAL registry discovery
# --------------------------------------------------------------------------- #


def test_catalog_reads_the_actual_registry_dynamically():
    catalog = transform_registry.transformation_catalog()
    names = [entry["name"] for entry in catalog]
    assert names == sorted(etl.TRANSFORMS), \
        "the catalog must mirror the engine registry exactly"
    for entry in catalog:
        _function, allowed, _validator = etl.TRANSFORMS[entry["name"]]
        assert entry["options"] == sorted(allowed)
        assert entry["description"]  # the transformation docstring


def test_has_transformation_and_allowed_options():
    assert transform_registry.has_transformation("trim")
    assert not transform_registry.has_transformation("upper")
    assert not transform_registry.has_transformation("drop_table")
    assert transform_registry.allowed_options("trim") == {"columns"}
    assert transform_registry.allowed_options("rename") == {"mapping"}


def test_validate_step_reuses_the_engine_validators():
    assert transform_registry.validate_step(
        {"step": "trim", "columns": ["email"]}) == []
    assert transform_registry.validate_step(
        {"step": "upper", "columns": ["email"]})
    assert transform_registry.validate_step(
        {"step": "trim", "wrong_option": 1})
    assert transform_registry.validate_step(
        {"step": "trim"})  # missing required 'columns'
    assert transform_registry.validate_step(
        {"step": "filter", "column": "x"})  # missing equals/in
    assert transform_registry.validate_step("not-a-dict")


def test_column_state_simulation():
    steps = [{"step": "select_columns", "columns": ["nom", "email"]},
             {"step": "rename", "mapping": {"nom": "nom_complet"}}]
    assert transform_registry.columns_after_steps(
        steps, ["id", "nom", "email", "ville"]) == ["nom_complet", "email"]
    assert transform_registry.columns_after_steps(
        [{"step": "add_column", "name": "source_tag", "value": "x"}],
        ["nom"]) == ["nom", "source_tag"]
    assert transform_registry.step_referenced_columns(
        {"step": "rename", "mapping": {"nom": "x"}}) == ["nom"]
    assert transform_registry.step_referenced_columns(
        {"step": "add_column", "name": "x", "value": 1}) == []


# --------------------------------------------------------------------------- #
# Payload construction and privacy
# --------------------------------------------------------------------------- #


def test_payload_is_metadata_only_and_strips_sensitive_keys():
    payload = transformation_payload()
    assert payload["dataset"]["dataset"] == "Combined"
    assert [column["name"] for column in payload["dataset"]["columns"]] == \
        SOURCE_COLUMNS
    assert "sample_values" not in payload
    assert payload["include_sample_values"] is False
    # The registry travels as DATA, from the REAL registry.
    registry_names = [entry["name"]
                      for entry in payload["transformation_registry"]]
    assert registry_names == sorted(etl.TRANSFORMS)
    # Sensitive keys never survive, whatever the caller passed.
    poisoned = transform_request.build_payload(
        transform_request_payload_source(), [], [],
        destination_context={"dsn": "postgresql://u:p@h/db",
                             "password": "secret", "table": "dim_clients"})
    assert "dsn" not in json.dumps(poisoned)
    assert "secret" not in json.dumps(poisoned)
    assert poisoned["destination"]["table"] == "dim_clients"


def test_quality_findings_come_from_the_profiling_engine():
    findings = transform_request.build_quality_findings(profile_report())
    categories = {finding["category"] for finding in findings}
    assert "whitespace" in categories
    assert "categorical_inconsistency" in categories
    assert "duplicates" in categories
    for finding in findings:
        assert set(finding) == {"category", "column", "count", "total",
                                "severity", "detail"}


def test_samples_are_opt_in_and_redacted():
    disabled = transform_request.build_samples(profile_report(),
                                               SOURCE_COLUMNS, enabled=False)
    assert disabled is None
    enabled = transform_request.build_samples(profile_report(),
                                              SOURCE_COLUMNS, enabled=True)
    assert enabled is not None
    emails = enabled["email"]
    assert all("Alice@Example" not in value for value in emails)
    assert any("***@Example.COM" == value for value in emails)  # domain kept


def test_destination_context_reports_unavailable_destinations_honestly():
    context = transform_request.build_destination_context(
        {"available": False, "error": "the table does not exist yet",
         "type": "postgres", "columns": [], "primary_key": []},
        approved_mapping={"email": "email"})
    assert context["available"] is False
    assert context["error"] == "the table does not exist yet"
    assert context["approved_column_mapping"] == {"email": "email"}


# --------------------------------------------------------------------------- #
# The assistant service on top of a MOCKED AIService
# --------------------------------------------------------------------------- #


def test_generate_builds_request_and_returns_meta():
    fake = FakeAIService()
    assistant = TransformationAssistantService(fake)
    result = assistant.generate(transformation_payload(), provider="groq")
    assert result.ok
    assert result.proposal.recommendations[0].transformation == "trim"
    assert result.response_meta["provider"] == "groq"
    assert result.response_meta["duration_ms"] == 15.0
    request = fake.calls[0]
    assert request.task_name == "transformation_recommendation"
    assert request.provider == "groq"
    assert request.schema is TransformationProposal
    assert "whitespace" in request.user_content       # findings rendered
    assert "select_columns" in request.user_content   # registry rendered
    assert "dim_clients" not in request.user_content  # no destination loaded
    assert request.system_instructions                # prompt present


def test_generate_renders_destination_context_when_selected():
    fake = FakeAIService()
    assistant = TransformationAssistantService(fake)
    payload = transform_request.build_payload(
        transform_request_payload_source(),
        transform_request.build_quality_findings(profile_report()),
        transform_registry.transformation_catalog(),
        destination_context=transform_request.build_destination_context(
            destination_schema(), {"nom": "nom_complet"}))
    result = assistant.generate(payload, provider="groq")
    assert result.ok
    assert "nom_complet" in fake.calls[0].user_content


def test_generate_requires_dataset_and_registry():
    assistant = TransformationAssistantService(FakeAIService())
    result = assistant.generate({"task": "incomplete"})
    assert not result.ok
    assert result.error_category == "config"


def test_ai_errors_surface_without_retry_or_fallback():
    error = AIError("rate limited", provider="groq", retryable=True)
    error.category = "rate_limit"
    fake = FakeAIService(error=error)
    assistant = TransformationAssistantService(fake)
    result = assistant.generate(transformation_payload(), provider="groq")
    assert not result.ok
    assert result.error_category == "rate_limit"
    assert len(fake.calls) == 1  # exactly ONE request, no retry


def test_structured_output_failure_is_reported():
    error = AIStructuredOutputError("the JSON was invalid",
                                    provider="groq")
    fake = FakeAIService(error=error)
    assistant = TransformationAssistantService(fake)
    result = assistant.generate(transformation_payload(), provider="groq")
    assert not result.ok
    assert "invalid" in result.error


# --------------------------------------------------------------------------- #
# Deterministic validation
# --------------------------------------------------------------------------- #


def validate(proposal, **overrides):
    return transform_validation.validate_proposal(
        proposal, SOURCE_COLUMNS,
        existing_transforms=overrides.get("existing_transforms", []),
        source_profile=overrides.get("source_profile", profile_report()),
        destination_schema=overrides.get("destination_schema"),
        approved_mapping=overrides.get("approved_mapping"))


def test_valid_recommendations_pass():
    proposal = proposal_doc(recommendations=[
        recommendation(),
        recommendation(transformation="lower", confidence=0.95),
    ])
    validation = validate(proposal)
    assert validation.valid
    assert len(validation.recommendations) == 2
    assert all(entry.valid for entry in validation.recommendations)
    assert validation.recommendations[0].step == \
        {"step": "trim", "columns": ["email"]}


def test_unknown_transformation_is_rejected():
    proposal = proposal_doc(recommendations=[
        recommendation(transformation="normalize_email",
                       parameters={"columns": ["email"]})])
    validation = validate(proposal)
    assert not validation.valid
    codes = {issue.code for issue in validation.errors()}
    assert "invalid_recommendation" in codes
    assert "normalize_email" in validation.errors()[0].message


def test_invalid_parameters_are_rejected():
    proposal = proposal_doc(recommendations=[
        recommendation(parameters={})])          # missing 'columns'
    validation = validate(proposal)
    assert not validation.valid
    proposal = proposal_doc(recommendations=[
        recommendation(parameters={"columns": "email"})])  # wrong type
    assert not validate(proposal).valid
    proposal = proposal_doc(recommendations=[
        recommendation(parameters={"columns": ["email"], "on_error": "x"})])
    assert not validate(proposal).valid          # unsupported option


def test_missing_column_is_rejected():
    proposal = proposal_doc(recommendations=[
        recommendation(column="unknown_column",
                       parameters={"columns": ["unknown_column"]})])
    validation = validate(proposal)
    assert not validation.valid
    codes = {issue.code for issue in validation.issues}
    assert "column_not_available" in codes


def test_parameter_columns_must_exist():
    proposal = proposal_doc(recommendations=[
        recommendation(parameters={"columns": ["email", "ghost"]})])
    validation = validate(proposal)
    assert not validation.valid
    assert any("ghost" in issue.message for issue in validation.errors())


def test_incorrect_order_is_rejected_and_correct_order_passes():
    # Wrong: 'lower' on the renamed column BEFORE the rename step.
    wrong = proposal_doc(recommendations=[
        recommendation(column="nom_complet", transformation="lower",
                       parameters={"columns": ["nom_complet"]}),
        recommendation(column="nom", transformation="rename",
                       parameters={"mapping": {"nom": "nom_complet"}},
                       confidence=0.9)])
    validation = validate(wrong)
    assert not validation.valid
    assert any("nom_complet" in issue.message
               for issue in validation.errors())
    # Right: the rename comes first; the column state evolves.
    right = proposal_doc(recommendations=[
        recommendation(column="nom", transformation="rename",
                       parameters={"mapping": {"nom": "nom_complet"}},
                       confidence=0.9),
        recommendation(column="nom_complet", transformation="lower",
                       parameters={"columns": ["nom_complet"]},
                       confidence=0.9)])
    assert validate(right).valid


def test_recommendations_run_after_the_existing_configuration():
    # The existing config renames nom -> nom_complet; a recommendation on
    # the renamed column is valid (it runs afterwards).
    proposal = proposal_doc(recommendations=[
        recommendation(column="nom_complet", transformation="lower",
                       parameters={"columns": ["nom_complet"]})])
    validation = validate(proposal, existing_transforms=[
        {"step": "rename", "mapping": {"nom": "nom_complet"}}])
    assert validation.valid
    # Without that existing step the same recommendation is invalid.
    assert not validate(proposal).valid


def test_duplicate_recommendations_are_rejected():
    proposal = proposal_doc(recommendations=[
        recommendation(),
        recommendation(confidence=0.8)])
    validation = validate(proposal)
    assert not validation.valid
    codes = {issue.code for issue in validation.errors()}
    assert "duplicate_recommendation" in codes


def test_redundant_existing_step_is_a_warning_not_an_error():
    proposal = proposal_doc(recommendations=[recommendation()])
    validation = validate(proposal, existing_transforms=[
        {"step": "trim", "columns": ["email"]}])
    assert validation.valid  # warning only
    entry = validation.recommendations[0]
    assert entry.already_configured
    codes = {issue.code for issue in validation.warnings()}
    assert "already_configured" in codes


def test_model_warnings_are_context_never_verdicts():
    proposal = proposal_doc(warnings=["No registered transformation can "
                                      "reformat dates."])
    validation = validate(proposal)
    assert validation.valid
    assert any(issue.code == "model_warning"
               for issue in validation.warnings())


# --------------------------------------------------------------------------- #
# Destination compatibility findings
# --------------------------------------------------------------------------- #


def test_destination_findings_need_an_available_destination():
    proposal = proposal_doc()
    validation = validate(proposal, destination_schema={"available": False},
                          approved_mapping={"nom": "nom_complet"})
    assert not [issue for issue in validation.issues
                if issue.code.startswith(("destination_", "source_not",
                                          "value_exceeds"))]


def test_uncovered_destination_column_is_reported():
    proposal = proposal_doc()
    validation = validate(proposal, destination_schema=destination_schema(),
                          approved_mapping={"nom": "nom_complet"})
    codes = {issue.code for issue in validation.warnings()}
    assert "destination_not_covered" in codes
    assert "source_not_mapped" in codes


def test_length_exceeding_values_are_reported():
    # 'nom' values reach 12 characters; the destination column is VARCHAR(10).
    proposal = proposal_doc()
    validation = validate(proposal, destination_schema=destination_schema(),
                          approved_mapping={"nom": "nom_complet"})
    messages = [issue.message for issue in validation.warnings()
                if issue.code == "value_exceeds_destination_length"]
    assert messages and "VARCHAR(10)" in messages[0]
    # The untouched 'email' -> 'email' pair (VARCHAR without a limit)
    # produces no length warning.
    validation2 = validate(proposal, destination_schema=destination_schema(),
                           approved_mapping={"email": "email"})
    assert not [issue for issue in validation2.warnings()
                if issue.code == "value_exceeds_destination_length"
                and issue.column == "email"]


def test_type_incompatibility_of_a_mapped_pair_is_reported():
    proposal = proposal_doc()
    schema = destination_schema()
    schema["columns"][0]["type"] = "TIMESTAMP"  # nom (text) -> TIMESTAMP
    validation = validate(proposal, destination_schema=schema,
                          approved_mapping={"nom": "client_id"})
    assert any(issue.code == "incompatible_types"
               for issue in validation.warnings())


# --------------------------------------------------------------------------- #
# The final transformation list
# --------------------------------------------------------------------------- #


def decisions_of(validation, overrides=None) -> dict:
    decisions = {entry.index: {"decision": None, "parameters": None,
                               "replace_index": None}
                 for entry in validation.recommendations}
    decisions.update(overrides or {})
    return decisions


def test_approved_steps_keeps_only_explicit_approvals():
    validation = validate(proposal_doc(recommendations=[
        recommendation(),
        recommendation(transformation="lower", confidence=0.9)]))
    decisions = decisions_of(validation, {
        1: {"decision": "approved", "parameters": None},
        2: {"decision": "rejected", "parameters": None}})
    steps = transform_validation.approved_steps(validation, decisions)
    assert steps == [{"step": "trim", "columns": ["email"]}]


def test_manual_parameter_corrections_are_used_and_validated():
    validation = validate(proposal_doc())
    decisions = decisions_of(validation, {
        1: {"decision": "approved",
            "parameters": {"columns": ["email", "nom"]}}})
    steps = transform_validation.approved_steps(validation, decisions)
    assert steps == [{"step": "trim", "columns": ["email", "nom"]}]
    # An INVALID manual correction is never saved (deterministic rule).
    decisions = decisions_of(validation, {
        1: {"decision": "approved", "parameters": {"ghost": True}}})
    assert transform_validation.approved_steps(validation, decisions) == []


def test_merged_steps_append_mode():
    existing = [{"step": "trim", "columns": ["email"]}]
    merged = transform_validation.merged_steps(
        existing, [{"step": "lower", "columns": ["email"]}], {})
    assert merged == [{"step": "trim", "columns": ["email"]},
                      {"step": "lower", "columns": ["email"]}]


def test_merged_steps_replace_mode():
    existing = [{"step": "trim", "columns": ["email"]},
                {"step": "lower", "columns": ["ville"]}]
    merged = transform_validation.merged_steps(
        existing, [], {0: {"step": "deduplicate", "subset": ["email"]}})
    assert merged == [{"step": "deduplicate", "subset": ["email"]},
                      {"step": "lower", "columns": ["ville"]}]


def test_validate_step_sequence_catches_broken_lists():
    good = [{"step": "rename", "mapping": {"nom": "nom_complet"}},
            {"step": "trim", "columns": ["nom_complet"]}]
    assert transform_validation.validate_step_sequence(good, ["nom"]) == []
    bad = [{"step": "trim", "columns": ["nom_complet"]},
           {"step": "rename", "mapping": {"nom": "nom_complet"}}]
    errors = transform_validation.validate_step_sequence(bad, ["nom"])
    assert errors and "does not exist at this position" in errors[0]
    unknown = [{"step": "upper", "columns": ["nom"]}]
    assert transform_validation.validate_step_sequence(unknown, ["nom"])


def test_full_workflow_from_proposal_to_saved_list():
    """Generate (mocked) -> validate -> approve -> merge -> validate."""
    fake = FakeAIService(proposal=proposal_doc(recommendations=[
        recommendation(),
        recommendation(column="ville", transformation="lower",
                       parameters={"columns": ["ville"]},
                       confidence=0.9)]))
    assistant = TransformationAssistantService(fake)
    result = assistant.generate(transformation_payload(), provider="groq")
    validation = assistant.validate(
        result.proposal, SOURCE_COLUMNS,
        existing_transforms=[{"step": "trim", "columns": ["email"]}],
        source_profile=profile_report())
    decisions = decisions_of(validation, {
        1: {"decision": "approved", "parameters": None}})
    approved = transform_validation.approved_steps(validation, decisions)
    final = transform_validation.merged_steps(
        [{"step": "trim", "columns": ["email"]}], approved, {})
    errors = transform_validation.validate_step_sequence(final,
                                                         SOURCE_COLUMNS)
    assert errors == []
    assert final == [{"step": "trim", "columns": ["email"]},
                     {"step": "trim", "columns": ["email"]}]


def test_result_dataclass_defaults():
    result = TransformationResult()
    assert not result.ok
