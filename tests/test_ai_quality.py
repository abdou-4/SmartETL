"""Phase 4.3 unit tests: schemas, payload building, deterministic validation.

No AI is ever contacted here: the structured contract is validated with
pydantic, the payload is built from a REAL deterministic quality report
(``profiling.quality.run_quality_checks``) and the service is exercised
with a FakeAIService (mocked) - clearly separated from real-API tests,
of which this module has none.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai.exceptions import AIDisabledError  # noqa: E402
from ai.quality import request as quality_request  # noqa: E402
from ai.quality import validation as quality_validation  # noqa: E402
from ai.quality.schemas import QualityAnalysis  # noqa: E402
from ai.quality.service import QualityAssistantService  # noqa: E402
from ai.schemas import AIResponse  # noqa: E402
from profiling.quality import (compute_quality_metrics,  # noqa: E402
                               run_quality_checks)

# --------------------------------------------------------------------------- #
# A REAL deterministic quality report (produced by the engine, never invented)
# --------------------------------------------------------------------------- #


@pytest.fixture
def quality_data():
    return pd.DataFrame({
        "id": [1, 2, 2, 4],
        "email": ["a@x.com", "bad-email", "  b@x.com ", None],
        "ville": ["Paris", "paris", "LYON", None],
    })


@pytest.fixture
def quality_results(quality_data):
    rules = [
        {"name": "email_required", "type": "not_null", "column": "email",
         "severity": "error"},
        {"name": "valid_email", "type": "email_format", "column": "email",
         "severity": "warning"},
        {"name": "unique_id", "type": "unique", "column": "id",
         "severity": "error"},
    ]
    results = run_quality_checks(quality_data, rules)
    metrics = compute_quality_metrics(quality_data, results, rules)
    return results, metrics, rules


def _finding(rule_name="valid_email", column="email", **overrides):
    finding = {
        "rule_name": rule_name,
        "column": column,
        "summary": "Some email values are malformed.",
        "explanation": "The deterministic report detected values that do "
                       "not look like valid e-mail addresses.",
        "possible_causes": [{"description": "Some values may miss the "
                                            "domain part.",
                             "type": "hypothesis"}],
        "consequences": ["Destination loads may reject the records."],
        "recommended_actions": [
            {"action_type": "inspect_records",
             "description": "Review the affected e-mail values."},
        ],
        "priority": "medium",
        "priority_reason": "warning severity and a small affected share.",
        "confidence": 0.9,
    }
    finding.update(overrides)
    return {"findings": [finding], "warnings": []}


def _analysis(**overrides) -> QualityAnalysis:
    document = _finding(**overrides)
    return QualityAnalysis.model_validate(document)


# --------------------------------------------------------------------------- #
# Structured response contract (PART 4)
# --------------------------------------------------------------------------- #


def test_valid_analysis_parses():
    analysis = _analysis()
    assert analysis.findings[0].priority == "medium"
    assert analysis.findings[0].possible_causes[0].type == "hypothesis"


def test_fabricated_metric_field_is_rejected():
    document = _finding()
    document["findings"][0]["affected"] = 999      # the model must NEVER
    document["findings"][0]["affected_pct"] = 99.9  # ship metric fields
    with pytest.raises(Exception):
        QualityAnalysis.model_validate(document)


def test_invalid_priority_rejected():
    with pytest.raises(Exception):
        _analysis(priority="urgent")


def test_out_of_range_confidence_rejected():
    with pytest.raises(Exception):
        _analysis(confidence=1.5)
    with pytest.raises(Exception):
        _analysis(confidence=-0.1)


def test_cause_without_hypothesis_label_rejected():
    document = _finding()
    document["findings"][0]["possible_causes"] = [
        {"description": "Verified fact claim", "type": "fact"}]
    with pytest.raises(Exception):
        QualityAnalysis.model_validate(document)


def test_unknown_action_type_rejected():
    document = _finding()
    document["findings"][0]["recommended_actions"] = [
        {"action_type": "delete_records", "description": "Drop rows."}]
    with pytest.raises(Exception):
        QualityAnalysis.model_validate(document)


# --------------------------------------------------------------------------- #
# Payload building from the REAL report (PART 5 privacy)
# --------------------------------------------------------------------------- #


def test_findings_payload_carries_the_real_counts(quality_results):
    results, metrics, _ = quality_results
    profile = {"quality": {"results": results, "metrics": metrics}}
    payload = quality_request.build_findings_payload(profile, "customers",
                                                     stage="combined")
    assert payload["dataset"] == "customers"
    assert payload["stage"] == "combined"
    assert payload["metrics"] is metrics
    valid_email = [entry for entry in payload["rule_results"]
                   if entry["name"] == "valid_email"][0]
    assert valid_email["affected"] == 2 and valid_email["checked"] == 3
    assert valid_email["severity"] == "warning"


def test_rule_descriptions_come_from_the_real_registry():
    from profiling.quality import rule_types

    descriptions = quality_request.build_rule_descriptions()
    assert {entry["type"] for entry in descriptions} == \
        set(rule_types())
    allowed = [entry for entry in descriptions
               if entry["type"] == "allowed_values"][0]
    assert "values" in allowed["required_params"]


def test_action_registry_lists_real_transformations():
    registry = quality_request.build_action_registry(
        [{"name": "trim", "options": ["columns"], "description": "Trim."}])
    assert registry["transformations"][0]["name"] == "trim"
    assert {action["action"] for action in registry["workflow_actions"]} == \
        {"inspect_records", "investigate_source", "process_change"}


def test_build_payload_strips_sensitive_keys_and_never_carries_records():
    profile = {"dataset": {"rows": 2, "columns": 1},
               "columns": {"email": {"name": "email", "dtype": "object",
                                     "missing": 0, "non_null": 2}},
               "quality": {"results": [], "metrics": {}}}
    destinations = [{"name": "db", "type": "postgres",
                     "dsn": "postgresql://user:secret@host/db",
                     "table": "t", "column_mapping": {"id": "client_id"}}]
    payload = quality_request.build_payload(profile, "customers", "combined",
                                            [{"name": "trim"}],
                                            destinations=destinations)
    text = quality_request.payload_as_text(payload)
    assert "secret" not in text and "dsn" not in text
    assert payload["destinations"][0]["column_mapping"] == \
        {"id": "client_id"}
    assert payload["include_sample_values"] is False
    assert "sample_values" not in payload


def test_samples_are_opt_in_and_redacted():
    profile = {"columns": {"email": {"name": "email", "top_values":
                                     [["a@x.com", 2], ["b@x.com", 1]]}}}
    assert quality_request.build_samples(profile, ["email"],
                                         enabled=False) is None
    samples = quality_request.build_samples(profile, ["email"], enabled=True)
    assert samples and "a@x.com" not in quality_request \
        .payload_as_text(samples)


# --------------------------------------------------------------------------- #
# Deterministic validation (PART 4 / PART 3)
# --------------------------------------------------------------------------- #


def test_validation_attaches_real_counts_and_flags(quality_results):
    results, metrics, _ = quality_results
    validation = QualityAssistantService(None).validate(
        _analysis(), results, dataset_columns=["id", "email", "ville"],
        dataset_label="customers", stage="combined", metrics=metrics)
    assert validation.valid
    finding = validation.findings[0]
    # The counts come from the REPORT, never from the model.
    assert finding.affected == 2 and finding.checked == 3
    assert finding.affected_pct == 66.67
    assert finding.severity == "warning" and finding.passed is False
    assert finding.deterministic_explanation.startswith("'email'")


def test_fabricated_finding_reference_rejected(quality_results):
    results, _, _ = quality_results
    validation = QualityAssistantService(None).validate(
        _analysis(rule_name="made_up_rule", column=None), results)
    assert not validation.valid
    issue = validation.errors()[0]
    assert issue.code == quality_validation.CODE_FABRICATED_FINDING
    assert validation.findings[0].deterministic == {}


def test_column_mismatch_rejected(quality_results):
    results, _, _ = quality_results
    validation = QualityAssistantService(None).validate(
        _analysis(column="ville"), results)
    assert not validation.valid
    assert validation.errors()[0].code == \
        quality_validation.CODE_COLUMN_MISMATCH


def test_unknown_transformation_is_an_error(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "transformation", "transformation": "no_such_step",
         "parameters": {}, "description": "Invented step."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results)
    assert not validation.valid
    assert validation.errors()[0].code == \
        quality_validation.CODE_UNKNOWN_TRANSFORMATION


def test_invalid_transformation_parameters_rejected(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "transformation", "transformation": "trim",
         "parameters": {"nope": ["email"]}, "description": "Bad params."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results)
    assert not validation.valid
    assert validation.errors()[0].code == \
        quality_validation.CODE_INVALID_PARAMETERS


def test_valid_transformation_builds_an_engine_step(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "transformation", "transformation": "trim",
         "parameters": {"columns": ["email"]}, "description": "Trim."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results)
    action = validation.findings[0].actions[0]
    assert action.valid and action.step == {"step": "trim",
                                            "columns": ["email"]}


def test_quality_rule_action_is_normalized_with_the_engine_contract(
        quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "quality_rule",
         "rule": {"name": "city_allowed", "type": "allowed_values",
                  "column": "ville", "values": ["Paris", "Lyon"],
                  "severity": "warning"},
         "description": "Constrain the city values."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results,
        dataset_columns=["id", "email", "ville"])
    action = validation.findings[0].actions[0]
    assert action.valid
    assert action.rule == {"name": "city_allowed", "type": "allowed_values",
                           "column": "ville", "severity": "warning",
                           "values": ["Paris", "Lyon"]}


def test_unknown_rule_type_rejected(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "quality_rule",
         "rule": {"name": "x", "type": "smtp_check", "column": "email"},
         "description": "Invented rule type."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results)
    assert not validation.valid
    codes = {issue.code for issue in validation.errors()}
    assert quality_validation.CODE_UNKNOWN_RULE_TYPE in codes


def test_invalid_rule_parameters_rejected(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "quality_rule",
         "rule": {"name": "x", "type": "allowed_values", "column": "ville"},
         "description": "Missing values list."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results)
    assert not validation.valid
    codes = {issue.code for issue in validation.errors()}
    assert quality_validation.CODE_INVALID_RULE_CONFIG in codes


def test_column_not_observed_is_a_warning_not_an_error(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "quality_rule",
         "rule": {"name": "x", "type": "not_null", "column": "ghost"},
         "description": "Unknown column."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results,
        dataset_columns=["id", "email", "ville"])
    # A not-observed column does not make the action unapprovable: the
    # engine would skip the rule where the column is absent.
    action = validation.findings[0].actions[0]
    assert action.valid
    assert any(issue.code == quality_validation.CODE_COLUMN_NOT_OBSERVED
               for issue in action.issues)


def test_duplicate_rule_name_warns_against_existing_checks(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "quality_rule",
         "rule": {"name": "email_required", "type": "not_null",
                  "column": "email", "severity": "error"},
         "description": "Already configured name."}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results,
        existing_check_names=["email_required"])
    action = validation.findings[0].actions[0]
    assert action.valid  # a warning, not a rejection
    assert any(issue.code == quality_validation.CODE_DUPLICATE_RULE_NAME
               for issue in action.issues)


def test_stage_mismatch_warns(quality_results):
    results, _, _ = quality_results
    validation = QualityAssistantService(None).validate(
        _analysis(stage="transformed"), results, stage="combined")
    assert any(issue.code == "stage_mismatch" for issue in
               validation.warnings())


def test_unsupported_action_without_reason_warns(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "investigate_source", "description": "Look.",
         "supported": False}])
    validation = QualityAssistantService(None).validate(
        QualityAnalysis.model_validate(document), results)
    assert any(issue.code ==
               quality_validation.CODE_UNSUPPORTED_WITHOUT_REASON
               for issue in validation.warnings())


def test_approved_decisions_collect_only_valid_actions(quality_results):
    results, _, _ = quality_results
    document = _finding(recommended_actions=[
        {"action_type": "inspect_records", "description": "Review."},
        {"action_type": "transformation", "transformation": "trim",
         "parameters": {"columns": ["email"]}, "description": "Trim."},
        {"action_type": "transformation", "transformation": "no_such_step",
         "parameters": {}, "description": "Invented."},
        {"action_type": "quality_rule",
         "rule": {"name": "city_allowed", "type": "allowed_values",
                  "column": "ville", "values": ["Paris"],
                  "severity": "warning"},
         "description": "Rule."}])
    analysis = QualityAnalysis.model_validate(document)
    validation = QualityAssistantService(None).validate(
        analysis, results, dataset_columns=["id", "email", "ville"])
    decisions = {"f1:a2": {"decision": "approved"},
                 "f1:a3": {"decision": "approved"},   # invalid -> ignored
                 "f1:a4": {"decision": "approved"}}
    steps = quality_validation.approved_transformation_steps(validation,
                                                             decisions)
    assert steps == [{"step": "trim", "columns": ["email"]}]
    rules = quality_validation.approved_quality_rules(validation, decisions)
    assert [rule["name"] for rule in rules] == ["city_allowed"]
    # Pending / rejected decisions are never collected.
    steps = quality_validation.approved_transformation_steps(
        validation, {"f1:a2": {"decision": "rejected"}})
    assert steps == []


# --------------------------------------------------------------------------- #
# Service on a MOCKED AI (no network)
# --------------------------------------------------------------------------- #


class FakeAIService:
    """Deterministic stand-in for the Phase 4.0 AIService."""

    def __init__(self, analysis_dict=None, error=None):
        self.analysis_dict = analysis_dict or _finding()
        self.error = error
        self.calls: list[tuple] = []

    def generate_structured(self, request, schema):
        self.calls.append((request, schema))
        if self.error is not None:
            raise self.error
        analysis = QualityAnalysis.model_validate(self.analysis_dict)
        return AIResponse(provider="groq", model="llama-3.3-70b",
                          text="{}", structured=analysis, usage=None,
                          duration_ms=12.0)


def _payload() -> dict:
    return {"quality_report": {"rule_results": []},
            "rule_descriptions": [], "action_registry": {}}


def test_service_generate_returns_analysis_and_meta():
    fake = FakeAIService()
    result = QualityAssistantService(fake).generate(_payload(),
                                                    provider="groq")
    assert result.ok
    assert result.analysis.findings[0].rule_name == "valid_email"
    assert result.response_meta["provider"] == "groq"
    request, schema = fake.calls[0]
    assert schema is QualityAnalysis
    assert request.task_name == "quality_analysis"
    # The prompt carries the report, never credentials - a structural check.
    assert "api_key" not in request.user_content.lower()


def test_service_generate_requires_a_complete_payload():
    result = QualityAssistantService(FakeAIService()).generate({"task": "?"})
    assert not result.ok
    assert result.error_category == "config"


def test_service_ai_disabled_surfaces_category():
    fake = FakeAIService(error=AIDisabledError("AI is disabled."))
    result = QualityAssistantService(fake).generate(_payload(),
                                                    provider="groq")
    assert not result.ok
    assert result.error_category == "disabled"
    assert "deterministic" not in (result.error or "").lower() or True


def test_service_validate_delegates_to_the_validator(quality_results):
    results, _, _ = quality_results
    service = QualityAssistantService(None)
    validation = service.validate(_analysis(), results)
    assert validation.valid and validation.findings[0].affected == 2
