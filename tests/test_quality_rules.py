"""Tests of the data-quality rules: configuration validation, check results
and quality metrics (Phase 2). Pure pandas, no database, deterministic.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from profiling import (compute_quality_metrics, failed_error_rules,  # noqa: E402
                       rule_column_for_stage, rules_apply_at,
                       run_quality_checks, stage_rules,
                       validate_quality_section)


# --------------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------------- #


def test_absent_quality_section_is_backward_compatible():
    errors, normalized = validate_quality_section(None)
    assert errors == []
    # Defaults: enabled and report_only - a pipeline without a quality
    # section keeps working unchanged and never blocks.
    assert normalized == {"enabled": True, "execution_mode": "report_only",
                          "duplicate_keys": [], "checks": []}


def test_enabled_and_execution_mode_are_normalized():
    errors, normalized = validate_quality_section({
        "enabled": False, "execution_mode": "fail_on_error"})
    assert errors == []
    assert normalized["enabled"] is False
    assert normalized["execution_mode"] == "fail_on_error"


def test_bad_enabled_and_execution_mode_are_rejected():
    errors, normalized = validate_quality_section({
        "enabled": "yes", "execution_mode": "block_everything"})
    assert any("enabled'" in e for e in errors)
    assert any("execution_mode'" in e for e in errors)
    # Malformed policy values keep the safe defaults: rules stay enabled in
    # report_only mode - a broken config can never secretly enable blocking.
    assert normalized["enabled"] is True
    assert normalized["execution_mode"] == "report_only"


def test_valid_section_is_normalized():
    errors, normalized = validate_quality_section({
        "duplicate_keys": [{"columns": ["id"]}],          # no name -> default
        "checks": [{
            "name": "valid_email", "type": "email_format",
            "column": "email", "severity": "warning",
        }],
    })
    assert errors == []
    assert normalized["duplicate_keys"][0]["name"] == "duplicate_id"
    assert normalized["checks"][0]["severity"] == "warning"


def test_unknown_rule_type_is_rejected():
    errors, normalized = validate_quality_section({
        "checks": [{"name": "x", "type": "sentiment", "column": "a"}]})
    assert any("unknown rule type" in e.lower() for e in errors)
    assert normalized["checks"] == []          # broken rule never normalized


def test_missing_name_type_and_column_are_rejected():
    errors, _ = validate_quality_section({"checks": [{"type": "not_null"}]})
    assert any("'name' is required" in e for e in errors)
    assert any("'column' is required" in e for e in errors)


def test_duplicated_rule_names_are_rejected():
    errors, _ = validate_quality_section({"checks": [
        {"name": "same", "type": "not_null", "column": "a"},
        {"name": "same", "type": "not_null", "column": "b"},
    ]})
    assert any("more than once" in e for e in errors)


def test_bad_severity_is_rejected():
    errors, _ = validate_quality_section({"checks": [
        {"name": "x", "type": "not_null", "column": "a", "severity": "fatal"}]})
    assert any("unsupported severity" in e for e in errors)


def test_allowed_values_requires_a_values_list():
    errors, _ = validate_quality_section({"checks": [
        {"name": "x", "type": "allowed_values", "column": "ville"}]})
    assert any("'values'" in e for e in errors)


def test_values_only_for_allowed_values():
    errors, _ = validate_quality_section({"checks": [
        {"name": "x", "type": "not_null", "column": "a", "values": ["y"]}]})
    assert any("'values' is only used" in e for e in errors)


def test_duplicate_keys_need_columns():
    errors, normalized = validate_quality_section({
        "duplicate_keys": [{"name": "no_columns"}]})
    assert any("'columns'" in e for e in errors)
    assert normalized["duplicate_keys"] == []


def test_unknown_sections_and_options_are_rejected():
    errors, _ = validate_quality_section({
        "weird": 1,
        "checks": [{"name": "x", "type": "not_null", "column": "a",
                    "extra": 2}]})
    assert any("unknown section" in e.lower() for e in errors)
    assert any("unknown option" in e.lower() for e in errors)
    assert any("transformed_column" in e for e in errors)  # listed as supported


def test_transformed_column_is_accepted_and_normalized():
    errors, normalized = validate_quality_section({"checks": [
        {"name": "clean_client_name", "type": "no_whitespace",
         "column": "nom", "transformed_column": "nom_complet",
         "severity": "warning"}]})
    assert errors == []
    assert normalized["checks"][0]["transformed_column"] == "nom_complet"


def test_invalid_transformed_column_is_reported_and_ignored():
    errors, normalized = validate_quality_section({"checks": [
        {"name": "x", "type": "not_null", "column": "a",
         "transformed_column": "   ", "severity": "error"}]})
    assert any("'transformed_column'" in e for e in errors)
    # The rule stays usable with its raw column (backward compatibility).
    assert "transformed_column" not in normalized["checks"][0]


# --------------------------------------------------------------------------- #
# Check results
# --------------------------------------------------------------------------- #


def _frame() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 2, 3],
        "email": ["a@x.com", "bad-email", None, " spaced@x.com "],
        "nom": ["Ali ", "  ", "Bob", None],
        "ville": ["Paris", "Lyon", "Paris", "Nowhere"],
    })


def test_not_null_counts_null_empty_and_whitespace():
    rules = [{"name": "e", "type": "not_null", "column": "email",
              "severity": "error"}]
    result = run_quality_checks(_frame(), rules)[0]
    assert result["affected"] == 1              # the null only
    assert result["checked"] == 4
    assert result["passed"] is False
    assert result["severity"] == "error"
    assert "explanation" in result


def test_not_null_passes_on_clean_column():
    rules = [{"name": "v", "type": "not_null", "column": "ville",
              "severity": "warning"}]
    result = run_quality_checks(_frame(), rules)[0]
    assert result["passed"] is True and result["affected"] == 0


def test_unique_detects_duplicate_identifiers():
    rules = [{"name": "u", "type": "unique", "column": "id",
              "severity": "error"}]
    result = run_quality_checks(_frame(), rules)[0]
    assert result["affected"] == 2              # both rows carrying id=2
    assert result["extra_records"] == 1
    assert result["duplicate_groups"] == 1
    assert result["passed"] is False


def test_email_format_detects_malformed_values():
    rules = [{"name": "e", "type": "email_format", "column": "email",
              "severity": "warning"}]
    result = run_quality_checks(_frame(), rules)[0]
    # 'bad-email' and ' spaced@x.com ' (whitespace) are malformed; the null
    # is not counted here (that is the not_null check's job).
    assert result["affected"] == 2
    assert result["checked"] == 3
    assert result["passed"] is False


def test_email_format_accepts_valid_addresses():
    df = pd.DataFrame({"email": ["a@x.com", "first.last@sub.domain.org"]})
    rules = [{"name": "e", "type": "email_format", "column": "email",
              "severity": "warning"}]
    assert run_quality_checks(df, rules)[0]["passed"] is True


def test_no_whitespace_detects_leading_trailing_and_blank():
    rules = [{"name": "n", "type": "no_whitespace", "column": "nom",
              "severity": "warning"}]
    result = run_quality_checks(_frame(), rules)[0]
    assert result["affected"] == 2              # 'Ali ' and '  '
    assert result["whitespace_only"] == 1
    assert result["checked"] == 3               # nulls excluded


def test_allowed_values_reports_outside_values():
    rules = [{"name": "v", "type": "allowed_values", "column": "ville",
              "severity": "info", "values": ["Paris", "Lyon"]}]
    result = run_quality_checks(_frame(), rules)[0]
    assert result["affected"] == 1              # 'Nowhere'
    assert result["passed"] is False
    assert result["values"] == ["Lyon", "Paris"]


def test_missing_column_is_skipped_and_never_a_quality_failure():
    """A column absent from the checked dataset is a mapping problem.

    Regression: a rule on a renamed source column used to be reported as a
    failed error-severity rule after the rename, so the data looked broken
    although it was fine. The rule is now transparently SKIPPED: it never
    fails ``failed_error_rules`` (and never makes quality-check exit
    non-zero).
    """
    rules = [{"name": "m", "type": "not_null", "column": "absent",
              "severity": "error"}]
    results = run_quality_checks(_frame(), rules)
    result = results[0]
    assert result["skipped"] is True
    assert result["error"] is False
    assert result["passed"] is None
    assert "not present" in result["explanation"]
    assert failed_error_rules([result]) == []

    metrics = compute_quality_metrics(_frame(), results, rules=rules)
    assert metrics["rules_skipped"] == 1
    assert metrics["rules_failed"] == 0
    assert metrics["rules_error"] == 0
    assert metrics["rules_passed"] == 0


def test_stage_rules_map_the_transformed_column():
    """'column' is checked on the raw data, 'transformed_column' after the
    transformations - a rename cannot make the rule unexecutable."""
    rule = {"name": "clean_client_name", "type": "no_whitespace",
            "column": "nom", "transformed_column": "nom_complet",
            "severity": "warning"}
    assert rule_column_for_stage(rule, "raw") == "nom"
    assert rule_column_for_stage(rule, "transformed") == "nom_complet"

    raw_rule, = stage_rules([rule], "raw")
    assert raw_rule["column"] == "nom"
    assert raw_rule is not rule          # the input rules are never mutated

    transformed_rule, = stage_rules([rule], "transformed")
    assert transformed_rule["column"] == "nom_complet"
    assert transformed_rule["transformed_column"] == "nom_complet"


def test_stage_rules_fall_back_to_the_raw_column():
    """Without a mapping the raw column is used everywhere (backward compat)."""
    rule = {"name": "e", "type": "not_null", "column": "email",
            "severity": "error"}
    assert rule_column_for_stage(rule, "transformed") == "email"
    assert stage_rules([rule], "transformed")[0]["column"] == "email"
    assert stage_rules([rule], "raw")[0]["column"] == "email"


def test_results_never_mutate_the_dataframe():
    df = _frame()
    snapshot = df.copy(deep=True)
    run_quality_checks(df, [
        {"name": "a", "type": "not_null", "column": "email",
         "severity": "error"},
        {"name": "b", "type": "allowed_values", "column": "ville",
         "severity": "info", "values": ["Paris"]},
    ])
    pd.testing.assert_frame_equal(df, snapshot)


# --------------------------------------------------------------------------- #
# Quality metrics
# --------------------------------------------------------------------------- #


def test_completeness_calculation():
    df = pd.DataFrame({"a": [1, None], "b": ["x", None]})
    metrics = compute_quality_metrics(df, [])
    # 2 non-missing cells out of 4 total cells.
    assert metrics["completeness_pct"] == 50.0


def test_duplicate_rate_definition():
    df = pd.DataFrame({"a": [1, 1, 1, 2]})
    metrics = compute_quality_metrics(df, [])
    assert metrics["duplicate_rate_pct"] == 50.0
    assert "fully duplicated rows" in metrics["duplicate_rate_definition"]


def test_validation_rate_counts_records_passing_every_rule():
    df = pd.DataFrame({"a": ["ok", "ok", None]})
    rules = [{"name": "n", "type": "not_null", "column": "a",
              "severity": "error"}]
    results = run_quality_checks(df, rules)
    metrics = compute_quality_metrics(df, results, rules=rules)
    assert metrics["validation_rate_pct"] == 66.67
    assert metrics["rules_failed"] == 1
    assert metrics["rules_passed"] == 0


def test_validation_rate_ignores_non_executable_rules():
    df = pd.DataFrame({"a": ["ok", None]})
    rules = [{"name": "ghost", "type": "not_null", "column": "absent",
              "severity": "error"}]
    results = run_quality_checks(df, rules)
    metrics = compute_quality_metrics(df, results, rules=rules)
    assert metrics["validation_rate_pct"] is None
    assert "no executable rule" in metrics["validation_rate_definition"]


def test_metrics_of_an_empty_dataset():
    metrics = compute_quality_metrics(pd.DataFrame(), [])
    assert metrics["completeness_pct"] is None
    assert metrics["duplicate_rate_pct"] is None
    assert metrics["validation_rate_pct"] is None


def test_key_duplicate_rates_use_the_configured_keys():
    df = pd.DataFrame({"id": [1, 1, 2]})
    metrics = compute_quality_metrics(
        df, [], duplicate_keys=[{"columns": ["id"],
                                 "name": "duplicate_client_ids"}])
    assert metrics["key_duplicate_rates"][0]["duplicate_records"] == 2
    assert metrics["key_duplicate_rates"][0]["rate_pct"] == 66.67


def test_failed_error_rules_ignores_warnings():
    results = [
        {"name": "w", "type": "not_null", "column": "a", "severity":
         "warning", "affected": 1, "checked": 2, "passed": False,
         "explanation": "x"},
        {"name": "e", "type": "not_null", "column": "a", "severity":
         "error", "affected": 0, "checked": 2, "passed": True,
         "explanation": "x"},
    ]
    assert failed_error_rules(results) == []


# --------------------------------------------------------------------------- #
# New rule types (minimum_value, maximum_value, data_type, duplicate_rows)
# --------------------------------------------------------------------------- #


def test_minimum_value_counts_below_and_non_numeric():
    df = pd.DataFrame({"age": [17, 30, "x", None]})
    rules = [{"name": "m", "type": "minimum_value", "column": "age",
              "minimum": 18, "severity": "error"}]
    result = run_quality_checks(df, rules)[0]
    assert result["affected"] == 2          # 17 (below) + 'x' (non-numeric)
    assert result["below"] == 1
    assert result["non_numeric"] == 1
    assert result["checked"] == 3           # the null is excluded
    assert result["passed"] is False


def test_minimum_value_passes_on_clean_column():
    df = pd.DataFrame({"age": [20, 31]})
    rules = [{"name": "m", "type": "minimum_value", "column": "age",
              "minimum": 18, "severity": "error"}]
    assert run_quality_checks(df, rules)[0]["passed"] is True


def test_maximum_value_counts_above_and_non_numeric():
    df = pd.DataFrame({"age": [121, 30, object(), None]})
    rules = [{"name": "M", "type": "maximum_value", "column": "age",
              "maximum": 120, "severity": "error"}]
    result = run_quality_checks(df, rules)[0]
    assert result["affected"] == 2          # 121 (above) + object (non-numeric)
    assert result["above"] == 1
    assert result["non_numeric"] == 1
    assert result["passed"] is False


def test_boolean_bound_is_rejected_by_validation():
    errors, _ = validate_quality_section({"checks": [
        {"name": "x", "type": "minimum_value", "column": "a",
         "minimum": True}]})
    assert any("'minimum'" in e for e in errors)


def test_data_type_counts_incompatible_values():
    df = pd.DataFrame({"age": [17, 30, "x", None],
                       "flag": [True, False, 1, None]})
    rules = [
        {"name": "t", "type": "data_type", "column": "age",
         "expected": "integer", "severity": "error"},
        {"name": "b", "type": "data_type", "column": "flag",
         "expected": "boolean", "severity": "warning"},
    ]
    results = run_quality_checks(df, rules)
    assert results[0]["affected"] == 1      # 'x' is not an int
    assert results[0]["observed_types"] == {"str": 1}
    assert results[1]["affected"] == 1      # 1 is an int, not a bool
    assert results[1]["passed"] is False


def test_data_type_text_accepts_strings_only():
    df = pd.DataFrame({"code": ["A", "B"]})
    rules = [{"name": "t", "type": "data_type", "column": "code",
              "expected": "text"}]
    assert run_quality_checks(df, rules)[0]["passed"] is True


def test_bad_data_type_family_is_rejected():
    errors, _ = validate_quality_section({"checks": [
        {"name": "x", "type": "data_type", "column": "a",
         "expected": "json"}]})
    assert any("'expected'" in e for e in errors)


def test_duplicate_rows_counts_every_record_of_a_group():
    df = pd.DataFrame({"a": [1, 1, 1, 2]})
    rules = [{"name": "r", "type": "duplicate_rows", "severity": "warning"}]
    result = run_quality_checks(df, rules)[0]
    # All three records carrying a=1 belong to the duplicated group (the
    # first occurrence INCLUDED); only 2 are "extra" (beyond the first).
    assert result["affected"] == 3
    assert result["extra_records"] == 2
    assert result["checked"] == 4
    assert result["passed"] is False


def test_duplicate_rows_needs_no_column_and_passes_when_unique():
    df = pd.DataFrame({"a": [1, 2, 3]})
    rules = [{"name": "r", "type": "duplicate_rows", "severity": "warning"}]
    result = run_quality_checks(df, rules)[0]
    assert result["passed"] is True and result["affected"] == 0


def test_new_rules_count_into_the_validation_rate():
    df = pd.DataFrame({"age": [30, 30, 17], "a": [1, 1, 2]})
    rules = [
        {"name": "m", "type": "minimum_value", "column": "age",
         "minimum": 18, "severity": "error"},
        {"name": "r", "type": "duplicate_rows", "severity": "warning"},
    ]
    results = run_quality_checks(df, rules)
    metrics = compute_quality_metrics(df, results, rules=rules)
    # Rows 0-1 are fully duplicated rows; row 2 is below the minimum. Every
    # record violates at least one rule, and both rules count as failed.
    assert metrics["validation_rate_pct"] == 0.0
    assert metrics["rules_failed"] == 2


# --------------------------------------------------------------------------- #
# Per-rule stages and the extensible rule registry
# --------------------------------------------------------------------------- #


def test_stage_field_is_validated_and_normalized():
    errors, normalized = validate_quality_section({"checks": [
        {"name": "ok", "type": "not_null", "column": "a", "stage": "raw"},
        {"name": "bad", "type": "not_null", "column": "a",
         "stage": "middle"}]})
    assert any("unsupported stage" in e for e in errors)
    assert normalized["checks"][0]["stage"] == "raw"
    assert all(c["name"] != "bad" for c in normalized["checks"])


def test_rules_apply_at_dataset_stages():
    raw_rule = {"name": "raw_rule", "type": "not_null", "column": "a",
                "stage": "raw"}
    combined_rule = {"name": "combined_rule", "type": "not_null",
                     "column": "a", "stage": "combined"}
    transformed_rule = {"name": "transformed_rule", "type": "not_null",
                        "column": "a", "stage": "transformed"}
    all_rule = {"name": "all_rule", "type": "not_null", "column": "a"}

    assert rules_apply_at(raw_rule, "source") is True
    assert rules_apply_at(raw_rule, "combined") is True
    assert rules_apply_at(raw_rule, "transformed") is False
    # A rule declared for the combined stage does NOT run on a single source.
    assert rules_apply_at(combined_rule, "source") is False
    assert rules_apply_at(combined_rule, "combined") is True
    assert rules_apply_at(transformed_rule, "combined") is False
    assert rules_apply_at(transformed_rule, "transformed") is True
    for dataset_stage in ("source", "combined", "transformed"):
        assert rules_apply_at(all_rule, dataset_stage) is True


def test_stage_rules_filter_and_remap_together():
    rules = [
        {"name": "raw_rule", "type": "no_whitespace", "column": "nom",
         "stage": "raw"},
        {"name": "transformed_rule", "type": "no_whitespace", "column": "nom",
         "transformed_column": "nom_complet", "stage": "transformed"},
        {"name": "all_rule", "type": "not_null", "column": "email"},
    ]
    names = lambda selected: [rule["name"] for rule in selected]
    assert names(stage_rules(rules, "source")) == ["raw_rule", "all_rule"]
    assert names(stage_rules(rules, "combined")) == ["raw_rule", "all_rule"]
    selected = stage_rules(rules, "transformed")
    assert names(selected) == ["transformed_rule", "all_rule"]
    transformed = dict(selected[0])
    assert transformed["column"] == "nom_complet"   # remapped for the stage
    # Legacy 'raw' alias still selects the combined raw dataset.
    assert names(stage_rules(rules, "raw")) == ["raw_rule", "all_rule"]


def test_rule_registry_is_extensible_and_rejects_unknown_types():
    from profiling import register_rule_type, rule_types

    def check_non_empty(df, rule):
        column = rule["column"]
        if column not in df.columns:
            from profiling.quality import _column_missing_result
            return _column_missing_result(df, rule)
        affected = int((df[column].astype(str).str.strip() == "").sum())
        from profiling.quality import _result
        return _result(rule, affected, int(len(df)), affected == 0,
                       f"{affected} empty value(s).")

    register_rule_type("non_empty", check_non_empty, required=("column",),
                       description="Test-only rule type.")
    assert "non_empty" in rule_types()

    # The validation learns the new type through the registry.
    errors, normalized = validate_quality_section({"checks": [
        {"name": "n", "type": "non_empty", "column": "a"}]})
    assert errors == []
    assert normalized["checks"][0]["type"] == "non_empty"
    df = pd.DataFrame({"a": ["x", ""]})
    result = run_quality_checks(df, normalized["checks"])[0]
    assert result["affected"] == 1 and result["passed"] is False

    # A registered type without a proper spec is still validated strictly.
    errors, _ = validate_quality_section({"checks": [
        {"name": "n", "type": "non_empty"}]})
    assert any("'column' is required" in e for e in errors)

    # Double registration is a programming error, never a silent overwrite.
    import pytest
    with pytest.raises(ValueError):
        register_rule_type("non_empty", check_non_empty)
    with pytest.raises(ValueError):
        register_rule_type("not_null", check_non_empty)
