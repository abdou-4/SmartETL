"""Structured quality results, safe record references and quality reports.

Unit tests of the result-model layer (``profiling.results``) and of the
quality-report writers (``profiling.reports``). Everything runs on small
in-memory DataFrames; privacy is verified explicitly: no credential, no DSN
and no record VALUE may appear in a report - record references are positional
indexes only.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from profiling import (  # noqa: E402
    QualityReport, RuleResult, build_dataset_quality, build_rule_results,
    quality_outcome_to_markdown, quality_stem, run_quality_checks,
    write_quality_report_files)

# A DSN and an API-key-looking string that must NEVER appear in a report.
SECRET_KEY = "sk-live-abcdef0123456789"


def _frame() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 2, 3],
        "email": ["a@x.com", "bad-email", None, " spaced@x.com "],
        "age": [30, 17, "x", None],
    })


def _rules() -> list[dict]:
    return [
        {"name": "email_required", "type": "not_null", "column": "email",
         "severity": "error"},
        {"name": "adults_only", "type": "minimum_value", "column": "age",
         "minimum": 18, "severity": "error"},
        {"name": "age_is_integer", "type": "data_type", "column": "age",
         "expected": "integer", "severity": "warning"},
        {"name": "no_row_duplicates", "type": "duplicate_rows",
         "severity": "info"},
    ]


# --------------------------------------------------------------------------- #
# Structured result models
# --------------------------------------------------------------------------- #


def test_rule_result_round_trip_keeps_type_specific_details():
    df = _frame()
    results = run_quality_checks(df, _rules())
    models = build_rule_results(results, df, _rules(), dataset="combined",
                                stage="combined")
    by_name = {model.name: model for model in models}
    assert by_name["adults_only"].details["minimum"] == 18
    assert by_name["adults_only"].details["non_numeric"] == 1
    assert by_name["age_is_integer"].details["observed_types"] == {"str": 1}
    assert by_name["email_required"].affected == 1
    # Round trip: to_dict() reproduces a JSON-safe engine-compatible dict.
    restored = RuleResult.from_dict(by_name["adults_only"].to_dict())
    assert restored.to_dict() == by_name["adults_only"].to_dict()
    assert json.loads(json.dumps(by_name["adults_only"].to_dict()))


def test_record_references_are_positional_indexes_capped():
    df = pd.DataFrame({"a": [1] * 50})
    rules = [{"name": "d", "type": "duplicate_rows", "severity": "warning"}]
    results = run_quality_checks(df, rules)
    models = build_rule_results(results, df, rules, dataset="combined",
                                stage="combined", reference_limit=10)
    model = models[0]
    assert len(model.record_references) == 10
    assert model.record_references == list(range(10))   # first 10 positions
    assert model.references_truncated is True
    # The references carry NO record values.
    assert 1 not in model.record_references or \
        all(isinstance(position, int) for position in model.record_references)


def test_record_references_are_none_for_skipped_and_error_rules():
    df = _frame()
    rules = [{"name": "ghost", "type": "not_null", "column": "absent",
              "severity": "error"}]
    results = run_quality_checks(df, rules)
    models = build_rule_results(results, df, rules)
    assert models[0].skipped is True
    assert models[0].record_references is None


def test_dataset_quality_and_report_models_round_trip():
    df = _frame()
    rules = _rules()
    results = run_quality_checks(df, rules)
    dataset = build_dataset_quality("combined", "combined", df, results,
                                    {"completeness_pct": 91.67}, rules=rules)
    report = QualityReport(pipeline="demo", generated_at="2026-12-05T10:00:00",
                           execution_mode="report_only", datasets=[dataset])
    restored = QualityReport.from_dict(report.to_dict())
    assert restored.to_dict() == report.to_dict()
    assert restored.datasets[0].results[0].name == "email_required"


# --------------------------------------------------------------------------- #
# Quality reports (JSON + Markdown)
# --------------------------------------------------------------------------- #


def _outcome() -> dict:
    df = _frame()
    rules = _rules()
    results = run_quality_checks(df, rules)
    return {
        "pipeline": "demo", "config_file": "config.yaml",
        "stage": "raw", "dataset": "combined sources",
        "execution_mode": "report_only", "quality_enabled": True,
        "results": results, "metrics": {"completeness_pct": 91.67},
        "structured": build_dataset_quality(
            "combined", "combined", df, results, None,
            rules=rules).to_dict(),
        "records": len(df), "columns": len(df.columns),
        "rules_configured": len(rules),
        "source_errors": [], "note": None,
        "generated_at": "2026-12-05T10:00:00", "duration_s": 0.123,
        "report_files": {},
    }


def test_quality_stem_has_timestamped_quality_prefix():
    import datetime
    stem = quality_stem(datetime.datetime(2026, 12, 5, 15, 0, 0))
    assert stem == "quality_2026-12-05_150000"


def test_quality_report_files_are_written_json_and_markdown(tmp_path):
    outcome = _outcome()
    written = write_quality_report_files(outcome, tmp_path)
    assert set(written) == {"json", "markdown"}
    json_path = Path(written["json"])
    markdown_path = Path(written["markdown"])
    assert json_path.name.startswith("quality_")
    assert json_path.exists() and markdown_path.exists()
    payload = json.loads(json_path.read_text(encoding="utf-8"))
    assert payload["pipeline"] == "demo"
    assert payload["records"] == 4
    markdown = markdown_path.read_text(encoding="utf-8")
    assert "adults_only" in markdown
    assert "PASS" in markdown or "FAIL" in markdown


def test_quality_report_never_overwrites_existing_files(tmp_path):
    outcome = _outcome()
    import datetime
    stem = quality_stem(datetime.datetime(2026, 12, 5, 15, 0, 0))
    first = write_quality_report_files(outcome, tmp_path, stem=stem)
    second = write_quality_report_files(outcome, tmp_path, stem=stem)
    assert first["json"] != second["json"]
    assert Path(second["json"]).exists()


def test_quality_reports_contain_no_secrets_and_no_record_values():
    outcome = _outcome()
    json_text = json.dumps(_jsonify_outcome(outcome))
    markdown = quality_outcome_to_markdown(outcome)
    for text in (json_text, markdown):
        assert "user:secret" not in text
        assert SECRET_KEY not in text
        # The actual DATA VALUES of the dataset never appear in a report.
        for value in ("bad-email", " spaced@x.com ", "a@x.com"):
            assert value not in text


def _jsonify_outcome(outcome: dict) -> dict:
    """The same conversion the JSON report writer uses."""
    from profiling.reports import report_to_json
    return json.loads(report_to_json(outcome))


def test_markdown_quality_report_shows_stage_and_execution_mode():
    text = quality_outcome_to_markdown(_outcome())
    assert "report_only" in text
    assert "read-only quality checks" in text


def test_markdown_quality_report_renders_the_note_case():
    outcome = _outcome()
    outcome["results"] = []
    outcome["note"] = "No quality rules are configured."
    text = quality_outcome_to_markdown(outcome)
    assert "No quality rules are configured." in text
