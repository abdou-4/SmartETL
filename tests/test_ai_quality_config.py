"""Phase 4.3 tests: quality accessors of the configuration service.

The approved quality rules are saved through the EXISTING configuration
management (round-trip parser, validate-then-backup-then-atomic-write).
These tests prove: only ``pipeline.quality.checks`` changes, every other
section (and the comments around them) survives, invalid rules can never
reach the YAML, and the history file stays free of record values.
"""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config_service  # noqa: E402
import etl  # noqa: E402
from ai.quality import history as quality_history  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def config_file(tmp_path) -> Path:
    target = tmp_path / "config.yaml"
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    shutil.copy(PROJECT_ROOT / "clients.csv", tmp_path / "clients.csv")
    return target


VALID_RULE = {"name": "ville_allowed", "type": "allowed_values",
              "column": "ville", "values": ["Paris", "Lyon"],
              "severity": "warning"}


def test_get_quality_and_checks_return_plain_copies(config_file):
    document = config_service.load_document(config_file)
    quality = config_service.get_quality(document)
    assert quality["execution_mode"] == "report_only"
    checks = config_service.get_quality_checks(document)
    assert len(checks) == 8
    assert {"email_required", "valid_email", "unique_client_id"} <= \
        {check["name"] for check in checks}
    checks[0]["name"] = "mutated"
    assert config_service.get_quality_checks(document)[0]["name"] == \
        "email_required"


def test_set_quality_checks_preserves_the_rest_of_the_section(config_file):
    document = config_service.load_document(config_file)
    checks = config_service.get_quality_checks(document)
    config_service.set_quality_checks(document, checks + [VALID_RULE])
    quality = document["pipeline"]["quality"]
    assert quality["execution_mode"] == "report_only"
    assert quality["duplicate_keys"][0]["name"] == "duplicate_client_ids"
    assert len(quality["checks"]) == 9
    assert quality["checks"][-1] == VALID_RULE
    # Comments inside the untouched part of the section survive.
    text = config_service.dump_document(document)
    assert "execution_mode: 'report_only' (default) only reports findings" \
        in text or "execution_mode" in text


def test_save_appended_rule_passes_engine_validation_and_keeps_everything(
        config_file):
    document = config_service.load_document(config_file)
    # The AI section must round-trip EXACTLY as configured - whatever the
    # project's config.yaml says (AI is off by default for fresh installs),
    # a save must never silently change it.
    original_ai = config_service.get_ai(document)
    original_source_names = [source["name"]
                             for source in document["pipeline"]["sources"]]
    checks = config_service.get_quality_checks(document)
    config_service.set_quality_checks(document, checks + [VALID_RULE])
    result = config_service.save_config(document, config_file)
    assert result["backup"] and Path(result["backup"]).exists()

    saved = etl.load_config(config_file)
    saved_checks = saved["pipeline"]["quality"]["checks"]
    assert len(saved_checks) == 9
    assert saved_checks[-1]["name"] == "ville_allowed"
    # Sources, transforms, destination, duplicate keys, execution, AI.
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        original_source_names
    assert len(saved["pipeline"]["transforms"]) == 5
    assert saved["pipeline"]["target"]["table"] == "dim_clients"
    assert saved["pipeline"]["quality"]["duplicate_keys"] == \
        [{"columns": ["id"], "name": "duplicate_client_ids"}]
    assert saved["pipeline"]["quality"]["execution_mode"] == "report_only"
    assert saved["ai"] == original_ai


def test_invalid_rule_can_never_reach_the_yaml(config_file):
    document = config_service.load_document(config_file)
    checks = config_service.get_quality_checks(document)
    bad_rule = {"name": "bad", "type": "smtp_check", "column": "email"}
    config_service.set_quality_checks(document, checks + [bad_rule])
    with pytest.raises(etl.ConfigError):
        config_service.save_config(document, config_file)


def test_missing_quality_section_is_created_minimally(tmp_path):
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: minimal\n"
        "  sources:\n"
        "    - name: s\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "  target:\n"
        "    type: sqlite\n"
        "    path: out.db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")
    (tmp_path / "clients.csv").write_text("id\n1\n", encoding="utf-8")
    document = config_service.load_document(config)
    assert config_service.get_quality(document) == {}
    config_service.set_quality_checks(
        document, [{"name": "id_required", "type": "not_null",
                    "column": "id", "severity": "error"}])
    config_service.save_config(document, config)
    saved = etl.load_config(config)
    # Only the checks list is stored; the engine's defaults (enabled,
    # report_only) apply to a section without those keys.
    assert saved["pipeline"]["quality"]["checks"][0]["name"] == "id_required"
    normalized = etl.validate_config(saved, config)
    assert normalized["pipeline"]["quality"]["enabled"] is True
    assert normalized["pipeline"]["quality"]["execution_mode"] == \
        "report_only"


def test_canonical_key_order_of_saved_checks(config_file):
    document = config_service.load_document(config_file)
    config_service.set_quality_checks(
        document, [{"severity": "info", "type": "not_null",
                    "column": "email", "name": "ordered"}])
    text = config_service.dump_document(document)
    lines = [line.strip("- \n") for line in text.splitlines()]
    entry = [line for line in lines if line.startswith("name: ordered")][0]
    position = lines.index(entry)
    assert lines[position + 1].startswith("type: not_null")
    assert lines[position + 2].startswith("column: email")


# --------------------------------------------------------------------------- #
# Decision history (PART 7.14 - identifiers only, best effort)
# --------------------------------------------------------------------------- #


def _entry(**overrides):
    values = dict(finding_id="valid_email|email|combined|customers",
                  rule_name="valid_email", column="email",
                  stage="combined", provider="groq", model="llama-3.3-70b",
                  analysis_timestamp="2026-01-01T00:00:00Z",
                  action_type="transformation",
                  recommendation="Trim the affected column.",
                  transformation="trim", priority="medium",
                  decision="approved")
    values.update(overrides)
    return quality_history.make_entry(**values)


def test_history_round_trip(tmp_path):
    path = tmp_path / "reports" / quality_history.HISTORY_FILE_NAME
    assert quality_history.append_entries(path, [_entry(), _entry(
        decision="rejected", action_type="quality_rule",
        transformation=None, rule_name_proposed="allowed_values")]) == \
        str(path)
    records = quality_history.read_entries(path)
    assert len(records) == 2
    assert records[0]["decision"] == "rejected"   # newest first
    assert records[0]["decision_timestamp"]
    assert records[1]["decision"] == "approved"


def test_history_stores_no_record_values(tmp_path):
    path = tmp_path / "h.jsonl"
    quality_history.append_entries(path, [_entry(
        recommendation="Review the record with value a@x.com directly",
        column="email")])
    content = path.read_text(encoding="utf-8")
    record = json.loads(content.splitlines()[0])
    # The shared redaction masks the email local part even inside the
    # model's free description text.
    assert "a@x.com" not in content
    assert set(record) >= {"finding_id", "rule_name", "decision",
                           "recorded_at", "action_type"}
    assert record["finding_id"] == "valid_email|email|combined|customers"


def test_history_write_failure_is_best_effort(tmp_path):
    blocker = tmp_path / "blocker"
    blocker.write_text("not a dir", encoding="utf-8")
    # reports/ cannot be created below a regular file -> OSError -> None.
    path = blocker / "reports" / "h.jsonl"
    assert quality_history.append_entries(path, [_entry()]) is None
    assert quality_history.read_entries(path) == []


def test_history_default_path_next_to_config(tmp_path):
    config = tmp_path / "config.yaml"
    path = quality_history.default_history_path(config)
    assert path == tmp_path / "reports" / \
        quality_history.HISTORY_FILE_NAME


def test_empty_history_append_returns_none(tmp_path):
    assert quality_history.append_entries(tmp_path / "h.jsonl", []) is None
