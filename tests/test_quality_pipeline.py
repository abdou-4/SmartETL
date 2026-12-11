"""Pipeline behavior tests of the deterministic Data Quality Engine.

Covers the execution policy (report_only vs fail_on_error), stage-aware
quality checks inside a real ``etl.run``, the per-source ``quality-check``
command and the report files - all with temporary CSV sources and an SQLite
or mocked destination, never with the user's demonstration databases.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors import get_destination_connector  # noqa: E402
from connectors.sqlite_target import SqliteDestinationConnector  # noqa: E402


def _write_project(tmp_path: Path, quality_yaml: str,
                   rows: str = "1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
                               "2;Sarah;sarah@example.com;Lyon\n",
                   transforms: str = "") -> Path:
    (tmp_path / "clients.csv").write_text("id;nom;email;ville\n" + rows,
                                          encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: quality_demo\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        f"{transforms}"
        "  target:\n"
        "    type: sqlite\n"
        "    path: out.db\n"
        "    table: dim_clients\n"
        "    mode: append\n"
        "    create_if_missing: true\n"
        f"{quality_yaml}",
        encoding="utf-8")
    return config


FAIL_RULES = """
  quality:
    execution_mode: report_only
    checks:
      - name: email_required
        type: not_null
        column: email
        severity: error
"""


def test_quality_check_pipeline_reports_real_findings(tmp_path):
    config = _write_project(tmp_path, FAIL_RULES)
    outcome = etl.quality_check_pipeline(config, stage="raw")
    assert outcome["note"] is None
    assert outcome["records"] == 2
    names = {result["name"] for result in outcome["results"]}
    assert names == {"email_required"}
    # The email values are all present: the rule passes on this dataset.
    assert outcome["results"][0]["passed"] is True
    assert outcome["structured"]["stage"] == "combined"
    assert outcome["execution_mode"] == "report_only"


def test_quality_check_pipeline_finds_a_real_violation(tmp_path):
    rows = ("1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
            "2;Sarah;;Lyon\n")               # missing email -> rule fails
    config = _write_project(tmp_path, FAIL_RULES, rows=rows)
    outcome = etl.quality_check_pipeline(config, stage="raw")
    result = outcome["results"][0]
    assert result["passed"] is False
    assert result["affected"] == 1
    # The structured model carries safe record references (positional only).
    references = outcome["structured"]["results"][0]["record_references"]
    assert references == [1]


def test_quality_check_combined_stage_matches_raw(tmp_path):
    config = _write_project(tmp_path, FAIL_RULES)
    raw = etl.quality_check_pipeline(config, stage="raw")
    combined = etl.quality_check_pipeline(config, stage="combined")
    assert raw["results"] == combined["results"]
    assert raw["metrics"] == combined["metrics"]


def test_quality_check_transformed_stage_uses_the_transformed_column(tmp_path):
    quality = """
  quality:
    checks:
      - name: clean_names
        type: no_whitespace
        column: nom
        transformed_column: nom_complet
        severity: warning
"""
    config = _write_project(
        tmp_path, quality,
        transforms="  transforms:\n"
                   "    - step: rename\n"
                   "      mapping:\n"
                   "        nom: nom_complet\n")
    outcome = etl.quality_check_pipeline(config, stage="transformed")
    result = outcome["results"][0]
    assert result["column"] == "nom_complet"   # remapped, never skipped
    # The renamed column really contains 'Ali ' (whitespace was never
    # trimmed): the rule runs against the transformed data and fails there.
    assert result["passed"] is False and result["affected"] == 1
    # On the raw stage the same rule checks the raw 'nom' column.
    raw = etl.quality_check_pipeline(config, stage="raw")
    assert raw["results"][0]["column"] == "nom"


def test_quality_check_writes_timestamped_reports(tmp_path):
    config = _write_project(tmp_path, FAIL_RULES)
    outcome = etl.quality_check_pipeline(config, stage="raw",
                                         write_reports=True)
    written = outcome["report_files"]
    assert set(written) == {"json", "markdown"}
    for path in written.values():
        assert Path(path).exists()
    payload = json.loads(Path(written["json"]).read_text(encoding="utf-8"))
    assert payload["pipeline"] == "quality_demo"
    # The report never contains the DSN of the (unused) destination or
    # record values - only aggregates.
    markdown = Path(written["markdown"]).read_text(encoding="utf-8")
    assert "out.db" not in markdown and "out.db" not in json.dumps(payload)


def test_quality_check_single_source_and_disabled_quality(tmp_path):
    config = _write_project(tmp_path, FAIL_RULES)
    outcome = etl.quality_check_pipeline(config, stage="raw",
                                         source_name="clients_csv")
    assert outcome["dataset"] == "clients_csv"
    assert outcome["structured"]["stage"] == "source"

    with pytest.raises(etl.ConfigError):
        etl.quality_check_pipeline(config, stage="transformed",
                                   source_name="clients_csv")
    with pytest.raises(etl.ConfigError):
        etl.quality_check_pipeline(config, stage="raw",
                                   source_name="ghost_source")

    disabled_dir = tmp_path / "disabled"
    disabled_dir.mkdir()
    disabled = _write_project(
        disabled_dir,
        """
  quality:
    enabled: false
    checks:
      - name: email_required
        type: not_null
        column: email
        severity: error
""")
    outcome = etl.quality_check_pipeline(disabled, stage="raw")
    assert outcome["quality_enabled"] is False
    assert outcome["note"] and "disabled" in outcome["note"]
    assert outcome["results"] == []


# --------------------------------------------------------------------------- #
# Pipeline enforcement: report_only vs fail_on_error
# --------------------------------------------------------------------------- #


def _loads_of(summary: dict) -> int:
    destinations = summary.get("destinations") or []
    return sum(1 for result in destinations if result.get("status") == "success")


def test_fail_on_error_blocks_the_load(tmp_path):
    rows = ("1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
            "2;Sarah;;Lyon\n")               # missing email -> error rule fails
    config = _write_project(tmp_path, """
  quality:
    execution_mode: fail_on_error
    checks:
      - name: email_required
        type: not_null
        column: email
        severity: error
""", rows=rows)
    load_calls = []
    original_load = SqliteDestinationConnector.load

    def counting_load(self, frame, target, mode):
        load_calls.append(len(frame))
        return original_load(self, frame, target, mode)

    import connectors.registry as registry
    connector = get_destination_connector("sqlite")
    monkey = pytest.MonkeyPatch()
    monkey.setattr(SqliteDestinationConnector, "load", counting_load)
    try:
        with pytest.raises(etl.QualityGateError) as excinfo:
            etl.run(config)
        assert "email_required" in str(excinfo.value)
    finally:
        monkey.undo()
    assert load_calls == []            # NOTHING was loaded
    # The previous destination content does not even exist: the file was
    # never created by a load.
    assert not (tmp_path / "out.db").exists() or \
        _table_count(tmp_path / "out.db") == 0


def _table_count(db_path: Path) -> int:
    import sqlite3
    connection = sqlite3.connect(db_path)
    try:
        return connection.execute(
            "SELECT COUNT(*) FROM dim_clients").fetchone()[0]
    finally:
        connection.close()


def test_report_only_never_blocks_but_reports(tmp_path):
    rows = ("1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
            "2;Sarah;;Lyon\n")               # warning-only violation
    config = _write_project(tmp_path, """
  quality:
    checks:
      - name: email_advisory
        type: not_null
        column: email
        severity: warning
""", rows=rows)
    summary = etl.run(config)
    assert summary["overall_status"] == "success"
    quality = summary.get("quality")
    assert quality is not None
    assert quality["execution_mode"] == "report_only"
    assert quality["failed_error_rules"] == 0
    # The warning DID fail, on both stages (combined + transformed), but it
    # never blocked the run.
    assert quality["combined"]["failed_rules"] == 1
    assert quality["transformed"]["failed_rules"] == 1
    assert _loads_of(summary) == 1


def test_fail_on_error_with_failing_warning_still_loads(tmp_path):
    rows = ("1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
            "2;Sarah;;Lyon\n")
    config = _write_project(tmp_path, """
  quality:
    execution_mode: fail_on_error
    checks:
      - name: email_advisory
        type: not_null
        column: email
        severity: warning
""", rows=rows)
    summary = etl.run(config)
    # Warnings never block, whatever the execution mode.
    assert summary["overall_status"] == "success"
    assert _loads_of(summary) == 1


def test_error_rule_fails_only_on_the_transformed_stage(tmp_path):
    # The email column does not exist in the raw data (added by a
    # transform), so only the transformed-stage rule can fail - and it must
    # block the load under fail_on_error.
    config = _write_project(
        tmp_path, """
  quality:
    execution_mode: fail_on_error
    checks:
      - name: flag_required
        type: not_null
        column: flag
        severity: error
        stage: transformed
""",
        transforms="  transforms:\n"
                   "    - step: add_column\n"
                   "      name: flag\n"
                   "      value: \"\"\n")
    with pytest.raises(etl.QualityGateError) as excinfo:
        etl.run(config)
    assert "flag_required" in str(excinfo.value)


def test_pipeline_without_quality_section_is_unchanged(tmp_path):
    config = _write_project(tmp_path, "")
    summary = etl.run(config)
    assert summary["overall_status"] == "success"
    assert summary.get("quality") is None
    assert _loads_of(summary) == 1


def test_disabled_quality_never_gates_even_with_fail_on_error(tmp_path):
    rows = ("1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
            "2;Sarah;;Lyon\n")
    config = _write_project(tmp_path, """
  quality:
    enabled: false
    execution_mode: fail_on_error
    checks:
      - name: email_required
        type: not_null
        column: email
        severity: error
""", rows=rows)
    summary = etl.run(config)
    # enabled: false - the rules never run, nothing blocks, nothing reported.
    assert summary["overall_status"] == "success"
    assert summary.get("quality") is None
    assert _loads_of(summary) == 1


def test_run_extracts_sources_exactly_once(tmp_path):
    """Quality checks must never re-extract the sources (PART 18)."""
    config = _write_project(tmp_path, FAIL_RULES)
    extract_calls = []

    import connectors.csv_source as csv_module
    original = csv_module.extract_csv

    def counting_extract(path, separator=","):
        extract_calls.append(str(path))
        return original(path, separator=separator)

    import pytest
    monkey = pytest.MonkeyPatch()
    monkey.setattr(csv_module, "extract_csv", counting_extract)
    try:
        etl.run(config)
    finally:
        monkey.undo()
    # Exactly ONE extraction: the quality evaluation reuses the shared
    # DataFrames of the run instead of re-reading the sources.
    assert len(extract_calls) == 1


def test_stage_declared_raw_only_runs_on_the_source_dataset(tmp_path):
    """A rule declared for the 'combined' stage does not gate a single
    source's batch, and a 'raw'-stage rule never runs on the transformed
    output of the quality-check command."""
    quality = """
  quality:
    checks:
      - name: combined_only
        type: not_null
        column: email
        severity: error
        stage: combined
"""
    config = _write_project(tmp_path, quality)
    # On the single source: the combined-stage rule is NOT applied.
    outcome = etl.quality_check_pipeline(config, stage="raw",
                                         source_name="clients_csv")
    assert outcome["results"] == []
    assert outcome["rules_configured"] == 1
    assert outcome["structured"]["results"] == []
    # On the combined dataset it IS applied.
    outcome = etl.quality_check_pipeline(config, stage="combined")
    assert [result["name"] for result in outcome["results"]] == \
        ["combined_only"]


def test_batch_fail_on_error_gates_each_batch(tmp_path):
    rows = ("1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
            "2;Sarah;;Lyon\n")
    config = _write_project(tmp_path, """
  quality:
    execution_mode: fail_on_error
    checks:
      - name: email_required
        type: not_null
        column: email
        severity: error
""", rows=rows)
    with pytest.raises(etl.QualityGateError):
        etl.run(config, batch_size=1)
