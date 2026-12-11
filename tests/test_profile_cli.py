"""End-to-end tests of the Phase 2 CLI commands (profile, quality-check).

Only CSV sources are used: the tests never touch MySQL or PostgreSQL. A
temporary configuration file (with an optional quality section) drives
``etl.profile_pipeline`` / ``etl.quality_check_pipeline`` through ``etl.main``,
exactly like a user command would.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import mysql_source  # noqa: E402


@pytest.fixture
def csv_project(tmp_path, monkeypatch):
    """A tiny CSV-only project: config + data + isolated reports directory."""
    (tmp_path / "clients.csv").write_text(
        "id;nom;email;ville\n"
        "1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
        "2;Sarah;sarah@example.com;Lyon\n"
        "2;Sarah;sarah@example.com;Lyon\n",  # duplicate row on purpose
        encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: csv_only\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms:\n"
        "    - step: trim\n"
        "      columns: [nom, email, ville]\n"
        "    - step: lower\n"
        "      columns: [email]\n"
        "    - step: deduplicate\n"
        "      subset: [id]\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")
    # Reports of the CLI must land in an isolated directory, never in the
    # developer's project: the fixture chdir's into the temporary project.
    monkeypatch.chdir(tmp_path)
    return {"root": tmp_path, "config": config}


QUALITY_BLOCK = """
  quality:
    duplicate_keys:
      - columns: ["id"]
        name: "duplicate_client_ids"
    checks:
      - name: "email_required"
        type: "not_null"
        column: "email"
        severity: "error"
      - name: "unique_client_id"
        type: "unique"
        column: "id"
        severity: "error"
      - name: "clean_names"
        type: "no_whitespace"
        column: "nom"
        severity: "warning"
"""


def _add_quality(config_path: Path) -> None:
    text = config_path.read_text(encoding="utf-8")
    text = text.replace("  target:\n", QUALITY_BLOCK.lstrip("\n") + "  target:\n")
    config_path.write_text(text, encoding="utf-8")


# --------------------------------------------------------------------------- #
# profile
# --------------------------------------------------------------------------- #


def test_profile_cli_creates_timestamped_reports(csv_project, capsys):
    exit_code = etl.main(["profile", "--config", str(csv_project["config"])])
    assert exit_code == 0

    reports_dir = csv_project["root"] / "reports"
    files = sorted(p.name for p in reports_dir.iterdir())
    assert len(files) == 2
    assert files[0].startswith("profile_") and files[0].endswith(".json")
    assert files[1].endswith(".md")

    payload = json.loads((reports_dir / files[0]).read_text(encoding="utf-8"))
    assert payload["meta"]["pipeline"] == "csv_only"
    assert payload["combined"]["profile"]["dataset"]["rows"] == 3
    # The transform deduplicated one row: the comparison reports it honestly.
    rows = {row["metric"]: row for row in payload["comparison"]["rows"]}
    assert rows["Records"]["before"] == 3
    assert rows["Records"]["after"] == 2
    assert rows["Records"]["change"] == -1
    assert rows["Duplicate rows"]["after"] == 0
    # No DSN of any kind in the JSON report.
    assert "postgres" not in (reports_dir / files[0]).read_text(
        encoding="utf-8")

    output = capsys.readouterr().out
    assert "Data profile 'csv_only'" in output
    assert "Before / after" in output


def test_profile_cli_single_source(csv_project):
    exit_code = etl.main(["profile", "--config", str(csv_project["config"]),
                          "--source", "clients_csv",
                          "--format", "json"])
    assert exit_code == 0
    reports_dir = csv_project["root"] / "reports"
    files = list(reports_dir.iterdir())
    assert len(files) == 1 and files[0].suffix == ".json"


def test_profile_single_source_extracts_only_the_selected_source(
        tmp_path, monkeypatch):
    """``profile --source clients_a`` must never extract other sources.

    Regression: profile_pipeline() filtered the source list for its report
    but still passed the FULL configuration to the extractor, so unrelated
    sources - including MySQL - were read (or failed) on every single-source
    run. Only the selected source may be extracted, and the combined and
    transformed profiles must be built from it alone.
    """
    (tmp_path / "clients_a.csv").write_text(
        "id;nom\n1;Ali \n2;Sarah\n", encoding="utf-8")
    (tmp_path / "clients_b.csv").write_text(
        "id;nom\n3;Cara\n4;Dan\n5;Eve\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: two_sources\n"
        "  sources:\n"
        "    - name: clients_a\n"
        "      type: csv\n"
        "      path: clients_a.csv\n"
        "      separator: ';'\n"
        "    - name: clients_b\n"
        "      type: csv\n"
        "      path: clients_b.csv\n"
        "      separator: ';'\n"
        "    - name: mysql_source\n"
        "      type: mysql\n"
        "      dsn: ${SMARTETL_TEST_PROFILE_MYSQL_DSN}\n"
        "      query: SELECT id, nom FROM clients\n"
        "  transforms:\n"
        "    - step: trim\n"
        "      columns: [nom]\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")
    monkeypatch.setenv("SMARTETL_TEST_PROFILE_MYSQL_DSN",
                       "mysql+pymysql://u:p@localhost:3306/db")

    extracted: list[str] = []
    real_extract = etl._extract_source

    def recording_extract(source):
        extracted.append(source["name"])
        return real_extract(source)

    monkeypatch.setattr(etl, "_extract_source", recording_extract)

    def forbidden_mysql(*args, **kwargs):
        raise AssertionError("an unrelated MySQL source was contacted")

    monkeypatch.setattr(mysql_source, "extract_mysql", forbidden_mysql)

    exit_code = etl.main(["profile", "--config", str(config),
                          "--source", "clients_a",
                          "--output-dir", str(tmp_path / "reports")])
    assert exit_code == 0
    # clients_b was never extracted - and MySQL was never contacted.
    assert extracted == ["clients_a"]

    payload = json.loads(next((tmp_path / "reports").glob("*.json")).read_text(
        encoding="utf-8"))
    assert payload["meta"]["scope"] == "clients_a"
    assert payload["meta"]["source_names"] == ["clients_a"]
    assert payload["source_errors"] == []   # clients_b: no failed extraction
    assert payload["combined"]["profile"]["dataset"]["rows"] == 2
    assert payload["combined"]["profile"]["dataset"]["columns"] == 2
    # The transformed profile is built from the selected source only.
    assert payload["transformed"]["profile"]["dataset"]["rows"] == 2


def test_profile_cli_unknown_source_fails_clearly(csv_project):
    # etl.main turns the ConfigError into exit code 1 with a clear message.
    exit_code = etl.main(["profile", "--config", str(csv_project["config"]),
                          "--source", "ghost"])
    assert exit_code == 1


def test_profile_cli_transform_failure_is_explained(tmp_path, capsys):
    (tmp_path / "clients.csv").write_text(
        "id;nom\n1;Ali\n2;Bob\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: broken_transform\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "  transforms:\n"
        "    - step: filter\n"
        "      column: absent_column\n"
        "      equals: \"x\"\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n",
        encoding="utf-8")
    exit_code = etl.main(["profile", "--config", str(config)])
    assert exit_code == 0                     # profiling completed partially
    output = capsys.readouterr().out
    assert "transformation failed" in output.lower()
    report_files = list((tmp_path / "reports").iterdir())
    payload = json.loads(next(f for f in report_files
                              if f.suffix == ".json").read_text(
                                  encoding="utf-8"))
    assert payload["error"]["stage"] == "transform"
    assert payload["comparison"] is None
    assert payload["combined"]["profile"]["dataset"]["rows"] == 2


def test_profile_uses_stage_mapped_columns_and_reports_skipped_ones(
        tmp_path):
    """The profile checks 'column' on the raw data and 'transformed_column'
    on the transformed output; a rule whose stage column is missing is
    reported as skipped - never as a data-quality failure."""
    (tmp_path / "clients.csv").write_text(
        "id;nom\n1;Ali \n2;Sarah\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: rename_flow\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms:\n"
        "    - step: rename\n"
        "      mapping: { nom: nom_complet }\n"
        "    - step: trim\n"
        "      columns: [nom_complet]\n"
        "  quality:\n"
        "    checks:\n"
        "      - name: clean_client_name       # mapped: nom -> nom_complet\n"
        "        type: no_whitespace\n"
        "        column: nom\n"
        "        transformed_column: nom_complet\n"
        "        severity: warning\n"
        "      - name: missing_mapping         # transformed-only column,\n"
        "        type: no_whitespace           # no transformed_column given\n"
        "        column: nom_complet\n"
        "        severity: warning\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")

    report = etl.profile_pipeline(str(config), write_files=False)

    combined_results = {r["name"]: r
                        for r in report["combined"]["profile"]["quality"]["results"]}
    transformed_results = {r["name"]: r
                           for r in
                           report["transformed"]["profile"]["quality"]["results"]}

    # The mapped rule runs on BOTH stages, each with its own column.
    assert combined_results["clean_client_name"]["column"] == "nom"
    assert combined_results["clean_client_name"]["passed"] is False
    assert transformed_results["clean_client_name"]["column"] == "nom_complet"
    assert transformed_results["clean_client_name"]["passed"] is True

    # Without the mapping, the transformed-only column cannot be checked on
    # the raw data: skipped there (never a failure), executed after the rename.
    assert combined_results["missing_mapping"]["skipped"] is True
    assert combined_results["missing_mapping"]["passed"] is None
    assert transformed_results["missing_mapping"]["column"] == "nom_complet"
    assert transformed_results["missing_mapping"]["passed"] is True
    assert report["combined"]["profile"]["quality"]["metrics"]["rules_skipped"] == 1
    assert report["error"] is None


# --------------------------------------------------------------------------- #
# quality-check
# --------------------------------------------------------------------------- #


def test_quality_check_exit_one_when_error_rule_fails(csv_project):
    _add_quality(csv_project["config"])
    # The checked stage is the RAW combined data (3 records with id 1,2,2):
    # unique_client_id is an error-severity rule that fails -> exit code 1,
    # even though the warning-severity rule fails too.
    exit_code = etl.main(["quality-check", "--config",
                          str(csv_project["config"])])
    assert exit_code == 1


def test_quality_check_maps_rule_columns_per_stage(tmp_path):
    """'column' is checked on the raw data, 'transformed_column' after the
    transforms (the user-facing rename scenario)."""
    (tmp_path / "clients.csv").write_text(
        "id;nom;email\n"
        "1;Ali ;ali@example.com\n"
        "2;Sarah;sarah@example.com\n",
        encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: rename_flow\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms:\n"
        "    - step: rename\n"
        "      mapping: { nom: nom_complet }\n"
        "    - step: trim\n"
        "      columns: [nom_complet]\n"
        "  quality:\n"
        "    checks:\n"
        "      - name: clean_client_name\n"
        "        type: no_whitespace\n"
        "        column: nom\n"
        "        transformed_column: nom_complet\n"
        "        severity: warning\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")

    raw = etl.quality_check_pipeline(str(config), stage="raw")
    raw_result = raw["results"][0]
    assert raw_result["column"] == "nom"          # raw stage: source column
    assert raw_result["passed"] is False          # 'Ali ' has whitespace
    assert not raw_result.get("skipped")

    transformed = etl.quality_check_pipeline(str(config),
                                             stage="transformed")
    transformed_result = transformed["results"][0]
    assert transformed_result["column"] == "nom_complet"  # mapped column used
    assert transformed_result["passed"] is True   # trim cleaned the values
    assert not transformed_result.get("skipped")


def test_quality_check_skips_a_removed_column_without_failing(
        tmp_path, capsys):
    """A rule whose column the transforms drop is SKIPPED, never a failure.

    Regression: the missing column used to be reported as a failed
    error-severity rule, so quality-check exited 1 although the data was
    perfectly fine.
    """
    (tmp_path / "clients.csv").write_text(
        "id;nom;email\n1;Ali;ali@example.com\n2;Sarah;sarah@example.com\n",
        encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: dropped_column\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms:\n"
        "    - step: select_columns\n"
        "      columns: [id, email]\n"
        "  quality:\n"
        "    checks:\n"
        "      - name: nom_required\n"
        "        type: not_null\n"
        "        column: nom\n"
        "        severity: error\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")

    outcome = etl.quality_check_pipeline(str(config), stage="transformed")
    result = outcome["results"][0]
    assert result["skipped"] is True and result["passed"] is None
    assert outcome["metrics"]["rules_skipped"] == 1
    assert outcome["metrics"]["rules_failed"] == 0

    # Through the CLI: reported transparently, but never a failure.
    exit_code = etl.main(["quality-check", "--config", str(config),
                          "--stage", "transformed"])
    assert exit_code == 0
    assert "SKIPPED" in capsys.readouterr().out


def test_quality_check_exit_zero_on_clean_data(tmp_path):
    (tmp_path / "clients.csv").write_text(
        "id;nom;email\n1;Ali;ali@example.com\n2;Sarah;sarah@example.com\n",
        encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: clean_data\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        + QUALITY_BLOCK + "\n",
        encoding="utf-8")
    assert etl.main(["quality-check", "--config", str(config)]) == 0


def test_quality_check_transformed_stage(csv_project):
    _add_quality(csv_project["config"])
    # The transformed stage renames nothing here, but trim+deduplicate fixed
    # the duplicates -> every error rule passes -> exit 0.
    exit_code = etl.main(["quality-check", "--config",
                          str(csv_project["config"]),
                          "--stage", "transformed"])
    assert exit_code == 0


def test_quality_check_without_quality_section_succeeds(tmp_path, capsys):
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: no_rules\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n",
        encoding="utf-8")
    exit_code = etl.main(["quality-check", "--config", str(config)])
    assert exit_code == 0
    assert "No quality rules are configured" in capsys.readouterr().out


def test_quality_check_unknown_stage_is_rejected(csv_project):
    with pytest.raises(etl.ConfigError):
        etl.quality_check_pipeline(csv_project["config"], stage="fluffy")


def test_validate_config_accepts_quality_section(csv_project, capsys):
    _add_quality(csv_project["config"])
    exit_code = etl.main(["validate-config", "--config",
                          str(csv_project["config"])])
    assert exit_code == 0
    assert "3 configured rule(s)" in capsys.readouterr().out


def test_validate_config_rejects_broken_quality_section(tmp_path, capsys):
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: broken_quality\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "  quality:\n"
        "    checks:\n"
        "      - name: bad\n"
        "        type: astrology\n"
        "        column: nom\n",
        encoding="utf-8")
    # etl.main turns the ConfigError into exit code 1 and logs the problem.
    # A temporary handler is used because the CLI console handler may hold a
    # stderr stream captured by another test earlier in the session.
    import logging

    records: list[str] = []
    collector = logging.Handler()
    collector.emit = lambda record: records.append(record.getMessage())
    etl.log.addHandler(collector)
    try:
        assert etl.main(["validate-config", "--config", str(config)]) == 1
    finally:
        etl.log.removeHandler(collector)
    assert any("astrology" in message for message in records)
