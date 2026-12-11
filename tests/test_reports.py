"""Tests of the report rendering and file export (Phase 2).

The report payload used here mimics what ``etl.profile_pipeline`` produces;
the tests verify valid JSON, readable Markdown, timestamped filenames that
never overwrite each other, and the absence of credentials/DSN/records.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from profiling import (profile_dataframe, report_to_json,  # noqa: E402
                       report_to_markdown, timestamped_stem,
                       write_report_files)


def _report() -> dict:
    df = pd.DataFrame({
        "id": [1, 2, 2],
        "email": [" a@x.com ", "bad-email", None],
        "ville": ["Paris", "paris", "Nice"],
    })
    rules = [{"name": "email_required", "type": "not_null",
              "column": "email", "severity": "error"},
             {"name": "valid_email", "type": "email_format",
              "column": "email", "severity": "warning"}]
    profile = profile_dataframe(df, quality_rules=rules,
                                duplicate_keys=[{"columns": ["id"],
                                                 "name": "duplicate_client_ids"}])
    cleaned = df.copy()
    cleaned["email"] = cleaned["email"].str.strip().str.lower()
    cleaned = cleaned.drop_duplicates(subset=["id"])
    after = profile_dataframe(cleaned, quality_rules=rules)
    return {
        "meta": {"pipeline": "integration_clients",
                 "config_file": "config.yaml",
                 "generated_at": "2026-12-03T15:00:00",
                 "scope": "all configured sources", "read_only": True},
        "source_profiles": {"clients_csv": {"profile": profile}},
        "source_errors": [{"name": "clients_mysql",
                           "type": "mysql",
                           "error": "MySQL unreachable (masked-dsn error)"}],
        "combined": {"label": "Combined raw data (before transformations)",
                     "profile": profile},
        "transformed": {"label": "Transformed pipeline output",
                        "profile": after},
        "comparison": {
            "rows": [{"metric": "Records", "before": 3, "after": 2,
                      "change": -1, "lower_is_better": None}],
            "rules": [{"rule": "email_required", "before": "passed",
                       "after": "passed"}],
            "metrics": [],
        },
        "error": None,
        "files": {},
    }


# --------------------------------------------------------------------------- #
# JSON
# --------------------------------------------------------------------------- #


def test_report_json_is_valid_and_complete():
    payload = json.loads(report_to_json(_report()))
    assert payload["meta"]["pipeline"] == "integration_clients"
    assert payload["combined"]["profile"]["dataset"]["rows"] == 3
    assert payload["source_profiles"]["clients_csv"]["profile"][
        "quality"]["metrics"]["completeness_pct"] == 88.89


def test_json_survives_nan_and_numpy_types():
    df = pd.DataFrame({"a": [np.nan], "b": pd.array([7], dtype="Int64")})
    profile = profile_dataframe(df)
    text = report_to_json({"combined": {"profile": profile}})
    payload = json.loads(text)                  # must be strictly parseable
    # No NaN/Infinity JSON literal outside of string values (issue texts may
    # legitimately contain the word 'NaN').
    outside_strings = re.sub(r'"[^"]*"', '""', text)
    assert "NaN" not in outside_strings
    assert "Infinity" not in outside_strings
    assert payload["combined"]["profile"]["columns"]["b"]["min"] == 7.0


# --------------------------------------------------------------------------- #
# Markdown
# --------------------------------------------------------------------------- #


def test_markdown_is_readable_and_structured():
    markdown = report_to_markdown(_report())
    assert markdown.startswith("# SmartETL profile report")
    assert "Combined raw data" in markdown
    assert "Transformed pipeline output" in markdown
    assert "Before / after comparison" in markdown
    assert "email_required" in markdown
    assert "PASS" in markdown or "FAIL" in markdown
    assert "no data was modified" in markdown


def test_markdown_reports_source_errors_and_transform_errors():
    report = _report()
    report["error"] = {"stage": "transform", "message": "step 2 exploded"}
    markdown = report_to_markdown(report)
    assert "Transformation failed" in markdown
    assert "step 2 exploded" in markdown
    assert "clients_mysql" in markdown


def test_markdown_handles_a_minimal_report():
    minimal = {"meta": {}, "source_errors": [], "combined":
               {"profile": profile_dataframe(pd.DataFrame())}}
    markdown = report_to_markdown(minimal)
    assert "SmartETL profile report" in markdown


# --------------------------------------------------------------------------- #
# Privacy
# --------------------------------------------------------------------------- #


def test_reports_never_contain_credentials_or_dsns():
    text = report_to_json(_report()) + report_to_markdown(_report())
    for marker in ("secret", "password", "psycopg2", "pymysql",
                   "postgres://", "mysql://", "5432", "3306", "MYSQL_DSN",
                   "POSTGRES_DSN"):
        assert marker not in text, marker


def test_reports_do_not_dump_whole_records():
    # 25 distinct e-mails: the column is high-cardinality, so no value is
    # persisted. The low-cardinality 'ville' column only keeps its top 5
    # aggregated values (documented behaviour for categorical profiling).
    df = pd.DataFrame({
        "email": [f"user{i}@example.com" for i in range(25)],
        "ville": ["Paris", "Lyon", "Nice"] * 8 + ["Paris"],
    })
    report = {"meta": {}, "source_errors": [], "combined":
              {"profile": profile_dataframe(df)}}
    text = report_to_json(report)
    assert "user0@example.com" not in text
    assert "user24@example.com" not in text
    top = report["combined"]["profile"]["columns"]["ville"]["top_values"]
    assert len(top) == 3                    # 3 distinct values, capped at 5
    assert all(len(value) <= 40 for value, _count in top)


# --------------------------------------------------------------------------- #
# File export
# --------------------------------------------------------------------------- #


def test_timestamped_stem_format():
    assert re.fullmatch(r"profile_\d{4}-\d{2}-\d{2}_\d{6}",
                        timestamped_stem())


def test_write_report_files_creates_json_and_markdown(tmp_path):
    written = write_report_files(_report(), tmp_path)
    assert set(written) == {"json", "markdown"}
    json_path = Path(written["json"])
    markdown_path = Path(written["markdown"])
    assert json_path.exists() and markdown_path.exists()
    assert json.loads(json_path.read_text(encoding="utf-8"))["meta"][
        "pipeline"] == "integration_clients"
    assert "SmartETL profile report" in markdown_path.read_text(
        encoding="utf-8")
    assert re.match(r"profile_\d{4}-\d{2}-\d{2}_\d{6}\.(json|md)$",
                    json_path.name)


def test_write_report_files_never_overwrites(tmp_path):
    stem = "profile_2026-12-03_150000"
    first = write_report_files(_report(), tmp_path, stem=stem)
    second = write_report_files(_report(), tmp_path, stem=stem)
    assert first["json"] != second["json"]
    assert len(list(tmp_path.glob("profile_2026-12-03_150000*.json"))) == 2
    assert len(list(tmp_path.glob("profile_2026-12-03_150000*.md"))) == 2


def test_write_report_files_rejects_unknown_format(tmp_path):
    with pytest.raises(ValueError):
        write_report_files(_report(), tmp_path, formats=["csv"])
