"""Cross-connector integration tests of the quality engine (PART 28).

Every registered file source (CSV, JSON, Excel, Parquet, SQLite) runs the
SAME quality checks through the SAME code path (``etl.quality_check_pipeline``
on temporary files). MySQL and PostgreSQL are exercised with MOCKED extract
functions - no real database server is contacted, and the user's
demonstration databases are never touched.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402

QUALITY_BLOCK = """
  quality:
    checks:
      - name: id_required
        type: not_null
        column: id
        severity: error
      - name: id_unique
        type: unique
        column: id
        severity: warning
"""


@pytest.fixture
def quality_project(tmp_path):
    """A project directory the per-format fixtures write their data into."""
    config_dir = tmp_path / "project"
    config_dir.mkdir()
    return config_dir


def _config_with(config_dir: Path, source_yaml: str) -> Path:
    config = config_dir / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: quality_connectors\n"
        "  sources:\n"
        f"{source_yaml}"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        "    path: out.parquet\n"
        f"{QUALITY_BLOCK}",
        encoding="utf-8")
    return config


# --------------------------------------------------------------------------- #
# File-based sources: the REAL connectors on temporary files
# --------------------------------------------------------------------------- #


def _assert_quality_outcome(outcome: dict) -> None:
    assert outcome["note"] is None
    assert outcome["records"] == 3
    names = {result["name"] for result in outcome["results"]}
    assert names == {"id_required", "id_unique"}
    by_name = {result["name"]: result for result in outcome["results"]}
    # id column: [1, 2, None] -> one missing value, no duplicate.
    assert by_name["id_required"]["affected"] == 1
    assert by_name["id_required"]["passed"] is False
    assert by_name["id_unique"]["passed"] is True


def test_csv_source_quality_checks(tmp_path):
    (tmp_path / "clients.csv").write_text("id;nom\n1;Ali\n2;Sarah\n;Noor\n",
                                          encoding="utf-8")
    config = _config_with(
        tmp_path, "    - name: clients_csv\n"
                  "      type: csv\n"
                  "      path: clients.csv\n"
                  "      separator: ';'\n")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))


def test_json_source_quality_checks(tmp_path):
    (tmp_path / "clients.json").write_text(
        json.dumps([{"id": 1, "nom": "Ali"}, {"id": 2, "nom": "Sarah"},
                    {"nom": "Noor"}]), encoding="utf-8")
    config = _config_with(
        tmp_path, "    - name: clients_json\n"
                  "      type: json\n"
                  "      path: clients.json\n")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))


def test_excel_source_quality_checks(tmp_path):
    with pd.ExcelWriter(tmp_path / "clients.xlsx",
                        engine="openpyxl") as writer:
        pd.DataFrame({"id": [1, 2, None], "nom": ["Ali", "Sarah", "Noor"]}
                     ).to_excel(writer, sheet_name="Staff", index=False)
    config = _config_with(
        tmp_path, "    - name: clients_excel\n"
                  "      type: excel\n"
                  "      path: clients.xlsx\n")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))


def test_parquet_source_quality_checks(tmp_path):
    pd.DataFrame({"id": [1, 2, None], "nom": ["Ali", "Sarah", "Noor"]}
                 ).to_parquet(tmp_path / "clients.parquet", index=False)
    config = _config_with(
        tmp_path, "    - name: clients_parquet\n"
                  "      type: parquet\n"
                  "      path: clients.parquet\n")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))


def test_sqlite_source_quality_checks(tmp_path):
    connection = sqlite3.connect(tmp_path / "clients.db")
    try:
        connection.execute("CREATE TABLE clients (id INTEGER, nom TEXT)")
        connection.executemany("INSERT INTO clients VALUES (?, ?)",
                               [(1, "Ali"), (2, "Sarah"), (None, "Noor")])
        connection.commit()
    finally:
        connection.close()
    config = _config_with(
        tmp_path, "    - name: clients_sqlite\n"
                  "      type: sqlite\n"
                  "      path: clients.db\n"
                  "      table: clients\n")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))


# --------------------------------------------------------------------------- #
# MySQL / PostgreSQL sources: MOCKED connectors (no server, no demo DB)
# --------------------------------------------------------------------------- #


def _database_project(tmp_path, source_type: str, dsn_env: str) -> Path:
    (tmp_path / "config.yaml").write_text(
        "pipeline:\n"
        "  name: quality_mocked_db\n"
        "  sources:\n"
        f"    - name: db_source\n"
        f"      type: {source_type}\n"
        f"      dsn: ${{{dsn_env}}}\n"
        "      query: \"SELECT id, nom FROM clients\"\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        "    path: out.parquet\n"
        f"{QUALITY_BLOCK}",
        encoding="utf-8")
    return tmp_path / "config.yaml"


def test_mysql_source_quality_checks_with_mocked_extraction(
        tmp_path, monkeypatch):
    import connectors.mysql_source as mysql_module

    frame = pd.DataFrame({"id": [1, 2, None], "nom": ["Ali", "Sarah", "Noor"]})
    calls = []

    def fake_extract(dsn, query):
        calls.append((dsn, query))
        return frame.copy()

    monkeypatch.setattr(mysql_module, "extract_mysql", fake_extract)
    config = _database_project(tmp_path, "mysql", "MYSQL_DSN")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))
    assert len(calls) == 1
    # The mock received the EXPANDED dsn from the environment - the query is
    # executed verbatim, exactly like a real run would.
    assert calls[0][1] == "SELECT id, nom FROM clients"


def test_postgres_source_quality_checks_with_mocked_extraction(
        tmp_path, monkeypatch):
    import connectors.postgres_source as postgres_module

    frame = pd.DataFrame({"id": [1, 2, None], "nom": ["Ali", "Sarah", "Noor"]})

    def fake_extract(dsn, table=None, schema=None, query=None):
        return frame.copy()

    monkeypatch.setenv("POSTGRES_SOURCE_DSN",
                       "postgresql+psycopg2://u:p@localhost:5432/testdb")
    monkeypatch.setattr(postgres_module, "extract_postgres", fake_extract)
    config = _database_project(tmp_path, "postgres", "POSTGRES_SOURCE_DSN")
    _assert_quality_outcome(etl.quality_check_pipeline(config, stage="raw"))
