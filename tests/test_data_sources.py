"""Phase 1.6 tests: the Data Sources explorer (read-only inspection).

The database helpers are tested against isolated SQLite databases created in
tmp_path (the helpers are dialect-generic: metadata + SELECT only). Connection
failures, credential masking and read-only behaviour are covered explicitly.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import etl  # noqa: E402


@pytest.fixture
def explorer_db(tmp_path) -> str:
    """A tiny isolated database with one table and two rows."""
    dsn = f"sqlite:///{tmp_path / 'source.db'}"
    engine = create_engine(dsn)
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE clients (id INTEGER PRIMARY KEY, nom VARCHAR(50))"))
        connection.execute(text(
            "INSERT INTO clients VALUES (1, 'Ali'), (2, 'Sarah')"))
    engine.dispose()
    return dsn


# --------------------------------------------------------------------------- #
# Credential safety
# --------------------------------------------------------------------------- #


def test_parse_database_name_returns_only_the_database():
    dsn = "postgresql+psycopg2://etl_user:s3cret@localhost:5432/smartetl_target"
    assert app.parse_database_name(dsn) == "smartetl_target"


def test_parse_database_name_never_leaks_credentials():
    dsn = "mysql+pymysql://etl_user:sup3r-secret@db.example.com:3306/smartetl_source"
    name = app.parse_database_name(dsn)
    assert name == "smartetl_source"
    assert "sup3r-secret" not in name
    assert "etl_user" not in name
    assert "db.example.com" not in name


def test_parse_database_name_survives_garbage():
    assert app.parse_database_name(None) is None
    assert app.parse_database_name("") is None
    assert app.parse_database_name("not a dsn") is None


def test_mysql_source_dsn_is_none_without_environment_variable(monkeypatch):
    # The .env file (created and loaded automatically by tests/conftest.py)
    # may legitimately provide MYSQL_DSN: this test needs it absent, so it is
    # removed explicitly to stay hermetic.
    monkeypatch.delenv("MYSQL_DSN", raising=False)
    source = {"name": "s", "type": "mysql", "dsn": "${MYSQL_DSN}",
              "query": "SELECT 1"}
    assert app.mysql_source_dsn(source) is None


def test_connection_errors_are_masked_before_display():
    error = ("(mysql+pymysql://etl_user:topsecret@localhost:3306/db): "
             "connection refused")
    masked = etl.sanitize_connection_error(error)
    assert "topsecret" not in masked
    assert "***" in masked


# --------------------------------------------------------------------------- #
# Configured ETL sources (from config.yaml, nothing hardcoded)
# --------------------------------------------------------------------------- #


def test_etl_source_tables_detects_the_configured_table():
    query = "SELECT id, nom, email, ville FROM clients"
    assert app.etl_source_tables(query) == ["clients"]


def test_etl_source_tables_detects_joins_and_is_case_insensitive():
    assert app.etl_source_tables("select * from a join b on a.x = b.x") == \
        ["a", "b"]


def test_etl_source_tables_without_a_table():
    assert app.etl_source_tables("") == []


# --------------------------------------------------------------------------- #
# Database inspection helpers (read-only)
# --------------------------------------------------------------------------- #


def test_inspect_database_tables_discovers_tables(explorer_db):
    result = etl.inspect_database_tables(explorer_db)
    assert result["connected"] is True
    assert result["error"] is None
    assert result["tables"] == ["clients"]


def test_describe_database_table_returns_schema_and_count(explorer_db):
    result = etl.describe_database_table(explorer_db, "clients")
    assert result["found"] is True
    assert result["record_count"] == 2
    names = [column["name"] for column in result["columns"]]
    types = [column["type"] for column in result["columns"]]
    assert names == ["id", "nom"]
    assert all("INTEGER" in type_ or "VARCHAR" in type_ for type_ in types)


def test_describe_database_table_reports_missing_table(explorer_db):
    result = etl.describe_database_table(explorer_db, "no_such_table")
    assert result["found"] is False
    assert result["columns"] == []


def test_preview_database_table_limits_rows(explorer_db):
    engine = create_engine(explorer_db)
    with engine.begin() as connection:
        for index in range(3, 30):
            connection.execute(text(
                f"INSERT INTO clients VALUES ({index}, 'person {index}')"))
    engine.dispose()

    preview = etl.preview_database_table(explorer_db, "clients", limit=10)
    assert len(preview) == 10          # never the whole table


def test_database_connection_failure_is_reported_not_raised():
    result = etl.inspect_database_tables("mysql+pymysql://u:p@127.0.0.1:1/db")
    assert result["connected"] is False
    assert result["tables"] == []
    assert result["error"]
    # Whatever the driver echoes back, a credential must never appear as-is.
    assert ":p@" not in result["error"]
    assert "u:" not in result["error"]


def test_explorer_is_read_only(explorer_db):
    """Exploring a database must never change its data or its schema."""
    engine = create_engine(explorer_db)
    with engine.connect() as connection:
        before_rows = connection.execute(
            text("SELECT * FROM clients ORDER BY id")).fetchall()
    engine.dispose()
    before_schema = etl.describe_database_table(explorer_db, "clients")

    etl.inspect_database_tables(explorer_db)
    etl.describe_database_table(explorer_db, "clients")
    etl.preview_database_table(explorer_db, "clients", limit=10)

    engine = create_engine(explorer_db)
    with engine.connect() as connection:
        after_rows = connection.execute(
            text("SELECT * FROM clients ORDER BY id")).fetchall()
    engine.dispose()
    after_schema = etl.describe_database_table(explorer_db, "clients")

    assert before_rows == after_rows
    assert before_schema == after_schema


# --------------------------------------------------------------------------- #
# CSV explorer
# --------------------------------------------------------------------------- #


@pytest.fixture
def csv_file(tmp_path) -> Path:
    path = tmp_path / "clients.csv"
    path.write_text(
        "id;nom;email\n"
        "1;Ali Benali;ALI@MAIL.COM\n"
        "2;Sarah Cohen;SARAH@MAIL.COM\n"
        "3;Marc Dupont;MARC@MAIL.COM\n",
        encoding="utf-8")
    return path


def test_csv_source_info_reads_schema_and_counts(csv_file):
    info = app.csv_source_info(csv_file, separator=";")
    assert info["exists"] is True
    assert info["error"] is None
    assert info["columns"] == ["id", "nom", "email"]
    assert info["column_count"] == 3
    assert info["record_count"] == 3
    assert "int64" in info["dtypes"] or "object" in info["dtypes"]
    assert len(info["preview"]) == 3


def test_csv_source_info_limits_the_preview(tmp_path):
    path = tmp_path / "big.csv"
    path.write_text("id\n" + "\n".join(str(i) for i in range(100)),
                    encoding="utf-8")
    info = app.csv_source_info(path)
    assert info["record_count"] == 100
    assert len(info["preview"]) <= 10   # a small preview, never 100 rows


def test_missing_csv_file_is_reported_not_raised(tmp_path):
    info = app.csv_source_info(tmp_path / "deleted.csv")
    assert info["exists"] is False
    assert info["error"] is not None
    assert "not found" in info["error"].lower()
    assert info["preview"] is None


def test_unreadable_csv_file_is_reported_not_raised(tmp_path):
    path = tmp_path / "broken.csv"
    path.write_bytes(b"\xff\xfe\x00broken")
    info = app.csv_source_info(path)
    assert info["exists"] is True
    assert info["error"] is not None    # page keeps working for other sources


def test_csv_source_info_does_not_modify_the_file(csv_file):
    before = csv_file.read_bytes()
    app.csv_source_info(csv_file, separator=";")
    assert csv_file.read_bytes() == before
