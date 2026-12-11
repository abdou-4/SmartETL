"""C6 review fix: verify the schema-discovery and preview contracts of EVERY
registered source connector against its REAL implementation.

The Phase 3 capability metadata grants ``schema_discovery`` and ``preview``
to every registered source unconditionally, because both are part of the
abstract base contract. These tests make that claim HONEST: each registered
source must really report metadata and produce a read-only preview -

- offline file sources (csv, excel, json, parquet, sqlite) run against real
  temporary fixtures: the full implementation executes;
- MongoDB runs against the shared driver fakes of tests/test_mongodb_source.py
  (the connector code path executes end to end);
- PostgreSQL runs the real get_metadata contract over faked inspection
  functions and pushes a real preview through the module boundary (the same
  mocking style as tests/test_postgres_source.py);
- MySQL verifies the documented offline contract (structured unavailability,
  never a raise, sanitized error) plus the real preview dispatch.

No test in this module touches a real server or modifies real data.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from connectors import SOURCE_CONNECTORS, get_source_connector  # noqa: E402
from connectors.base import SourceMetadata  # noqa: E402

_PG_DSN = "postgresql+psycopg2://user:s3cret@127.0.0.1:1/hr_db"

# --------------------------------------------------------------------------- #
# Offline file sources: REAL fixtures, REAL implementations
# --------------------------------------------------------------------------- #


def _csv_fixture(tmp_path):
    (tmp_path / "data.csv").write_text("id,nom\n1,Ali\n2,Sara\n",
                                       encoding="utf-8")
    return {"name": "s", "type": "csv", "path": "data.csv"}, {"id", "nom"}


def _excel_fixture(tmp_path):
    pd.DataFrame({"id": [1, 2], "nom": ["Ali", "Sara"]}).to_excel(
        tmp_path / "data.xlsx", index=False)
    return {"name": "s", "type": "excel", "path": "data.xlsx"}, {"id", "nom"}


def _json_fixture(tmp_path):
    (tmp_path / "data.json").write_text(
        '[{"id": "1", "nom": "Ali"}, {"id": "2", "nom": "Sara"}]',
        encoding="utf-8")
    return {"name": "s", "type": "json", "path": "data.json"}, {"id", "nom"}


def _parquet_fixture(tmp_path):
    pd.DataFrame({"id": [1, 2], "nom": ["Ali", "Sara"]}).to_parquet(
        tmp_path / "data.parquet", index=False)
    return {"name": "s", "type": "parquet", "path": "data.parquet"}, \
        {"id", "nom"}


def _sqlite_fixture(tmp_path):
    path = tmp_path / "data.db"
    connection = sqlite3.connect(path)
    try:
        connection.execute("CREATE TABLE employees (id INTEGER, nom TEXT)")
        connection.execute("INSERT INTO employees VALUES (1, 'Ali')")
        connection.execute("INSERT INTO employees VALUES (2, 'Sara')")
        connection.commit()
    finally:
        connection.close()
    return ({"name": "s", "type": "sqlite", "path": "data.db",
             "table": "employees"}, {"id", "nom"})


_FILE_FIXTURES = {
    "csv": _csv_fixture,
    "excel": _excel_fixture,
    "json": _json_fixture,
    "parquet": _parquet_fixture,
    "sqlite": _sqlite_fixture,
}


@pytest.mark.parametrize("source_type", sorted(_FILE_FIXTURES))
def test_file_source_really_discovers_schema_and_previews(tmp_path,
                                                          source_type):
    config, expected_columns = _FILE_FIXTURES[source_type](tmp_path)
    connector = get_source_connector(source_type)
    normalized = connector.normalize_config(config, base_dir=tmp_path)

    metadata = connector.get_metadata(normalized)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True, metadata.error
    assert set(metadata.columns) == expected_columns
    assert metadata.record_count == 2

    preview = connector.preview(normalized, limit=1)
    assert isinstance(preview, pd.DataFrame)
    assert len(preview) == 1                     # the limit is respected
    assert set(preview.columns) == expected_columns


# --------------------------------------------------------------------------- #
# MongoDB: REAL connector code path over the shared driver fakes
# --------------------------------------------------------------------------- #


def test_mongodb_get_metadata_and_preview_run_the_real_contract(monkeypatch):
    from test_mongodb_source import fake_factory
    documents = [{"email": "a@example.test", "active": True},
                 {"email": "b@example.test", "active": True}]
    fake_factory(monkeypatch, documents=documents,
                 collections={"events": documents})
    connector = get_source_connector("mongodb")
    config = {"name": "m", "type": "mongodb",
              "uri": "mongodb://reader:secret@example.test:27017/analytics",
              "database": "analytics", "collection": "events"}

    metadata = connector.get_metadata(config)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True, metadata.error
    assert metadata.columns                      # real flattened document keys
    assert metadata.record_count == 2
    assert "events" in metadata.extra["collections"]
    assert "secret" not in str(metadata.extra)   # credentials never leak

    preview = connector.preview(config, limit=1)
    assert isinstance(preview, pd.DataFrame)
    assert len(preview) == 1
    assert set(preview.columns) == {"email", "active"}  # the document keys


# --------------------------------------------------------------------------- #
# PostgreSQL: real get_metadata contract + real preview dispatch
# --------------------------------------------------------------------------- #


def test_postgres_get_metadata_runs_the_real_contract(monkeypatch):
    import connectors.postgres_source as pg_module

    def fake_inspect(dsn):
        return {"connected": True, "error": None,
                "schemas": [{"name": "public", "tables": ["employees"]}]}

    def fake_describe(dsn, table, schema="public"):
        return {"error": None, "found": True,
                "columns": [{"name": "id", "type": "INTEGER"},
                            {"name": "nom", "type": "TEXT"}],
                "record_count": 2}

    monkeypatch.setattr(pg_module, "inspect_database_schemas", fake_inspect)
    monkeypatch.setattr(pg_module, "describe_database_table", fake_describe)
    connector = get_source_connector("postgres")
    metadata = connector.get_metadata(
        {"name": "pg", "type": "postgres", "dsn": _PG_DSN,
         "schema": "public", "table": "employees"})
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True
    assert set(metadata.columns) == {"id", "nom"}
    assert metadata.record_count == 2
    assert "s3cret" not in str(metadata.extra)   # the DSN never leaks


def test_postgres_preview_pushes_the_limit_into_the_database(monkeypatch):
    import connectors.postgres_source as pg_module
    connector = get_source_connector("postgres")
    captured: dict = {}

    def fake_preview_query_rows(dsn, query, limit=10):
        captured["limit"] = limit
        return pd.DataFrame({"id": [1, 2]})      # what the DB would return

    monkeypatch.setattr(pg_module, "preview_query_rows",
                        fake_preview_query_rows)
    frame = connector.preview(
        {"name": "pg", "type": "postgres", "dsn": _PG_DSN,
         "query": "SELECT id FROM employees"}, limit=2)
    assert captured["limit"] == 2                # limit pushed INTO the query
    assert list(frame.columns) == ["id"]


# --------------------------------------------------------------------------- #
# MySQL: documented offline contract + real preview dispatch
# --------------------------------------------------------------------------- #


def test_mysql_metadata_reports_an_offline_database_without_raising():
    connector = get_source_connector("mysql")
    config = connector.normalize_config(
        {"name": "m", "type": "mysql",
         "dsn": "mysql+pymysql://user:pw@127.0.0.1:1/src",
         "query": "SELECT id, nom FROM clients"})
    metadata = connector.get_metadata(config)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is False           # structured unavailability
    assert metadata.error                        # ... reported, never raised
    assert ":pw@" not in metadata.error          # credentials sanitized
    assert metadata.extra["query_tables"] == ["clients"]


def test_mysql_preview_pushes_the_limit_into_the_database(monkeypatch):
    import connectors.mysql_source as mysql_module
    connector = get_source_connector("mysql")
    captured: dict = {}

    def fake_preview_query_rows(dsn, query, limit=10):
        captured["limit"] = limit
        return pd.DataFrame({"id": [1, 2]})

    monkeypatch.setattr(mysql_module, "preview_query_rows",
                        fake_preview_query_rows)
    frame = connector.preview(
        {"name": "m", "type": "mysql",
         "dsn": "mysql+pymysql://user:pw@127.0.0.1:1/src",
         "query": "SELECT id FROM clients"}, limit=2)
    assert captured["limit"] == 2                # limit pushed INTO the query
    assert list(frame.columns) == ["id"]


# --------------------------------------------------------------------------- #
# Coverage guard: the tests above cover EVERY registered source
# --------------------------------------------------------------------------- #


def test_every_registered_source_is_covered_by_the_contract_tests():
    """C6 guard: a NEW source connector must extend this module.

    If someone registers another source without verifying its
    schema-discovery/preview contract here, this test fails - the
    unconditional capability advertisement stays honest.
    """
    covered = set(_FILE_FIXTURES) | {"mysql", "postgres", "mongodb"}
    assert set(SOURCE_CONNECTORS) == covered, (
        "A source connector is registered but has no schema-discovery/"
        f"preview contract verification here: "
        f"{sorted(set(SOURCE_CONNECTORS) - covered)}")
