"""Unit tests of the PostgreSQL SOURCE connector (Phase 3.2) - no server.

These tests cover everything that does NOT need a real PostgreSQL:

- configuration validation (schema/table vs query, identifiers, SELECT-only),
- normalization (DSN placeholder expansion, default schema),
- offline behaviour (metadata/test_connection report the problem instead of
  raising, connection errors are sanitized),
- resource cleanup (the engine is disposed even when the read fails),
- the table vs query extraction dispatch (mocked at the engine boundary).

The tests that need a REAL PostgreSQL run separately, only when
SMARTETL_TEST_POSTGRES_DSN is set (tests/test_postgres_source_integration.py).
"""

from __future__ import annotations

import contextlib
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy.exc import SQLAlchemyError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import get_source_connector  # noqa: E402
from connectors.base import ExtractError  # noqa: E402
from connectors import postgres_source as pg_module  # noqa: E402

DSN = "postgresql+psycopg2://etl_user:s3cret@localhost:5432/hr_db"


class _FakeEngine:
    """Minimal SQLAlchemy engine stand-in that records disposal."""

    def __init__(self, dsn: str):
        self.dsn = dsn
        self.disposed = False

    def connect(self):
        return contextlib.nullcontext(object())

    def dispose(self):
        self.disposed = True


# --------------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------------- #


def test_connector_requires_a_table_or_a_query():
    connector = get_source_connector("postgres")
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN})
    assert any("provide 'table'" in error for error in errors)


def test_connector_rejects_table_and_query_together():
    connector = get_source_connector("postgres")
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN, "table": "employees",
         "query": "SELECT id FROM employees"})
    assert any("not both" in error for error in errors)


def test_connector_rejects_non_plain_identifiers():
    connector = get_source_connector("postgres")
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "table": "employees; DROP TABLE x"})
    assert any("'table' must be a plain identifier" in error
               for error in errors)
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr;drop",
         "table": "employees"})
    assert any("'schema' must be a plain identifier" in error
               for error in errors)


def test_connector_rejects_non_select_queries():
    connector = get_source_connector("postgres")
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "query": "INSERT INTO employees VALUES (1)"})
    assert any("must be a SELECT statement" in error for error in errors)


def test_connector_rejects_select_star():
    connector = get_source_connector("postgres")
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "query": "SELECT * FROM employees"})
    assert any("'SELECT *' is not allowed" in error for error in errors)


def test_connector_rejects_multiple_statements():
    connector = get_source_connector("postgres")
    errors = connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "query": "SELECT id FROM employees; DROP TABLE employees"})
    assert any("ONE single SELECT statement" in error for error in errors)


def test_connector_accepts_table_and_query_configurations():
    connector = get_source_connector("postgres")
    assert connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr",
         "table": "employees"}) == []
    assert connector.validate_config(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "query": "SELECT id, nom FROM employees"}) == []


def test_normalize_config_expands_the_dsn_and_defaults_the_schema():
    connector = get_source_connector("postgres")
    normalized = connector.normalize_config(
        {"name": "pg", "type": "postgres", "dsn": "${POSTGRES_SOURCE_DSN}",
         "table": "employees"},
        expand=lambda value, context: value.replace(
            "${POSTGRES_SOURCE_DSN}", DSN))
    assert normalized["dsn"] == DSN
    assert normalized["schema"] == "public"     # documented default schema


def test_normalize_config_keeps_a_configured_schema():
    connector = get_source_connector("postgres")
    normalized = connector.normalize_config(
        {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr",
         "table": "employees"})
    assert normalized["schema"] == "hr"


def test_missing_dsn_environment_variable_is_a_configuration_error():
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "pg", "type": "postgres",
                                        "dsn": "${SMARTETL_MISSING_VAR}",
                                        "table": "t"}],
                           "target": {"type": "postgres", "dsn": "d",
                                      "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="SMARTETL_MISSING_VAR"):
        etl.validate_config(config, "config.yaml")


def test_unknown_options_are_rejected_by_validate_config():
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "pg", "type": "postgres",
                                        "dsn": DSN, "table": "t",
                                        "user": "admin"}],
                           "target": {"type": "postgres", "dsn": "d",
                                      "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="unknown option 'user'"):
        etl.validate_config(config, "config.yaml")


# --------------------------------------------------------------------------- #
# Offline behaviour: report, never raise, never leak credentials
# --------------------------------------------------------------------------- #


def test_metadata_reports_an_offline_database_without_raising():
    connector = get_source_connector("postgres")
    source = connector.normalize_config(
        {"name": "pg", "type": "postgres",
         "dsn": "postgresql+psycopg2://u:p@127.0.0.1:1/db",
         "schema": "hr", "table": "employees"})
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert metadata.error
    # Whatever the driver echoes back, no credential may appear as-is.
    assert ":p@" not in (metadata.error or "")
    assert "s3cret" not in (metadata.error or "")


def test_test_connection_is_offline_without_a_server():
    connector = get_source_connector("postgres")
    result = connector.test_connection(
        {"name": "pg", "type": "postgres",
         "dsn": "postgresql+psycopg2://u:p@127.0.0.1:1/db"})
    assert result["available"] is False
    assert result["error"]


def test_extract_failure_masks_the_dsn():
    connector = get_source_connector("postgres")
    source = {"name": "pg", "type": "postgres",
              "dsn": "postgresql+psycopg2://etl_user:s3cret@127.0.0.1:1/db",
              "schema": "public", "table": "employees"}
    with pytest.raises(ExtractError) as excinfo:
        connector.extract(source)
    message = str(excinfo.value)
    assert "s3cret" not in message
    assert ":p@" not in message
    assert "Original error" in message           # cause kept, credential gone


# --------------------------------------------------------------------------- #
# Extraction dispatch and resource cleanup (mocked engine)
# --------------------------------------------------------------------------- #


def test_table_extraction_uses_reflection_and_disposes_the_engine(
        monkeypatch):
    engines: list[_FakeEngine] = []

    def fake_create_engine(dsn: str) -> _FakeEngine:
        engine = _FakeEngine(dsn)
        engines.append(engine)
        return engine

    captured: dict = {}

    def fake_read_sql_query(query, connection, *args, **kwargs):
        captured["statement"] = str(query)
        return pd.DataFrame({"id": [1, 2], "nom": ["Ali", "Sarah"]})

    monkeypatch.setattr(pg_module, "create_engine", fake_create_engine)
    monkeypatch.setattr(pg_module.pd, "read_sql_query", fake_read_sql_query)
    monkeypatch.setattr(pg_module, "Table",
                        lambda table, metadata, schema=None,
                        autoload_with=None: table)
    # The real select() needs a real Table object; the fake reflection returns
    # the plain name, so the select builder is neutralized as well (the query
    # object is never executed - read_sql_query is faked above).
    monkeypatch.setattr(pg_module, "sa_select", lambda target: target)

    connector = get_source_connector("postgres")
    result = connector.extract(
        {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr",
         "table": "employees"})
    assert result.record_count == 2
    assert result.source_type == "postgres"
    assert engines[0].disposed is True
    assert "employees" in captured["statement"]


def test_query_extraction_runs_the_select_and_disposes_the_engine(
        monkeypatch):
    engines: list[_FakeEngine] = []
    monkeypatch.setattr(
        pg_module, "create_engine",
        lambda dsn: engines.append(_FakeEngine(dsn)) or engines[-1])
    monkeypatch.setattr(
        pg_module.pd, "read_sql_query",
        lambda *args, **kwargs: pd.DataFrame({"id": [1]}))

    connector = get_source_connector("postgres")
    result = connector.extract(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "query": "SELECT id FROM employees"})
    assert result.record_count == 1
    assert engines[-1].disposed is True


def test_failed_extraction_still_disposes_the_engine(monkeypatch):
    engines: list[_FakeEngine] = []
    monkeypatch.setattr(
        pg_module, "create_engine",
        lambda dsn: engines.append(_FakeEngine(dsn)) or engines[-1])

    def failing_read(*args, **kwargs):
        raise SQLAlchemyError("connection lost")

    monkeypatch.setattr(pg_module.pd, "read_sql_query", failing_read)
    connector = get_source_connector("postgres")
    with pytest.raises(ExtractError):
        connector.extract(
            {"name": "pg", "type": "postgres", "dsn": DSN, "table": "t"})
    assert engines[-1].disposed is True


def test_query_mode_missing_table_error_hints_the_qualified_name(monkeypatch):
    """SQLSTATE 42P01 in query mode explains the schema-qualified fix.

    Query mode runs the SELECT verbatim: unqualified table names are
    resolved by the server search_path and the configured 'schema' applies
    to table mode only - the error must tell the user how to fix the query.
    """
    engines: list[_FakeEngine] = []
    monkeypatch.setattr(
        pg_module, "create_engine",
        lambda dsn: engines.append(_FakeEngine(dsn)) or engines[-1])

    class _UndefinedTable(SQLAlchemyError):
        pgcode = "42P01"

    def failing_read(*args, **kwargs):
        raise _UndefinedTable('relation "employees" does not exist')

    monkeypatch.setattr(pg_module.pd, "read_sql_query", failing_read)
    connector = get_source_connector("postgres")
    with pytest.raises(ExtractError, match="qualified name"):
        connector.extract(
            {"name": "pg", "type": "postgres", "dsn": DSN,
             "query": "SELECT id FROM employees"})
    assert engines[-1].disposed is True


def test_query_mode_other_errors_do_not_get_the_qualification_hint(monkeypatch):
    """Only missing-relation failures carry the qualification hint."""
    engines: list[_FakeEngine] = []
    monkeypatch.setattr(
        pg_module, "create_engine",
        lambda dsn: engines.append(_FakeEngine(dsn)) or engines[-1])

    def failing_read(*args, **kwargs):
        raise SQLAlchemyError("connection lost")

    monkeypatch.setattr(pg_module.pd, "read_sql_query", failing_read)
    connector = get_source_connector("postgres")
    with pytest.raises(ExtractError) as excinfo:
        connector.extract(
            {"name": "pg", "type": "postgres", "dsn": DSN,
             "query": "SELECT id FROM employees"})
    assert "qualified name" not in str(excinfo.value)
    assert engines[-1].disposed is True


def test_missing_table_extraction_is_a_clear_extract_error(monkeypatch):
    """A missing table fails inside reflection: reported, engine disposed."""
    engines: list[_FakeEngine] = []
    monkeypatch.setattr(
        pg_module, "create_engine",
        lambda dsn: engines.append(_FakeEngine(dsn)) or engines[-1])

    def failing_table(table, metadata, schema=None, autoload_with=None):
        raise SQLAlchemyError(f"relation {table} does not exist")

    monkeypatch.setattr(pg_module, "Table", failing_table)
    connector = get_source_connector("postgres")
    with pytest.raises(ExtractError, match="hr\\.t|does not exist|PostgreSQL"):
        connector.extract(
            {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr",
             "table": "t"})
    assert engines[-1].disposed is True


# --------------------------------------------------------------------------- #
# Explorer contract
# --------------------------------------------------------------------------- #


def test_explorer_resource_expands_the_dsn():
    connector = get_source_connector("postgres")
    source = {"name": "pg", "type": "postgres", "raw_dsn": "${PG_DSN}"}
    assert connector.explorer_resource(
        source, expand=lambda value, context: value.replace("${PG_DSN}", DSN)
    ) == DSN
    # Missing variable -> None (the interface shows the hint, not an error).
    assert connector.explorer_resource(
        source, expand=lambda value, context: (_ for _ in ()).throw(
            etl.ConfigError("missing"))) is None


def test_explorer_etl_tables_for_table_and_query_modes():
    connector = get_source_connector("postgres")
    assert connector.explorer_etl_tables(
        {"table": "employees"}) == ["employees"]
    assert connector.explorer_etl_tables(
        {"query": "SELECT a.id FROM hr.a JOIN b ON a.id = b.id"}) == \
        ["a", "b"]


def test_metadata_of_an_available_mocked_database_lists_schemas_and_tables(
        monkeypatch):
    connector = get_source_connector("postgres")

    def fake_inspect_schemas(dsn: str) -> dict:
        return {"schemas": [{"name": "hr", "tables": ["employees", "jobs"]},
                            {"name": "public", "tables": ["notes"]}],
                "connected": True, "error": None}

    def fake_describe(dsn: str, table: str, schema: str | None = None) -> dict:
        assert schema == "hr"
        return {"columns": [{"name": "id", "type": "INTEGER",
                             "nullable": False},
                            {"name": "nom", "type": "VARCHAR(150)",
                             "nullable": True}],
                "record_count": 42, "found": True, "error": None}

    monkeypatch.setattr(pg_module, "inspect_database_schemas",
                        fake_inspect_schemas)
    monkeypatch.setattr(pg_module, "describe_database_table", fake_describe)

    metadata = connector.get_metadata(
        {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr",
         "table": "employees"})
    assert metadata.available is True
    assert metadata.extra["schemas"] == ["hr", "public"]
    assert metadata.extra["tables"] == ["employees", "jobs"]
    assert metadata.columns == ["id", "nom"]
    assert metadata.record_count == 42
    # Nullability is reported column by column:
    nullability = {column["name"]: column["nullable"]
                   for column in metadata.extra["column_details"]}
    assert nullability == {"id": False, "nom": True}


def test_metadata_reports_a_missing_configured_table(monkeypatch):
    connector = get_source_connector("postgres")
    monkeypatch.setattr(
        pg_module, "inspect_database_schemas",
        lambda dsn: {"schemas": [{"name": "public", "tables": []}],
                     "connected": True, "error": None})
    monkeypatch.setattr(
        pg_module, "describe_database_table",
        lambda dsn, table, schema=None: {"columns": [], "record_count": None,
                                         "found": False, "error": None})
    metadata = connector.get_metadata(
        {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "public",
         "table": "ghost"})
    assert metadata.available is False
    assert "does not exist" in metadata.error


def test_query_mode_metadata_does_not_run_the_query(monkeypatch):
    connector = get_source_connector("postgres")
    calls: list[str] = []
    monkeypatch.setattr(
        pg_module, "inspect_database_schemas",
        lambda dsn: calls.append("schemas") or
        {"schemas": [{"name": "public", "tables": ["t"]}],
         "connected": True, "error": None})
    metadata = connector.get_metadata(
        {"name": "pg", "type": "postgres", "dsn": DSN,
         "query": "SELECT id FROM big_table"})
    assert metadata.available is True
    assert metadata.columns is None           # no full-table read for metadata
    assert metadata.extra["query"] == "SELECT id FROM big_table"
    assert calls == ["schemas"]


def test_describe_for_display_and_cli_lines_never_expose_the_password():
    connector = get_source_connector("postgres")
    source = {"name": "pg", "type": "postgres", "dsn": DSN, "schema": "hr",
              "table": "employees"}
    display = connector.describe_for_display(source)
    assert display["raw_dsn"] == DSN          # raw placeholder is the YAML's
    assert "schema" in display
    lines = connector.cli_lines(source, mask_dsn=etl.mask_dsn)
    joined = "\n".join(lines)
    assert "s3cret" not in joined
    assert "etl_user:***@localhost:5432/hr_db" in joined
    assert "hr.employees" in joined
