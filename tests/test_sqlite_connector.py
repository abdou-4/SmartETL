"""Contract tests of the SQLite source connector (Phase 3.2).

Covered: table discovery, schema inspection, record preview and extraction
against a real temporary SQLite file, the optional SELECT query mode, and
the safety model: read-only access, no accidental creation of an empty
database, clear errors for missing/invalid database files.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import get_source_connector  # noqa: E402
from connectors.base import ExtractError, SourceMetadata  # noqa: E402
from connectors.sqlite_source import (extract_sqlite,  # noqa: E402
                                      sqlite_read_only_dsn)


@pytest.fixture
def inventory_db(tmp_path: Path) -> Path:
    """A two-table SQLite 'inventory' database (products + suppliers)."""
    path = tmp_path / "inventory.db"
    connection = sqlite3.connect(path)
    try:
        connection.execute(
            "CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT, "
            "stock INTEGER)")
        connection.execute(
            "INSERT INTO products VALUES (1, 'apple', 10), (2, 'pear', 5)")
        connection.execute(
            "CREATE TABLE suppliers (id INTEGER PRIMARY KEY, name TEXT)")
        connection.execute(
            "INSERT INTO suppliers VALUES (1, 'fruitco')")
        connection.commit()
    finally:
        connection.close()
    return path


def _connector_source(path, **options):
    connector = get_source_connector("sqlite")
    source = {"name": "inv", "type": "sqlite", "path": str(path)}
    source.update(options)
    return connector, connector.normalize_config(source)


# --------------------------------------------------------------------------- #
# Extraction
# --------------------------------------------------------------------------- #


def test_table_extraction(inventory_db):
    connector, source = _connector_source(inventory_db, table="products")
    result = connector.extract(source)
    assert result.source_type == "sqlite"
    assert result.record_count == 2
    assert result.frame["name"].tolist() == ["apple", "pear"]
    assert result.frame["stock"].tolist() == [10, 5]   # numbers stay numbers


def test_query_extraction_with_an_explicit_select(inventory_db):
    connector, source = _connector_source(
        inventory_db, query="SELECT name, stock FROM products WHERE stock > 5")
    frame = connector.extract(source).frame
    assert frame["name"].tolist() == ["apple"]


def test_preview_limits_the_records(inventory_db):
    connector, source = _connector_source(inventory_db, table="products")
    assert len(connector.preview(source, limit=1)) == 1


# --------------------------------------------------------------------------- #
# Metadata and discovery
# --------------------------------------------------------------------------- #


def test_metadata_discovers_tables(inventory_db):
    connector, source = _connector_source(inventory_db, table="products")
    metadata = connector.get_metadata(source)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True
    assert metadata.extra["tables"] == ["products", "suppliers"]
    assert metadata.columns == ["id", "name", "stock"]
    assert metadata.record_count == 2
    assert metadata.extra["table"] == "products"


def test_metadata_reports_a_missing_table_without_raising(inventory_db):
    connector, source = _connector_source(inventory_db, table="no_such_table")
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert "does not exist" in metadata.error


def test_table_discovery_works_without_a_configured_table(inventory_db):
    connector, source = _connector_source(inventory_db)
    metadata = connector.get_metadata(source)
    assert metadata.available is True
    assert metadata.extra["tables"] == ["products", "suppliers"]


def test_missing_database_file_is_reported_not_created(tmp_path):
    missing = tmp_path / "does_not_exist.db"
    connector, source = _connector_source(missing, table="products")

    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert "not found" in metadata.error

    with pytest.raises(ExtractError, match="never creates a database file"):
        connector.extract(source)

    # The failure must not have created the file either.
    assert missing.exists() is False


def test_invalid_database_file_is_reported(tmp_path):
    path = tmp_path / "bogus.db"
    path.write_text("this is not a database", encoding="utf-8")
    connector, source = _connector_source(path, table="products")
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert metadata.error


def test_unsupported_extension_is_rejected(tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("id\n1\n", encoding="utf-8")
    with pytest.raises(ExtractError, match="Unsupported SQLite file extension"):
        extract_sqlite(path, table="products")
    connector = get_source_connector("sqlite")
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "data.csv", "table": "t"})
    assert any("unsupported SQLite file extension" in error
               for error in errors)


# --------------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------------- #


def test_connector_requires_a_table_or_a_query():
    connector = get_source_connector("sqlite")
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "a.db"})
    assert any("provide 'table'" in error for error in errors)


def test_connector_rejects_table_and_query_together():
    connector = get_source_connector("sqlite")
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "a.db", "table": "t",
         "query": "SELECT 1"})
    assert any("not both" in error for error in errors)


def test_connector_rejects_non_select_queries():
    connector = get_source_connector("sqlite")
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "a.db",
         "query": "DELETE FROM products"})
    assert any("must be a SELECT statement" in error for error in errors)


def test_connector_rejects_select_star_and_multi_statements():
    connector = get_source_connector("sqlite")
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "a.db",
         "query": "SELECT * FROM products"})
    assert any("'SELECT *' is not allowed" in error for error in errors)
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "a.db",
         "query": "SELECT 1; DROP TABLE products"})
    assert any("ONE single SELECT statement" in error for error in errors)


def test_connector_accepts_a_valid_configuration(inventory_db):
    connector = get_source_connector("sqlite")
    assert connector.validate_config(
        {"name": "s", "type": "sqlite", "path": str(inventory_db),
         "table": "products"}) == []
    assert connector.validate_config(
        {"name": "s", "type": "sqlite", "path": str(inventory_db),
         "query": "SELECT id FROM products"}) == []


def test_connector_rejects_a_non_identifier_table():
    connector = get_source_connector("sqlite")
    errors = connector.validate_config(
        {"name": "s", "type": "sqlite", "path": "a.db",
         "table": "products; DROP TABLE x"})
    assert any("'table' must be a plain table name" in error
               for error in errors)


def test_normalize_config_resolves_the_path(tmp_path):
    connector = get_source_connector("sqlite")
    normalized = connector.normalize_config(
        {"name": "s", "type": "sqlite", "path": "a.db"}, base_dir=tmp_path)
    assert normalized["path"] == str(tmp_path / "a.db")


def test_unknown_options_are_rejected_by_validate_config(tmp_path):
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "s", "type": "sqlite",
                                        "path": "a.db", "table": "t",
                                        "readonly": True}],
                           "target": {"type": "postgres", "dsn": "d",
                                      "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="unknown option 'readonly'"):
        etl.validate_config(config, "config.yaml")


# --------------------------------------------------------------------------- #
# Read-only guarantees
# --------------------------------------------------------------------------- #


def test_read_only_dsn_uses_sqlite_uri_mode(inventory_db):
    dsn = sqlite_read_only_dsn(inventory_db)
    assert dsn.startswith("sqlite:///file:")
    assert "mode=ro" in dsn
    assert "uri=true" in dsn


def test_writes_through_the_read_only_connection_are_impossible(inventory_db):
    """The connector only opens mode=ro engines: writes must fail."""
    engine = create_engine(sqlite_read_only_dsn(inventory_db))
    with pytest.raises(OperationalError, match="readonly"):
        with engine.begin() as connection:
            connection.execute(text("INSERT INTO products VALUES (9, 'x', 0)"))
    engine.dispose()

    # ... and the data is untouched:
    connector, source = _connector_source(inventory_db, table="products")
    assert connector.extract(source).record_count == 2


def test_connector_has_no_write_method():
    """Structural read-only guarantee: the connector exposes no write API."""
    connector = get_source_connector("sqlite")
    for attribute in dir(connector):
        if attribute.startswith("_"):
            continue
        assert attribute not in {"insert", "append", "update", "delete",
                                 "write", "execute", "load", "to_sql",
                                 "create_table", "drop"}


def test_exploration_does_not_modify_the_database(inventory_db):
    connector, source = _connector_source(inventory_db, table="products")
    before = connector.extract(source).frame
    connector.get_metadata(source)
    connector.test_connection(source)
    connector.preview(source)
    after = connector.extract(source).frame
    pd.testing.assert_frame_equal(before, after)


def test_describe_for_display_and_cli_lines(inventory_db):
    connector, source = _connector_source(inventory_db, table="products")
    display = connector.describe_for_display(source)
    assert display["file_name"] == "inventory.db"
    assert display["table"] == "products"
    lines = connector.cli_lines(source, mask_dsn=lambda d: d)
    assert any("inventory.db" in line and "read-only" in line
               for line in lines)
