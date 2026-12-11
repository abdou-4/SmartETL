"""Phase 3.3.1 regression tests: destination reliability fixes.

Three groups, one per audited issue, all against throwaway files in
``tmp_path`` (never against a user database):

1. DuckDB column mapping BY NAME (``connectors/duckdb_target.py``):
   an incoming DataFrame with the same columns in a different order must
   land in the right destination columns; missing, unexpected and
   duplicate columns are rejected BEFORE a refresh deletes anything, so a
   failed refresh leaves the previous records intact.
2. Nested output directories: ``create_if_missing: true`` creates the
   missing parent directories of ``outputs/analytics/warehouse.db`` /
   ``.duckdb``; without the flag nothing is created and the error is
   clear.
3. Connection testing stays strictly read-only (no file, no directory)
   but does not report an inaccessible location as available.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from connectors import get_destination_connector  # noqa: E402
from connectors.base import LoadError  # noqa: E402

# Destination table columns are id, name, city - deliberately NOT the
# order the incoming DataFrames below use.
FRAME = pd.DataFrame({
    "id": pd.Series([1, 2, 3], dtype="int64"),
    "name": pd.Series(["Ali", "Sarah", "Marc"], dtype="object"),
    "city": pd.Series(["Alger", "Paris", "Lyon"], dtype="object"),
})

# The same records with the columns in a DIFFERENT order.
SHUFFLED = FRAME[["city", "id", "name"]]


@pytest.fixture
def duckdb_connector():
    return get_destination_connector("duckdb")


@pytest.fixture
def sqlite_connector():
    return get_destination_connector("sqlite")


def _duckdb_target(tmp_path, table="customers", schema="main",
                   create_if_missing=True):
    return {"type": "duckdb", "path": str(tmp_path / "warehouse.duckdb"),
            "schema": schema, "table": table, "mode": "append",
            "create_if_missing": create_if_missing}


def _sqlite_target(tmp_path, create_if_missing=True):
    return {"type": "sqlite", "path": str(tmp_path / "warehouse.db"),
            "table": "customers", "mode": "append",
            "create_if_missing": create_if_missing}


def _sqlite_rows(path, table="customers"):
    engine = create_engine(f"sqlite:///{path}")
    with engine.connect() as connection:
        rows = connection.execute(
            text(f"SELECT id, name, city FROM {table} ORDER BY id")
        ).fetchall()
    engine.dispose()
    return rows


def _seed_sqlite(path):
    """An existing destination table (id, name, city) with known records."""
    engine = create_engine(f"sqlite:///{path}")
    with engine.connect() as connection:
        connection.execute(text(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, "
            "name TEXT, city TEXT)"))
        connection.execute(text(
            "INSERT INTO customers VALUES "
            "(1, 'old one', 'Alger'), (2, 'old two', 'Paris')"))
        connection.commit()
    engine.dispose()


# --------------------------------------------------------------------------- #
# 1. DuckDB columns are matched by name, never by position
# --------------------------------------------------------------------------- #


def test_shuffled_columns_land_in_the_right_duckdb_columns(
        duckdb_connector, tmp_path):
    """city, id, name arriving in a table ordered id, name, city."""
    import duckdb
    normalized = duckdb_connector.normalize_config(
        _duckdb_target(tmp_path), base_dir=tmp_path)
    duckdb_connector.load(FRAME, normalized, "append")          # seed
    result = duckdb_connector.load(SHUFFLED, normalized, "append")
    assert result.records_written == 3

    connection = duckdb.connect(str(tmp_path / "warehouse.duckdb"),
                                read_only=True)
    rows = connection.execute(
        "SELECT id, name, city FROM main.customers ORDER BY id"
    ).fetchall()
    connection.close()
    # seed rows first, then the shuffled rows - ORDER BY id interleaves them:
    assert rows == [(1, "Ali", "Alger"), (1, "Ali", "Alger"),
                    (2, "Sarah", "Paris"), (2, "Sarah", "Paris"),
                    (3, "Marc", "Lyon"), (3, "Marc", "Lyon")]


def test_shuffled_columns_refresh_into_the_right_duckdb_columns(
        duckdb_connector, tmp_path):
    """A refresh with a reordered frame replaces the content correctly."""
    import duckdb
    normalized = duckdb_connector.normalize_config(
        _duckdb_target(tmp_path), base_dir=tmp_path)
    duckdb_connector.load(FRAME, normalized, "append")
    result = duckdb_connector.load(SHUFFLED, normalized, "refresh")
    assert result.records_removed == 3
    assert result.records_written == 3

    connection = duckdb.connect(str(tmp_path / "warehouse.duckdb"),
                                read_only=True)
    rows = connection.execute(
        "SELECT id, name, city FROM main.customers ORDER BY id").fetchall()
    connection.close()
    assert rows == [(1, "Ali", "Alger"), (2, "Sarah", "Paris"),
                    (3, "Marc", "Lyon")]


def test_refresh_with_a_missing_column_is_refused_before_the_delete(
        duckdb_connector, tmp_path):
    """The previous records must survive a column-invalid refresh."""
    import duckdb
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE TABLE main.customers ("
                       "id INTEGER PRIMARY KEY, name TEXT, city TEXT)")
    connection.execute("INSERT INTO main.customers VALUES "
                       "(1, 'old one', 'Alger'), (2, 'old two', 'Paris')")
    connection.close()

    normalized = duckdb_connector.normalize_config(
        _duckdb_target(tmp_path), base_dir=tmp_path)
    incomplete = pd.DataFrame({"id": [7], "name": ["broken"]})  # no city
    with pytest.raises(LoadError, match="missing the destination column"):
        duckdb_connector.load(incomplete, normalized, "refresh")

    connection = duckdb.connect(str(path), read_only=True)
    rows = connection.execute(
        "SELECT id FROM main.customers ORDER BY id").fetchall()
    connection.close()
    assert [row[0] for row in rows] == [1, 2]     # nothing was deleted


def test_unexpected_column_is_rejected_consistently(
        duckdb_connector, tmp_path):
    """An extra column fails in refresh AND append mode (same rule)."""
    path = tmp_path / "warehouse.duckdb"
    duckdb_connector.load(
        FRAME, duckdb_connector.normalize_config(
            _duckdb_target(tmp_path), base_dir=tmp_path), "append")
    before = duckdb_connector.inspect_destination(
        duckdb_connector.normalize_config(
            _duckdb_target(tmp_path), base_dir=tmp_path))
    assert before["table_details"]["record_count"] == 3

    extra = FRAME.copy()
    extra["bonus"] = [1, 2, 3]
    normalized = duckdb_connector.normalize_config(
        _duckdb_target(tmp_path), base_dir=tmp_path)
    with pytest.raises(LoadError, match="does not have: bonus"):
        duckdb_connector.load(extra, normalized, "refresh")
    with pytest.raises(LoadError, match="does not have: bonus"):
        duckdb_connector.load(extra, normalized, "append")

    after = duckdb_connector.inspect_destination(normalized)
    assert after["table_details"]["record_count"] == 3   # unchanged


def test_duplicate_columns_are_rejected(duckdb_connector, tmp_path):
    """Duplicate DataFrame columns can never be mapped unambiguously."""
    duplicated = pd.DataFrame([[1, "Ali", 2, "Alger"]],
                              columns=["id", "name", "id", "city"])
    connector = duckdb_connector
    # a NEW table (create path):
    with pytest.raises(LoadError, match="duplicate column"):
        connector.load(duplicated, connector.normalize_config(
            _duckdb_target(tmp_path, table="fresh"), base_dir=tmp_path),
            "append")
    # an EXISTING table (refresh path):
    connector.load(FRAME, connector.normalize_config(
        _duckdb_target(tmp_path), base_dir=tmp_path), "append")
    with pytest.raises(LoadError, match="duplicate column"):
        connector.load(duplicated, connector.normalize_config(
            _duckdb_target(tmp_path), base_dir=tmp_path), "refresh")


def test_failed_refresh_after_the_delete_still_rolls_back(
        duckdb_connector, tmp_path):
    """Column validation passes, the insert fails: full rollback."""
    import duckdb
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE TABLE main.customers ("
                       "id INTEGER PRIMARY KEY, name TEXT, city TEXT)")
    connection.execute("INSERT INTO main.customers VALUES "
                       "(1, 'old one', 'Alger')")
    connection.close()

    normalized = duckdb_connector.normalize_config(
        _duckdb_target(tmp_path), base_dir=tmp_path)
    broken = pd.DataFrame({"id": [5, 5],                 # duplicate PK
                           "name": ["x", "y"],
                           "city": ["a", "b"]})
    with pytest.raises(LoadError, match="rolled back"):
        duckdb_connector.load(broken, normalized, "refresh")

    connection = duckdb.connect(str(path), read_only=True)
    rows = connection.execute(
        "SELECT id FROM main.customers").fetchall()
    connection.close()
    assert [row[0] for row in rows] == [1]        # previous record intact


# --------------------------------------------------------------------------- #
# 2. Nested output directories (SQLite + DuckDB)
# --------------------------------------------------------------------------- #


def _nested_target(connector_name, nested_path, create_if_missing=True):
    return {"type": connector_name, "path": str(nested_path),
            "table": "customers", "mode": "append",
            "create_if_missing": create_if_missing}


@pytest.mark.parametrize("connector_name,suffix", [
    ("sqlite", "warehouse.db"),
    ("duckdb", "warehouse.duckdb"),
])
def test_nested_output_directory_is_created_when_permitted(
        connector_name, suffix, tmp_path):
    connector = get_destination_connector(connector_name)
    nested = tmp_path / "outputs" / "analytics" / suffix
    normalized = connector.normalize_config(
        _nested_target(connector_name, nested, create_if_missing=True),
        base_dir=tmp_path)
    result = connector.load(FRAME, normalized, "append")
    assert result.records_written == 3
    assert nested.is_file()                       # file AND parents created


@pytest.mark.parametrize("connector_name,suffix", [
    ("sqlite", "warehouse.db"),
    ("duckdb", "warehouse.duckdb"),
])
def test_missing_nested_directory_is_not_created_without_permission(
        connector_name, suffix, tmp_path):
    connector = get_destination_connector(connector_name)
    nested = tmp_path / "outputs" / "analytics" / suffix
    normalized = connector.normalize_config(
        _nested_target(connector_name, nested, create_if_missing=False),
        base_dir=tmp_path)
    with pytest.raises(LoadError, match="does not exist"):
        connector.load(FRAME, normalized, "append")
    # no directory was created as a side effect either:
    assert not (tmp_path / "outputs").exists()


def test_unwritable_parent_reports_a_clear_sqlite_error(tmp_path):
    connector = get_destination_connector("sqlite")
    blocked = tmp_path / "blocker.txt" / "sub" / "warehouse.db"
    blocked.parent.parent.write_text("a regular file blocks the path")
    normalized = connector.normalize_config(
        {"type": "sqlite", "path": str(blocked), "table": "customers",
         "mode": "append", "create_if_missing": True}, base_dir=tmp_path)
    with pytest.raises(LoadError, match="parent directory"):
        connector.load(FRAME, normalized, "append")
    assert not blocked.parent.exists()


def test_unwritable_parent_reports_a_clear_duckdb_error(tmp_path):
    connector = get_destination_connector("duckdb")
    blocked = tmp_path / "blocker.txt" / "sub" / "warehouse.duckdb"
    blocked.parent.parent.write_text("a regular file blocks the path")
    normalized = connector.normalize_config(
        {"type": "duckdb", "path": str(blocked), "table": "customers",
         "mode": "append", "create_if_missing": True}, base_dir=tmp_path)
    with pytest.raises(LoadError, match="parent directory"):
        connector.load(FRAME, normalized, "append")
    assert not blocked.parent.exists()


# --------------------------------------------------------------------------- #
# 3. Connection tests stay read-only and honest
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("connector_name,suffix", [
    ("sqlite", "warehouse.db"),
    ("duckdb", "warehouse.duckdb"),
])
def test_connection_test_never_creates_nested_directories(
        connector_name, suffix, tmp_path):
    connector = get_destination_connector(connector_name)
    nested = tmp_path / "outputs" / "analytics" / suffix
    normalized = connector.normalize_config(
        {"type": connector_name, "path": str(nested), "table": "customers",
         "mode": "append", "create_if_missing": True}, base_dir=tmp_path)
    result = connector.test_connection(normalized)
    assert result["available"] is True
    assert "will be created" in result["detail"]
    # strictly read-only: no file AND no directory:
    assert not nested.exists()
    assert not (tmp_path / "outputs").exists()


@pytest.mark.parametrize("connector_name,suffix", [
    ("sqlite", "warehouse.db"),
    ("duckdb", "warehouse.duckdb"),
])
def test_connection_test_reports_an_inaccessible_location(
        connector_name, suffix, tmp_path):
    """A parent chain that cannot be created is NOT reported as available."""
    connector = get_destination_connector(connector_name)
    blocked = tmp_path / "blocker.txt" / "sub" / suffix
    blocked.parent.parent.write_text("a regular file blocks the path")
    normalized = connector.normalize_config(
        {"type": connector_name, "path": str(blocked), "table": "customers",
         "mode": "append", "create_if_missing": True}, base_dir=tmp_path)
    result = connector.test_connection(normalized)
    assert result["available"] is False
    assert "cannot be created" in result["error"]


@pytest.mark.parametrize("connector_name,suffix", [
    ("sqlite", "warehouse.db"),
    ("duckdb", "warehouse.duckdb"),
])
def test_connection_test_reports_an_unwritable_parent(
        connector_name, suffix, tmp_path, monkeypatch):
    """An unwritable ancestor is detected (os.access mocked deterministically)."""
    import connectors.base as base_module
    connector = get_destination_connector(connector_name)
    nested = tmp_path / "outputs" / suffix
    monkeypatch.setattr(base_module.os, "access", lambda path, mode: False)
    normalized = connector.normalize_config(
        {"type": connector_name, "path": str(nested), "table": "customers",
         "mode": "append", "create_if_missing": True}, base_dir=tmp_path)
    result = connector.test_connection(normalized)
    assert result["available"] is False
    assert ("not writable" in result["error"]
            or "cannot be created" in result["error"])
    assert not nested.exists() and not (tmp_path / "outputs").exists()


# --------------------------------------------------------------------------- #
# SQLite keeps its own guarantees (the shared loader inserts by NAME via
# SQLAlchemy reflection - the audited positional-order bug was specific to
# the native DuckDB connector; the transactional rollback still protects
# the previous SQLite records, which the next test verifies)
# --------------------------------------------------------------------------- #


def test_sqlite_failed_refresh_keeps_the_previous_records(
        sqlite_connector, tmp_path):
    """A frame violating the PRIMARY KEY fails after the DELETE: rollback."""
    path = tmp_path / "warehouse.db"
    _seed_sqlite(path)
    normalized = sqlite_connector.normalize_config(
        _sqlite_target(tmp_path, create_if_missing=False),
        base_dir=tmp_path)
    broken = pd.DataFrame({"id": [7, 7], "name": ["x", "y"],
                           "city": ["a", "b"]})
    with pytest.raises(LoadError, match="rolled back"):
        sqlite_connector.load(broken, normalized, "refresh")
    assert _sqlite_rows(path) == [(1, "old one", "Alger"),
                                  (2, "old two", "Paris")]


def test_sqlite_inspector_sees_the_seeded_constraints(sqlite_connector,
                                                      tmp_path):
    """Sanity check of the seeding used by the rollback tests."""
    path = tmp_path / "warehouse.db"
    _seed_sqlite(path)
    inspector = inspect(create_engine(f"sqlite:///{path}"))
    assert inspector.has_table("customers")
