"""Phase 3.3 tests: the SQLite destination connector.

The tests run the REAL connector against throwaway database files in
tmp_path: file and table creation rules, append, transactional refresh
(with rollback), constraint preservation, previews and validation. No user
database is ever touched.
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
from connectors.sqlite_target import SqliteDestinationConnector  # noqa: E402

FRAME = pd.DataFrame({
    "id": [1, 2, 3],
    "nom": ["Ali", "Sarah", "Marc"],
    "ville": ["Alger", "Paris", "Lyon"],
})

def extended(ids, noms, villes):
    """A frame of the same shape with different rows (for append/refresh)."""
    return pd.DataFrame({"id": ids, "nom": noms, "ville": villes})


@pytest.fixture
def connector():
    return get_destination_connector("sqlite")


def _target(tmp_path, create_if_missing=True, mode="append"):
    return {"type": "sqlite", "path": str(tmp_path / "warehouse.db"),
            "table": "customers", "mode": mode,
            "create_if_missing": create_if_missing}


def _rows_of(path, table="customers"):
    engine = create_engine(f"sqlite:///{path}")
    with engine.connect() as connection:
        rows = connection.execute(
            text(f"SELECT * FROM {table} ORDER BY 1")).fetchall()
    engine.dispose()
    return rows


# --------------------------------------------------------------------------- #
# Validation and normalization
# --------------------------------------------------------------------------- #


def test_connector_declares_append_and_refresh(connector):
    assert connector.type_name == "sqlite"
    assert connector.supported_load_modes == \
        frozenset({"append", "refresh", "upsert"})
    assert connector.default_load_mode == "append"


def test_validate_config_rejects_bad_extensions_and_identifiers(connector):
    errors = connector.validate_config(
        {"path": "outputs/data.parquet", "table": "customers"})
    assert any("extension" in error for error in errors)
    errors = connector.validate_config(
        {"path": "outputs/warehouse.db", "table": "my table"})
    assert any("plain identifier" in error for error in errors)
    errors = connector.validate_config(
        {"path": "outputs/warehouse.db", "table": "customers",
         "mode": "overwrite"})
    assert any("unsupported value 'overwrite'" in error for error in errors)
    assert connector.validate_config(
        {"path": "outputs/warehouse.db", "table": "customers"}) == []


def test_normalize_config_resolves_the_path_against_the_config_directory(
        connector, tmp_path):
    normalized = connector.normalize_config(
        {"path": "outputs/warehouse.db", "table": "customers"},
        base_dir=tmp_path)
    assert normalized["path"] == str(tmp_path / "outputs" / "warehouse.db")
    assert normalized["mode"] == "append"
    assert normalized["create_if_missing"] is False


# --------------------------------------------------------------------------- #
# File and table creation
# --------------------------------------------------------------------------- #


def test_missing_file_is_refused_without_create_if_missing(connector,
                                                           tmp_path):
    with pytest.raises(LoadError, match="create_if_missing"):
        connector.load(FRAME, connector.normalize_config(
            _target(tmp_path, create_if_missing=False), base_dir=tmp_path),
            "append")
    assert not (tmp_path / "warehouse.db").exists()


def test_missing_file_and_table_are_created_when_permitted(connector,
                                                           tmp_path):
    result = connector.load(FRAME, connector.normalize_config(
        _target(tmp_path), base_dir=tmp_path), "append")
    assert result.records_written == 3
    assert result.table == "customers"
    assert (tmp_path / "warehouse.db").is_file()
    assert len(_rows_of(tmp_path / "warehouse.db")) == 3


def test_refresh_into_a_missing_table_creates_it(connector, tmp_path):
    result = connector.load(FRAME, connector.normalize_config(
        _target(tmp_path), base_dir=tmp_path), "refresh")
    assert result.records_written == 3
    assert result.records_removed == 0        # nothing existed to delete
    assert result.committed is True
    assert len(_rows_of(tmp_path / "warehouse.db")) == 3


# --------------------------------------------------------------------------- #
# Append / refresh / rollback / constraints
# --------------------------------------------------------------------------- #


def test_append_never_deletes_existing_records(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    result_one = connector.load(FRAME, normalized, "append")
    result_two = connector.load(extended([4, 5], ["Lea", "Omar"],
                               ["Nice", "Oran"]), normalized,
                               "append")
    assert result_one.records_removed is None      # append never deletes
    assert result_two.records_removed is None
    assert len(_rows_of(tmp_path / "warehouse.db")) == 5


def test_refresh_replaces_the_table_content_in_one_transaction(connector,
                                                               tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "append")
    result = connector.load(extended([10, 11], ["Lea", "Omar"],
                                     ["Nice", "Oran"]),
                                normalized, "refresh")
    assert result.records_removed == 3
    assert result.records_written == 2
    assert result.committed is True
    assert result.details["before"] == 3
    rows = _rows_of(tmp_path / "warehouse.db")
    assert [row[0] for row in rows] == [10, 11]


def test_failed_refresh_rolls_back_and_keeps_the_previous_content(
        connector, tmp_path):
    """A constraint violation mid-transaction must leave the old data in."""
    path = tmp_path / "warehouse.db"
    engine = create_engine(f"sqlite:///{path}")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, nom TEXT, "
            "ville TEXT NOT NULL)"))
        connection.execute(text(
            "INSERT INTO customers VALUES (1, 'old one', 'Alger'),"
            "(2, 'old two', 'Paris')"))
    engine.dispose()

    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    # ville is NOT NULL: a missing value breaks the INSERT after the DELETE.
    broken = pd.DataFrame({"id": [7], "nom": ["broken"]})
    with pytest.raises(LoadError, match="rolled back"):
        connector.load(broken, normalized, "refresh")
    rows = _rows_of(path)
    assert [row[0] for row in rows] == [1, 2]     # previous content intact


def test_refresh_preserves_the_primary_key_of_an_existing_table(connector,
                                                                tmp_path):
    path = tmp_path / "warehouse.db"
    engine = create_engine(f"sqlite:///{path}")
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, nom TEXT, "
            "ville TEXT)"))
    engine.dispose()
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "refresh")
    connector.load(extended([6, 7], ["Lea", "Omar"],
                               ["Nice", "Oran"]), normalized,
                               "refresh")
    inspector = inspect(create_engine(f"sqlite:///{path}"))
    pk = inspector.get_pk_constraint("customers")
    assert (pk.get("constrained_columns") or []) == ["id"]
    assert len(_rows_of(path)) == 2


# --------------------------------------------------------------------------- #
# Inspection and preview
# --------------------------------------------------------------------------- #


def test_inspection_and_preview_of_the_output_file(connector, tmp_path):
    normalized = connector.normalize_config(_target(tmp_path), base_dir=tmp_path)
    connector.load(FRAME, normalized, "append")

    inspection = connector.inspect_destination(normalized)
    assert inspection["available"] is True
    assert inspection["exists"] is True
    assert inspection["size_bytes"] > 0
    assert "customers" in inspection["tables"]
    assert inspection["table_details"]["record_count"] == 3

    preview = connector.preview_destination(normalized, limit=2)
    assert len(preview) == 2
    assert list(preview.columns) == ["id", "nom", "ville"]


def test_preview_returns_none_for_a_missing_file(connector, tmp_path):
    normalized = connector.normalize_config(
        _target(tmp_path, create_if_missing=False), base_dir=tmp_path)
    assert connector.preview_destination(normalized) is None


def test_test_connection_never_creates_the_file(connector, tmp_path):
    result = connector.test_connection(connector.normalize_config(
        _target(tmp_path, create_if_missing=False), base_dir=tmp_path))
    assert result["available"] is False
    assert not (tmp_path / "warehouse.db").exists()

    result = connector.test_connection(connector.normalize_config(
        _target(tmp_path, create_if_missing=True), base_dir=tmp_path))
    assert result["available"] is True
    assert "will be created" in result["detail"]
    assert not (tmp_path / "warehouse.db").exists()   # still not created!


def test_describe_target_is_a_file_database(connector, tmp_path):
    identity = connector.describe_target(
        {"path": str(tmp_path / "warehouse.db"), "table": "customers"})
    assert identity["kind"] == "database"
    assert identity["file"].endswith("warehouse.db")
    assert identity["table"] == "customers"
    assert identity["schema"] is None
