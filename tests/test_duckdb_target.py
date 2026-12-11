"""Phase 3.3 tests: the DuckDB destination connector.

The tests run the REAL connector (native duckdb API) against throwaway
database files in tmp_path: file/schema/table creation, append, transactional
refresh (with rollback), several schemas and tables in one file, data type
preservation, previews and validation.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from connectors import get_destination_connector  # noqa: E402
from connectors.base import LoadError  # noqa: E402

FRAME = pd.DataFrame({
    "id": pd.Series([1, 2, 3], dtype="int64"),
    "nom": pd.Series(["Ali", "Sarah", "Marc"], dtype="object"),
    "score": pd.Series([1.5, 2.5, 3.5], dtype="float64"),
})

def extended(ids, noms, scores):
    """A frame of the same shape with different rows (for append/refresh)."""
    return pd.DataFrame({"id": pd.Series(ids, dtype="int64"),
                         "nom": pd.Series(noms, dtype="object"),
                         "score": pd.Series(scores, dtype="float64")})


@pytest.fixture
def connector():
    return get_destination_connector("duckdb")


def _target(tmp_path, schema="analytics", table="customers", mode="append",
            create_if_missing=True):
    return {"type": "duckdb", "path": str(tmp_path / "warehouse.duckdb"),
            "schema": schema, "table": table, "mode": mode,
            "create_if_missing": create_if_missing}


def _normalized(connector, tmp_path, **kwargs):
    return connector.normalize_config(_target(tmp_path, **kwargs),
                                      base_dir=tmp_path)


# --------------------------------------------------------------------------- #
# Declaration, validation, identity
# --------------------------------------------------------------------------- #


def test_connector_declares_append_and_refresh(connector):
    assert connector.type_name == "duckdb"
    assert connector.supported_load_modes == \
        frozenset({"append", "refresh", "upsert"})
    assert connector.default_load_mode == "append"


def test_validate_config_rejects_bad_values(connector):
    errors = connector.validate_config(
        {"path": "out/warehouse.db", "table": "customers"})
    assert any("extension" in error for error in errors)   # .db is sqlite!
    errors = connector.validate_config(
        {"path": "out/warehouse.duckdb", "table": "my table"})
    assert any("plain identifier" in error for error in errors)
    errors = connector.validate_config(
        {"path": "out/warehouse.duckdb", "table": "customers",
         "mode": "overwrite"})
    assert any("unsupported value 'overwrite'" in error for error in errors)
    assert connector.validate_config(
        {"path": "out/warehouse.duckdb", "table": "customers"}) == []


def test_describe_target_has_schema_table_and_file(connector, tmp_path):
    identity = connector.describe_target(_target(tmp_path))
    assert identity["kind"] == "database"
    assert identity["schema"] == "analytics"
    assert identity["table"] == "customers"
    assert identity["file"].endswith("warehouse.duckdb")


# --------------------------------------------------------------------------- #
# Creation, append, refresh
# --------------------------------------------------------------------------- #


def test_missing_file_is_refused_without_create_if_missing(connector, tmp_path):
    with pytest.raises(LoadError, match="create_if_missing"):
        connector.load(FRAME, _normalized(connector, tmp_path,
                                          create_if_missing=False), "append")
    assert not (tmp_path / "warehouse.duckdb").exists()


def test_file_schema_and_table_are_created_when_permitted(connector, tmp_path):
    result = connector.load(FRAME, _normalized(connector, tmp_path), "append")
    assert result.records_written == 3
    assert (tmp_path / "warehouse.duckdb").is_file()
    inspection = connector.inspect_destination(_normalized(connector, tmp_path))
    assert "analytics" in inspection["schemas"]
    assert inspection["tables"] == ["customers"]
    assert inspection["table_details"]["record_count"] == 3


def test_append_keeps_existing_records(connector, tmp_path):
    normalized = _normalized(connector, tmp_path)
    connector.load(FRAME, normalized, "append")
    second = connector.load(extended([4, 5], ["Lea", "Omar"],
                                     [4.5, 5.5]), normalized,
                             "append")
    assert second.records_removed is None            # append never deletes
    inspection = connector.inspect_destination(normalized)
    assert inspection["table_details"]["record_count"] == 5


def test_refresh_replaces_only_the_configured_table(connector, tmp_path):
    normalized = _normalized(connector, tmp_path)
    connector.load(FRAME, normalized, "append")
    # A second table in a second schema of the same file:
    other = _normalized(connector, tmp_path, schema="staging", table="orders")
    connector.load(pd.DataFrame({"oid": [11, 12]}), other, "append")

    result = connector.load(extended([10], ["Lea"], [4.5]),
                                normalized, "refresh")
    assert result.records_removed == 3
    assert result.records_written == 1
    assert result.committed is True

    inspection = connector.inspect_destination(normalized)
    assert inspection["table_details"]["record_count"] == 1
    other_inspection = connector.inspect_destination(other)
    assert other_inspection["table_details"]["record_count"] == 2   # untouched


def test_failed_refresh_rolls_back_and_keeps_the_previous_content(connector,
                                                                  tmp_path):
    """A constraint violation AFTER the DELETE must be fully rolled back."""
    import duckdb
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA analytics")
    connection.execute("CREATE TABLE analytics.customers ("
                       "id INTEGER PRIMARY KEY, nom TEXT, "
                       "score DOUBLE NOT NULL)")
    connection.execute("INSERT INTO analytics.customers VALUES "
                       "(1, 'old one', 1.0), (2, 'old two', 2.0)")
    connection.close()

    normalized = _normalized(connector, tmp_path)
    # The columns match the table, but the frame violates the PRIMARY KEY
    # (id 7 twice): the INSERT fails after the DELETE - the transaction
    # must roll back completely. (A frame with MISSING columns is refused
    # even earlier, before the DELETE - see the column-validation tests.)
    broken = pd.DataFrame({"id": [7, 7], "nom": ["broken", "again"],
                           "score": [1.0, 2.0]})
    with pytest.raises(LoadError, match="rolled back"):
        connector.load(broken, normalized, "refresh")

    connection = duckdb.connect(str(path), read_only=True)
    rows = connection.execute(
        "SELECT id FROM analytics.customers ORDER BY id").fetchall()
    connection.close()
    assert [row[0] for row in rows] == [1, 2]        # previous content intact


def test_data_types_are_preserved(connector, tmp_path):
    normalized = _normalized(connector, tmp_path)
    connector.load(FRAME, normalized, "append")
    preview = connector.preview_destination(normalized, limit=10)
    assert preview["id"].dtype == FRAME["id"].dtype
    assert preview["score"].dtype == FRAME["score"].dtype
    assert preview["nom"].tolist() == FRAME["nom"].tolist()


# --------------------------------------------------------------------------- #
# Inspection, preview, connection testing
# --------------------------------------------------------------------------- #


def test_preview_is_limited(connector, tmp_path):
    normalized = _normalized(connector, tmp_path)
    connector.load(FRAME, normalized, "append")
    preview = connector.preview_destination(normalized, limit=2)
    assert len(preview) == 2
    assert preview["id"].tolist() == [1, 2]


def test_preview_of_a_missing_table_returns_none(connector, tmp_path):
    normalized = _normalized(connector, tmp_path, table="ghost")
    assert connector.preview_destination(normalized) is None


def test_test_connection_never_creates_the_file(connector, tmp_path):
    missing = _normalized(connector, tmp_path, create_if_missing=False)
    result = connector.test_connection(missing)
    assert result["available"] is False
    assert not (tmp_path / "warehouse.duckdb").exists()

    permitted = _normalized(connector, tmp_path, create_if_missing=True)
    result = connector.test_connection(permitted)
    assert result["available"] is True
    assert "will be created" in result["detail"]
    assert not (tmp_path / "warehouse.duckdb").exists()   # still not created!
