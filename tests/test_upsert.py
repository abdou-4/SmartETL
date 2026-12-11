"""Phase 3.4 tests: Upsert loading (SQLite and DuckDB).

The tests run the REAL destination connectors against throwaway databases in
tmp_path: new records inserted, existing records updated, unrelated records
retained, the duplicate-key policies, key-column validation, the unique
constraint requirement, transaction rollback and preserved constraints.

The PostgreSQL equivalent runs against the dedicated SMARTETL_TEST_POSTGRES_DSN
database when configured (skipped otherwise - like the Phase 1.6 refresh
integration tests). The user's demonstration database is never touched.
"""

from __future__ import annotations

import os
import sqlite3
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from connectors import get_destination_connector  # noqa: E402
from connectors.base import ConfigError, LoadError  # noqa: E402

FRAME = pd.DataFrame({
    "client_id": pd.Series([1, 2, 3], dtype="int64"),
    "email": pd.Series(["a@x.io", "b@x.io", "c@x.io"], dtype="object"),
    "city": pd.Series(["Paris", "Lyon", "Nice"], dtype="object"),
})
UPDATED = pd.DataFrame({
    "client_id": pd.Series([2, 4], dtype="int64"),
    "email": pd.Series(["b2@x.io", "d@x.io"], dtype="object"),
    "city": pd.Series(["Marseille", "Toulouse"], dtype="object"),
})
# Two records share the key 2: the policy decides which one wins.
DUPLICATED = pd.DataFrame({
    "client_id": pd.Series([2, 2, 5], dtype="int64"),
    "email": pd.Series(["first@x.io", "second@x.io", "e@x.io"], dtype="object"),
    "city": pd.Series(["Rouen", "Metz", "Brest"], dtype="object"),
})


# --------------------------------------------------------------------------- #
# SQLite
# --------------------------------------------------------------------------- #


@pytest.fixture
def sqlite_connector(tmp_path):
    connector = get_destination_connector("sqlite")
    path = tmp_path / "warehouse.db"
    # The table exists BEFORE the upsert with a primary key on client_id -
    # Upsert never creates tables.
    connection = sqlite3.connect(path)
    connection.execute(
        "CREATE TABLE customers (client_id INTEGER PRIMARY KEY, "
        "email TEXT, city TEXT)")
    connection.commit()
    connection.close()
    target = {"type": "sqlite", "path": str(path), "table": "customers",
              "mode": "upsert", "key_columns": ["client_id"],
              "create_if_missing": False}
    return connector, path, target


def test_sqlite_declares_upsert(sqlite_connector):
    connector, _path, _target = sqlite_connector
    assert "upsert" in connector.supported_load_modes


def test_sqlite_upsert_inserts_updates_and_keeps_unrelated(sqlite_connector):
    connector, path, target = sqlite_connector
    result = connector.load(FRAME, dict(target), "upsert")
    assert result.records_written == 3
    assert result.records_inserted == 3
    assert result.records_updated == 0

    result = connector.load(UPDATED, dict(target), "upsert")
    assert result.records_inserted == 1          # key 4 is new
    assert result.records_updated == 1           # key 2 already exists

    connection = sqlite3.connect(path)
    stored = pd.read_sql("SELECT * FROM customers ORDER BY client_id",
                         connection)
    connection.close()
    assert stored["client_id"].tolist() == [1, 2, 3, 4]
    assert stored.loc[stored["client_id"] == 2, "email"].iloc[0] == "b2@x.io"
    assert stored.loc[stored["client_id"] == 1, "email"].iloc[0] == "a@x.io"
    assert stored.loc[stored["client_id"] == 1, "city"].iloc[0] == "Paris"


def test_sqlite_upsert_duplicate_policy_reject(sqlite_connector):
    connector, _path, target = sqlite_connector
    connector.load(FRAME, dict(target), "upsert")
    with pytest.raises(LoadError, match="DUPLICATED key"):
        connector.load(DUPLICATED, dict(target), "upsert")


def test_sqlite_upsert_duplicate_policy_last(sqlite_connector):
    connector, path, target = sqlite_connector
    connector.load(FRAME, dict(target), "upsert")
    last_target = dict(target, duplicate_keys_policy="last")
    result = connector.load(DUPLICATED, last_target, "upsert")
    assert result.records_updated == 1           # key 2 exists already
    assert result.records_inserted == 1          # key 5 is new
    connection = sqlite3.connect(path)
    stored = pd.read_sql(
        "SELECT email FROM customers WHERE client_id = 2", connection)
    connection.close()
    assert stored["email"].iloc[0] == "second@x.io"   # the LAST one wins


def test_sqlite_upsert_requires_key_columns(sqlite_connector):
    connector, _path, target = sqlite_connector
    with pytest.raises(ConfigError, match="key_columns"):
        connector.load(FRAME, {**target, "key_columns": None}, "upsert")
    with pytest.raises(ConfigError, match="key_columns"):
        connector.load(FRAME, {**target, "key_columns": []}, "upsert")


def test_sqlite_upsert_rejects_unknown_key_columns(sqlite_connector):
    connector, _path, target = sqlite_connector
    bad = dict(target, key_columns=["not_a_column"])
    with pytest.raises(LoadError, match="do not match any PRIMARY KEY"):
        connector.load(FRAME, bad, "upsert")


def test_sqlite_upsert_rejects_keys_without_a_unique_constraint(tmp_path):
    connector = get_destination_connector("sqlite")
    path = tmp_path / "warehouse.db"
    connection = sqlite3.connect(path)
    # No primary key / unique constraint on client_id:
    connection.execute(
        "CREATE TABLE customers (client_id INTEGER, email TEXT, city TEXT)")
    connection.commit()
    connection.close()
    target = {"type": "sqlite", "path": str(path), "table": "customers",
              "mode": "upsert", "key_columns": ["client_id"]}
    with pytest.raises(LoadError, match="PRIMARY KEY or UNIQUE"):
        connector.load(FRAME, target, "upsert")


def test_sqlite_upsert_never_creates_a_table(tmp_path):
    connector = get_destination_connector("sqlite")
    target = {"type": "sqlite", "path": str(tmp_path / "missing.db"),
              "table": "customers", "mode": "upsert",
              "key_columns": ["client_id"], "create_if_missing": True}
    with pytest.raises(LoadError, match="never creates a table"):
        connector.load(FRAME, target, "upsert")


def test_sqlite_failed_upsert_rolls_back(sqlite_connector):
    connector, path, target = sqlite_connector
    connector.load(FRAME, dict(target), "upsert")
    # The second batch carries an unexpected column - the whole load (batch
    # 1 already upserted) must roll back.
    batch1 = pd.DataFrame({
        "client_id": pd.Series([10], dtype="int64"),
        "email": pd.Series(["ten@x.io"], dtype="object"),
        "city": pd.Series(["Caen"], dtype="object")})
    batch2 = pd.DataFrame({
        "client_id": pd.Series([11], dtype="int64"),
        "email": pd.Series(["eleven@x.io"], dtype="object"),
        "city": pd.Series(["Nancy"], dtype="object"),
        "surprise": pd.Series(["oops"], dtype="object")})

    def batches():
        yield batch1
        yield batch2

    with pytest.raises(LoadError):
        connector.load_batches(batches(), dict(target), "upsert")
    connection = sqlite3.connect(path)
    stored = pd.read_sql("SELECT client_id FROM customers ORDER BY client_id",
                         connection)
    connection.close()
    assert stored["client_id"].tolist() == [1, 2, 3]   # only the original rows


def test_sqlite_upsert_validation_at_config_time(sqlite_connector):
    connector, _path, _target = sqlite_connector
    errors = connector.validate_config({"mode": "upsert", "path": "x.db",
                                        "table": "customers"})
    assert any("key_columns' is required" in error for error in errors)
    errors = connector.validate_config({"mode": "upsert", "path": "x.db",
                                        "table": "customers",
                                        "key_columns": ["2bad"]})
    assert any("plain identifiers" in error for error in errors)
    errors = connector.validate_config({"mode": "append", "path": "x.db",
                                        "table": "customers",
                                        "key_columns": ["client_id"]})
    assert any("only applies" in error for error in errors)
    errors = connector.validate_config({"mode": "append", "path": "x.db",
                                        "table": "customers",
                                        "duplicate_keys_policy": "first"})
    assert any("duplicate_keys_policy" in error for error in errors)


def test_sqlite_upsert_via_the_engine_end_to_end(tmp_path):
    connector = get_destination_connector("sqlite")
    path = tmp_path / "warehouse.db"
    connection = sqlite3.connect(path)
    connection.execute(
        "CREATE TABLE customers (client_id INTEGER PRIMARY KEY, "
        "email TEXT, city TEXT)")
    connection.commit()
    connection.close()
    body = ("pipeline:\n"
            "  name: 'upsert_engine'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'warehouse.db'\n"
            "    table: 'customers'\n"
            "    mode: 'upsert'\n"
            "    key_columns: ['client_id']\n")
    (tmp_path / "config.yaml").write_text(body, encoding="utf-8")
    pd.DataFrame({
        "client_id": [1, 2],
        "email": ["a@x.io", "b@x.io"],
        "city": ["Paris", "Lyon"],
    }).to_csv(tmp_path / "data.csv", index=False, sep=";")
    summary = etl_run(tmp_path / "config.yaml")
    assert summary["inserted"] == 2
    assert summary["updated"] == 0
    pd.DataFrame({
        "client_id": [2, 3],
        "email": ["b2@x.io", "c@x.io"],
        "city": ["Marseille", "Nice"],
    }).to_csv(tmp_path / "data.csv", index=False, sep=";")
    summary = etl_run(tmp_path / "config.yaml")
    assert summary["inserted"] == 1
    assert summary["updated"] == 1
    connection = sqlite3.connect(path)
    stored = pd.read_sql("SELECT * FROM customers ORDER BY client_id",
                         connection)
    connection.close()
    assert stored["email"].tolist() == ["a@x.io", "b2@x.io", "c@x.io"]
    _ = connector     # the fixture-free engine path covers the connector


def etl_run(config_file):
    import etl
    return etl.run(config_file)


# --------------------------------------------------------------------------- #
# DuckDB (native ON CONFLICT)
# --------------------------------------------------------------------------- #


@pytest.fixture
def duckdb_connector(tmp_path):
    connector = get_destination_connector("duckdb")
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute(
        "CREATE TABLE main.customers (client_id INTEGER PRIMARY KEY, "
        "email VARCHAR, city VARCHAR)")
    connection.close()
    target = {"type": "duckdb", "path": str(path), "table": "customers",
              "schema": "main", "mode": "upsert",
              "key_columns": ["client_id"], "create_if_missing": False}
    return connector, path, target


def test_duckdb_declares_upsert(duckdb_connector):
    connector, _path, _target = duckdb_connector
    assert "upsert" in connector.supported_load_modes


def test_duckdb_upsert_inserts_updates_and_keeps_unrelated(duckdb_connector):
    connector, path, target = duckdb_connector
    result = connector.load(FRAME, dict(target), "upsert")
    assert result.records_inserted == 3
    assert result.records_updated == 0

    result = connector.load(UPDATED, dict(target), "upsert")
    assert result.records_inserted == 1
    assert result.records_updated == 1

    connection = duckdb.connect(str(path), read_only=True)
    stored = connection.execute(
        "SELECT * FROM customers ORDER BY client_id").df()
    connection.close()
    assert stored["client_id"].tolist() == [1, 2, 3, 4]
    assert stored.loc[stored["client_id"] == 2, "email"].iloc[0] == "b2@x.io"
    assert stored.loc[stored["client_id"] == 1, "city"].iloc[0] == "Paris"


def test_duckdb_upsert_duplicate_policy_reject(duckdb_connector):
    connector, _path, target = duckdb_connector
    connector.load(FRAME, dict(target), "upsert")
    with pytest.raises(LoadError, match="DUPLICATED key"):
        connector.load(DUPLICATED, dict(target), "upsert")


def test_duckdb_upsert_duplicate_policy_last(duckdb_connector):
    connector, path, target = duckdb_connector
    connector.load(FRAME, dict(target), "upsert")
    result = connector.load(DUPLICATED, dict(target, duplicate_keys_policy="last"),
                            "upsert")
    assert result.records_updated == 1
    assert result.records_inserted == 1
    connection = duckdb.connect(str(path), read_only=True)
    stored = connection.execute(
        "SELECT email FROM customers WHERE client_id = 2").df()
    connection.close()
    assert stored["email"].iloc[0] == "second@x.io"


def test_duckdb_upsert_requires_a_real_unique_constraint(tmp_path):
    connector = get_destination_connector("duckdb")
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute(
        "CREATE TABLE main.customers (client_id INTEGER, email VARCHAR)")
    connection.close()
    target = {"type": "duckdb", "path": str(path), "table": "customers",
              "schema": "main", "mode": "upsert",
              "key_columns": ["client_id"]}
    with pytest.raises(LoadError, match="PRIMARY KEY or UNIQUE"):
        connector.load(FRAME, target, "upsert")


def test_duckdb_upsert_never_creates_a_table(tmp_path):
    connector = get_destination_connector("duckdb")
    target = {"type": "duckdb", "path": str(tmp_path / "missing.duckdb"),
              "table": "customers", "schema": "main", "mode": "upsert",
              "key_columns": ["client_id"], "create_if_missing": True}
    with pytest.raises(LoadError, match="never creates a table"):
        connector.load(FRAME, target, "upsert")


def test_duckdb_failed_upsert_rolls_back(duckdb_connector):
    connector, path, target = duckdb_connector
    connector.load(FRAME, dict(target), "upsert")
    batch1 = pd.DataFrame({
        "client_id": pd.Series([10], dtype="int64"),
        "email": pd.Series(["ten@x.io"], dtype="object"),
        "city": pd.Series(["Caen"], dtype="object")})
    batch2 = pd.DataFrame({
        "client_id": pd.Series([11], dtype="int64"),
        "email": pd.Series(["eleven@x.io"], dtype="object"),
        "city": pd.Series(["Nancy"], dtype="object"),
        "surprise": pd.Series(["oops"], dtype="object")})

    def batches():
        yield batch1
        yield batch2

    with pytest.raises(LoadError):
        connector.load_batches(batches(), dict(target), "upsert")
    connection = duckdb.connect(str(path), read_only=True)
    stored = connection.execute(
        "SELECT client_id FROM customers ORDER BY client_id").df()
    connection.close()
    assert stored["client_id"].tolist() == [1, 2, 3]


def test_duckdb_upsert_in_batch_mode_end_to_end(tmp_path):
    connector = get_destination_connector("duckdb")
    path = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute(
        "CREATE TABLE main.customers (client_id INTEGER PRIMARY KEY, "
        "email VARCHAR, city VARCHAR)")
    connection.close()
    body = ("pipeline:\n"
            "  name: 'upsert_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'duckdb'\n"
            "    path: 'warehouse.duckdb'\n"
            "    table: 'customers'\n"
            "    schema: 'main'\n"
            "    mode: 'upsert'\n"
            "    key_columns: ['client_id']\n"
            "  execution:\n"
            "    batch:\n"
            "      enabled: true\n"
            "      size: 2\n")
    (tmp_path / "config.yaml").write_text(body, encoding="utf-8")
    pd.DataFrame({
        "client_id": [1, 2, 3, 4],
        "email": ["a@x.io", "b@x.io", "c@x.io", "d@x.io"],
        "city": ["Paris", "Lyon", "Nice", "Nantes"],
    }).to_csv(tmp_path / "data.csv", index=False, sep=";")
    import etl
    summary = etl.run(tmp_path / "config.yaml")
    assert summary["batches"] == 2
    assert summary["inserted"] == 4
    assert summary["updated"] == 0
    pd.DataFrame({
        "client_id": [4, 5],
        "email": ["d2@x.io", "e@x.io"],
        "city": ["Marseille", "Toulouse"],
    }).to_csv(tmp_path / "data.csv", index=False, sep=";")
    summary = etl.run(tmp_path / "config.yaml")
    assert summary["inserted"] == 1
    assert summary["updated"] == 1
    connection = duckdb.connect(str(path), read_only=True)
    stored = connection.execute(
        "SELECT email FROM customers WHERE client_id = 4").df()
    connection.close()
    assert stored["email"].iloc[0] == "d2@x.io"
    _ = connector


# --------------------------------------------------------------------------- #
# Parquet honestly refuses Upsert
# --------------------------------------------------------------------------- #


def test_parquet_refuses_upsert(tmp_path):
    connector = get_destination_connector("parquet")
    errors = connector.validate_config({"path": str(tmp_path / "out.parquet"),
                                        "mode": "upsert"})
    assert any("overwrite" in error for error in errors)
    with pytest.raises(ConfigError):
        connector.load(FRAME, {"type": "parquet",
                               "path": str(tmp_path / "out.parquet"),
                               "mode": "upsert"}, "upsert")


# --------------------------------------------------------------------------- #
# PostgreSQL integration (skipped without a dedicated test database)
# --------------------------------------------------------------------------- #

TEST_DSN = os.environ.get("SMARTETL_TEST_POSTGRES_DSN", "")

PG_SKIP_REASON = ("SMARTETL_TEST_POSTGRES_DSN is not set - PostgreSQL "
                  "integration tests are skipped (SQLite and DuckDB cover "
                  "the upsert logic)")


@pytest.mark.skipif(not TEST_DSN, reason=PG_SKIP_REASON)
def test_postgres_upsert_inserts_updates_and_keeps_unrelated(tmp_path):
    from sqlalchemy import create_engine, text
    from sqlalchemy.exc import OperationalError
    try:
        engine = create_engine(TEST_DSN)
        with engine.connect():
            pass
    except OperationalError as exc:
        pytest.skip(f"the configured PostgreSQL test database is not "
                    f"reachable: {exc}")
    table = "dim_clients_phase34_upsert_test"
    with engine.begin() as connection:
        connection.execute(text(f"DROP TABLE IF EXISTS {table}"))
        connection.execute(text(
            f"CREATE TABLE {table} (client_id INTEGER PRIMARY KEY, "
            f"email TEXT, city TEXT)"))
    engine.dispose()
    try:
        connector = get_destination_connector("postgres")
        target = {"type": "postgres", "dsn": TEST_DSN, "table": table,
                  "mode": "upsert", "key_columns": ["client_id"]}
        result = connector.load(FRAME, dict(target), "upsert")
        assert result.records_inserted == 3
        result = connector.load(UPDATED, dict(target), "upsert")
        assert result.records_inserted == 1
        assert result.records_updated == 1
        engine = create_engine(TEST_DSN)
        stored = pd.read_sql(f"SELECT * FROM {table} ORDER BY client_id",
                             engine)
        engine.dispose()
        assert stored["client_id"].tolist() == [1, 2, 3, 4]
        assert stored.loc[stored["client_id"] == 2, "email"].iloc[0] == \
            "b2@x.io"
    finally:
        engine = create_engine(TEST_DSN)
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS {table}"))
        engine.dispose()
