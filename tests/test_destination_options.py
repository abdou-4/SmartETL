"""Phase 3.3.1 regression tests: unknown destination options are rejected.

Like the sources since Phase 3.1, a destination now rejects EVERY option
its registered connector does not declare (``required_options`` /
``optional_options``) - a typo such as ``schmea: analytics`` is a
configuration error, never a silently ignored key. Valid connector-
specific options keep working for all four destination types.

The tests call ``etl.validate_config`` only: nothing is loaded anywhere.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402

CSV_SOURCE = {"name": "clients", "type": "csv", "path": "clients.csv"}


def _config(target: dict) -> dict:
    return {"pipeline": {"name": "target_options_check",
                         "sources": [CSV_SOURCE],
                         "transforms": [],
                         "target": target}}


def _write_and_validate(tmp_path, target: dict):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.safe_dump(_config(target)),
                           encoding="utf-8")
    return etl.validate_config(etl.load_config(config_file), config_file)


# --------------------------------------------------------------------------- #
# Unknown options are rejected for ALL four destination types
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("target,unknown_key", [
    # PostgreSQL: a misspelled schema key must not be silently ignored.
    ({"type": "postgres", "dsn": "${POSTGRES_DSN}", "table": "dim_clients",
      "schmea": "analytics"}, "schmea"),
    ({"type": "postgres", "dsn": "${POSTGRES_DSN}", "table": "dim_clients",
      "storage": "ssd"}, "storage"),
    # SQLite:
    ({"type": "sqlite", "path": "out/warehouse.db", "table": "customers",
      "schmea": "main"}, "schmea"),
    ({"type": "sqlite", "path": "out/warehouse.db", "table": "customers",
      "engine": "sqlite"}, "engine"),
    # DuckDB:
    ({"type": "duckdb", "path": "out/warehouse.duckdb",
      "table": "customers", "schmea": "analytics"}, "schmea"),
    ({"type": "duckdb", "path": "out/warehouse.duckdb",
      "table": "customers", "memory_limit": "4gb"}, "memory_limit"),
    # Parquet:
    ({"type": "parquet", "path": "out/customers.parquet",
      "table": "customers"}, "table"),
    ({"type": "parquet", "path": "out/customers.parquet",
      "complevel": 9}, "complevel"),
])
def test_unknown_target_option_is_rejected(tmp_path, target, unknown_key):
    with pytest.raises(etl.ConfigError,
                       match=f"unknown option '{unknown_key}'"):
        _write_and_validate(tmp_path, target)


# --------------------------------------------------------------------------- #
# Valid connector-specific options keep working
# --------------------------------------------------------------------------- #


def test_postgres_specific_options_stay_valid(tmp_path, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN",
                       "postgresql+psycopg2://u:p@localhost/db")
    normalized = _write_and_validate(tmp_path, {
        "type": "postgres", "dsn": "${POSTGRES_DSN}",
        "table": "dim_clients", "schema": "analytics",
        "mode": "refresh", "create_schema": True,
        "allow_empty_refresh": False,
        "column_mapping": {"id": "client_id"}})
    target = normalized["pipeline"]["target"]
    assert target["schema"] == "analytics"
    assert target["create_schema"] is True
    assert target["allow_empty_refresh"] is False
    assert target["column_mapping"] == {"id": "client_id"}


def test_sqlite_specific_options_stay_valid(tmp_path):
    normalized = _write_and_validate(tmp_path, {
        "type": "sqlite", "path": "out/warehouse.db", "table": "customers",
        "mode": "append", "create_if_missing": True,
        "allow_empty_refresh": True,
        "column_mapping": {"nom": "name"}})
    target = normalized["pipeline"]["target"]
    assert target["create_if_missing"] is True
    assert target["allow_empty_refresh"] is True
    assert target["column_mapping"] == {"nom": "name"}


def test_duckdb_specific_options_stay_valid(tmp_path):
    normalized = _write_and_validate(tmp_path, {
        "type": "duckdb", "path": "out/warehouse.duckdb",
        "schema": "analytics", "table": "customers",
        "mode": "refresh", "create_if_missing": True,
        "allow_empty_refresh": False})
    target = normalized["pipeline"]["target"]
    assert target["schema"] == "analytics"
    assert target["create_if_missing"] is True
    assert target["allow_empty_refresh"] is False


def test_parquet_specific_options_stay_valid(tmp_path):
    normalized = _write_and_validate(tmp_path, {
        "type": "parquet", "path": "out/customers.parquet",
        "mode": "overwrite"})
    assert normalized["pipeline"]["target"]["mode"] == "overwrite"


def test_column_mapping_is_not_a_valid_duckdb_option(tmp_path):
    """The native DuckDB loader has no column mapping (SQLite does):
    declaring it there would silently promise something it does not do."""
    with pytest.raises(etl.ConfigError,
                       match="unknown option 'column_mapping'"):
        _write_and_validate(tmp_path, {
            "type": "duckdb", "path": "out/warehouse.duckdb",
            "table": "customers", "column_mapping": {"id": "client_id"}})
