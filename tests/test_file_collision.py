"""Phase 3.3.1 regression tests: generalized file-collision protection.

``etl.validate_config`` refuses a configuration whose file-backed
destination would overwrite the file of ANY configured file-backed source
(CSV, JSON, Excel, Parquet, SQLite sources vs. SQLite, DuckDB, Parquet
destinations) - before any extraction or loading happens. Paths are
compared fully normalized (relative to the configuration file, ``.``,
``..`` and repeated separators collapsed), so ``outputs/../data.csv`` and
``data.csv`` are the same file.

Two test groups:

- collision tests with paths BOTH connectors accept (same extension, or an
  extension-less path, which every file connector allows) - these assert
  the explicit collision message;
- cross-extension combinations (e.g. a ``.csv`` path in the Parquet
  destination): the file-extension validation already refuses them, so the
  tests assert that the configuration is REJECTED either way - the
  pipeline can never proceed to overwrite its own input.

The tests validate configurations only: no file is read, written or
deleted, and no user database is touched.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402

COLLISION_MESSAGE = "never overwrites one of its own configured inputs"


def _config(sources: list[dict], target: dict) -> dict:
    return {"pipeline": {"name": "collision_check",
                         "sources": sources,
                         "transforms": [],
                         "target": target}}


def _assert_collision(tmp_path, sources, target, match=COLLISION_MESSAGE):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.safe_dump(_config(sources, target)),
                           encoding="utf-8")
    with pytest.raises(etl.ConfigError, match=match):
        etl.validate_config(etl.load_config(config_file), config_file)


def _assert_rejected(tmp_path, sources, target):
    """Any ConfigError: the configuration can never reach extraction."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.safe_dump(_config(sources, target)),
                           encoding="utf-8")
    with pytest.raises(etl.ConfigError):
        etl.validate_config(etl.load_config(config_file), config_file)


def _assert_no_collision(tmp_path, sources, target):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.safe_dump(_config(sources, target)),
                           encoding="utf-8")
    normalized = etl.validate_config(etl.load_config(config_file),
                                     config_file)
    return normalized


# --------------------------------------------------------------------------- #
# The combinations named by the audit (collision message)
# --------------------------------------------------------------------------- #


def test_parquet_source_and_parquet_destination_same_path(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "events", "type": "parquet",
          "path": "data/events.parquet"}],
        {"type": "parquet", "path": "data/events.parquet"})


def test_csv_source_and_parquet_destination_same_path(tmp_path):
    # An extension-less path: both connectors accept it, so the COLLISION
    # check itself fires (a '.csv' path in a Parquet destination is
    # already rejected by the extension validation - see below).
    _assert_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/store",
          "separator": ","}],
        {"type": "parquet", "path": "data/store"})


def test_sqlite_source_and_sqlite_destination_same_path(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "orders_db", "type": "sqlite", "path": "data/orders.db",
          "table": "orders"}],
        {"type": "sqlite", "path": "data/orders.db", "table": "copies"})


def test_sqlite_source_and_duckdb_destination_same_path(tmp_path):
    # 'where applicable': the shared extension-less path lets the collision
    # check fire (SQLite and DuckDB have no .db/.duckdb suffix in common).
    _assert_collision(
        tmp_path,
        [{"name": "orders_db", "type": "sqlite", "path": "data/store",
          "table": "orders"}],
        {"type": "duckdb", "path": "data/store", "table": "copies"})


def test_json_source_and_duckdb_destination_same_path(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "events", "type": "json", "path": "data/store"}],
        {"type": "duckdb", "path": "data/store", "table": "copies"})


def test_excel_source_and_sqlite_destination_same_path(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "sheet", "type": "excel", "path": "data/store"}],
        {"type": "sqlite", "path": "data/store", "table": "copies"})


def test_parquet_source_and_sqlite_destination_same_path(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "events", "type": "parquet", "path": "data/store"}],
        {"type": "sqlite", "path": "data/store", "table": "copies"})


def test_csv_source_and_duckdb_destination_same_path(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/store"}],
        {"type": "duckdb", "path": "data/store", "table": "copies"})


# --------------------------------------------------------------------------- #
# Cross-extension combinations: rejected either way
# --------------------------------------------------------------------------- #


def test_csv_path_in_a_parquet_destination_is_rejected(tmp_path):
    _assert_rejected(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/clients.csv"}],
        {"type": "parquet", "path": "data/clients.csv"})


def test_sqlite_path_in_a_duckdb_destination_is_rejected(tmp_path):
    _assert_rejected(
        tmp_path,
        [{"name": "orders_db", "type": "sqlite", "path": "data/orders.db",
          "table": "orders"}],
        {"type": "duckdb", "path": "data/orders.db", "table": "copies"})


# --------------------------------------------------------------------------- #
# Normalized path comparison
# --------------------------------------------------------------------------- #


def test_dotdot_and_dot_separators_still_collide(tmp_path):
    """``outputs/../data/store`` and ``data/store`` are the same file."""
    _assert_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/store"}],
        {"type": "parquet", "path": "outputs/../data/store"})


def test_dot_prefixed_relative_path_still_collides(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/store"}],
        {"type": "sqlite", "path": "./data/./store", "table": "copies"})


def test_absolute_destination_path_still_collides(tmp_path):
    _assert_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/store"}],
        {"type": "parquet", "path": str(tmp_path / "data" / "store")})


def test_collision_names_the_offending_source(tmp_path):
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.safe_dump(_config(
        [{"name": "clients_csv", "type": "csv", "path": "shared_input"}],
        {"type": "parquet", "path": "shared_input"})), encoding="utf-8")
    with pytest.raises(etl.ConfigError,
                       match="clients_csv") as excinfo:
        etl.validate_config(etl.load_config(config_file), config_file)
    assert "csv" in str(excinfo.value) and "parquet" in str(excinfo.value)


# --------------------------------------------------------------------------- #
# Different paths stay valid
# --------------------------------------------------------------------------- #


def test_different_paths_remain_valid(tmp_path):
    normalized = _assert_no_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "data/clients.csv"}],
        {"type": "parquet", "path": "outputs/clients.parquet"})
    assert normalized["pipeline"]["target"]["type"] == "parquet"


def test_two_file_destinations_in_their_own_directories_are_valid(tmp_path):
    normalized = _assert_no_collision(
        tmp_path,
        [{"name": "orders_db", "type": "sqlite", "path": "inputs/orders.db",
          "table": "orders"}],
        {"type": "duckdb", "path": "outputs/warehouse.duckdb",
         "table": "orders"})
    assert normalized["pipeline"]["target"]["type"] == "duckdb"


def test_database_destinations_are_not_affected(tmp_path):
    """DSN-based destinations (PostgreSQL) never collide with file paths."""
    normalized = _assert_no_collision(
        tmp_path,
        [{"name": "clients", "type": "csv", "path": "clients.parquet"}],
        {"type": "postgres", "dsn": "${POSTGRES_DSN}",
         "table": "dim_clients"})
    assert normalized["pipeline"]["target"]["type"] == "postgres"


def test_the_check_runs_before_any_extraction(tmp_path, monkeypatch):
    """A colliding configuration is refused even when extraction is attempted
    immediately - validate_config runs first inside etl.run."""
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml.safe_dump(_config(
        [{"name": "clients", "type": "csv", "path": "shared_input"}],
        {"type": "parquet", "path": "shared_input"})), encoding="utf-8")

    def exploding_extract(*args, **kwargs):
        raise AssertionError("a colliding config must never reach extraction")

    monkeypatch.setattr(etl, "_extract_source", exploding_extract)
    with pytest.raises(etl.ConfigError, match=COLLISION_MESSAGE):
        etl.run(config_file)
