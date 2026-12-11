"""Phase 3.7 tests: multiple destination execution.

Covers the four requirement groups of the phase:

- configuration: legacy 'target', the new 'targets' list, ambiguity,
  uniqueness, connector validation, env expansion, relative paths, modes;
- execution: shared extract/transform once, per-destination data
  equivalence and isolation, overall statuses;
- failure handling: continue-on-failure, truthful per-destination
  transaction outcomes, no false rollback claims, append never retried,
  CLI exit codes;
- state safety: the watermark only advances when ALL destinations
  succeeded.

All database/file destinations are throwaway objects in ``tmp_path`` - the
user's demonstration databases are never touched. The PostgreSQL-specific
tests live in test_upsert.py / test_refresh_integration.py and skip without
a test database; multi-destination fan-out itself is connector-agnostic and
is tested with SQLite/DuckDB/Parquet.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors.base import ConfigError, ExtractError, LoadError  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _write_csv(path: Path) -> None:
    pd.DataFrame({
        "id": [1, 2, 3],
        "nom": [" Ali ", "Sarah", "Karim "],
        "email": ["A@x.io", "sarah@x.io", "karim@x.io"],
        "ville": ["Alger", "Oran", "Constantine"],
    }).to_csv(path, index=False, sep=";")


def _base_config(config_path: Path, targets: list[dict]) -> dict:
    """A valid pipeline configuration with the given destinations."""
    return {
        "pipeline": {
            "name": "multi_dest_test",
            "sources": [
                {"name": "clients_csv", "type": "csv",
                 "path": str(config_path.parent / "clients.csv"),
                 "separator": ";"},
            ],
            "transforms": [
                {"step": "select_columns",
                 "columns": ["id", "nom", "email", "ville"]},
                {"step": "trim", "columns": ["nom", "ville"]},
            ],
            "targets": targets,
        },
    }


def _sqlite_target(name: str, path: Path, table: str = "customers",
                   **extra) -> dict:
    return {"name": name, "type": "sqlite", "path": str(path),
            "table": table, "mode": "append", "create_if_missing": True,
            **extra}


def _parquet_target(name: str, path: Path, **extra) -> dict:
    return {"name": name, "type": "parquet", "path": str(path),
            "mode": "overwrite", **extra}


def _duckdb_target(name: str, path: Path, **extra) -> dict:
    return {"name": name, "type": "duckdb", "path": str(path),
            "table": "customers", "mode": "append",
            "create_if_missing": True, **extra}


def _validated(tmp_path, config: dict):
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return etl.validate_config(etl.load_config(config_path), config_path)


def _run_config(tmp_path, config: dict, **kwargs):
    # Destructive modes need explicit confirmation; tests that exercise the
    # refusal pass confirm_refresh=False / confirm_overwrite=False explicitly.
    kwargs.setdefault("confirm_refresh", True)
    kwargs.setdefault("confirm_overwrite", True)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return etl.run(config_path, **kwargs)


def _sqlite_rows(path: Path, table: str = "customers") -> list[tuple]:
    connection = sqlite3.connect(path)
    try:
        return connection.execute(
            f"SELECT * FROM {table} ORDER BY 1").fetchall()
    finally:
        connection.close()


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #


def test_legacy_single_target_stays_valid(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = {"pipeline": {
        "name": "legacy",
        "sources": [{"name": "clients_csv", "type": "csv",
                     "path": str(tmp_path / "clients.csv"),
                     "separator": ";"}],
        "transforms": [],
        "target": {"type": "sqlite", "path": str(tmp_path / "out.db"),
                   "table": "customers", "mode": "append",
                   "create_if_missing": True},
    }}
    normalized = _validated(tmp_path, config)
    assert normalized["pipeline"]["target"]["type"] == "sqlite"
    assert normalized["pipeline"]["targets"][0]["type"] == "sqlite"
    assert len(normalized["pipeline"]["targets"]) == 1


def test_multi_target_configuration_is_valid(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("sqlite_one", tmp_path / "one.db"),
        _sqlite_target("sqlite_two", tmp_path / "two.db"),
    ])
    normalized = _validated(tmp_path, config)
    assert [target["name"] for target in normalized["pipeline"]["targets"]] \
        == ["sqlite_one", "sqlite_two"]


def test_empty_targets_list_is_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [])
    with pytest.raises(ConfigError, match="non-empty list"):
        _validated(tmp_path, config)


def test_duplicate_destination_names_are_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("same_name", tmp_path / "one.db"),
        _sqlite_target("same_name", tmp_path / "two.db"),
    ])
    with pytest.raises(ConfigError, match="must be unique"):
        _validated(tmp_path, config)


def test_ambiguous_target_and_targets_is_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml",
                          [_sqlite_target("sqlite_one", tmp_path / "one.db")])
    config["pipeline"]["target"] = {
        "type": "sqlite", "path": str(tmp_path / "other.db"),
        "table": "customers", "mode": "append"}
    with pytest.raises(ConfigError, match="ambiguous"):
        _validated(tmp_path, config)


def test_missing_destination_configuration_is_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml",
                          [_sqlite_target("sqlite_one", tmp_path / "one.db")])
    del config["pipeline"]["targets"]
    with pytest.raises(ConfigError, match="target"):
        _validated(tmp_path, config)


def test_destination_without_name_is_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    targets = [_sqlite_target("one", tmp_path / "one.db"),
               _sqlite_target("", tmp_path / "two.db")]
    targets[1].pop("name")
    config = _base_config(tmp_path / "config.yaml", targets)
    with pytest.raises(ConfigError, match="'name' is required"):
        _validated(tmp_path, config)


def test_unknown_destination_option_is_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("sqlite_one", tmp_path / "one.db", schmea="typo"),
    ])
    with pytest.raises(ConfigError, match="unknown option 'schmea'"):
        _validated(tmp_path, config)


def test_unsupported_loading_mode_is_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _parquet_target("parquet_archive", tmp_path / "out.parquet",
                        mode="append"),
    ])
    with pytest.raises(ConfigError, match="append"):
        _validated(tmp_path, config)


def test_environment_variables_are_expanded_in_targets(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        {"name": "pg_one", "type": "postgres", "dsn": "${POSTGRES_DSN}",
         "table": "customers", "mode": "append"},
    ])
    normalized = _validated(tmp_path, config)
    dsn = normalized["pipeline"]["targets"][0]["dsn"]
    assert "${" not in dsn and dsn  # expanded, non-empty


def test_relative_output_paths_resolve_against_config_dir(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    subdir = tmp_path / "outputs"
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("sqlite_one", "outputs/one.db"),
    ])
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    normalized = etl.validate_config(etl.load_config(config_path),
                                     config_path)
    assert Path(normalized["pipeline"]["targets"][0]["path"]).is_absolute()
    assert Path(normalized["pipeline"]["targets"][0]["path"]) == \
        subdir / "one.db"


def test_two_destinations_with_the_same_output_are_rejected(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _parquet_target("parquet_one", tmp_path / "same.parquet"),
        _parquet_target("parquet_two", tmp_path / "same.parquet"),
    ])
    with pytest.raises(ConfigError, match="same output identity"):
        _validated(tmp_path, config)


def test_source_destination_file_collision_covers_every_target(tmp_path):
    # a real sqlite file used as BOTH source and destination (allowed
    # extensions on both sides - the collision check must catch it)
    source_db = tmp_path / "warehouse.db"
    connection = sqlite3.connect(source_db)
    connection.execute("CREATE TABLE clients (id INTEGER)")
    connection.commit()
    connection.close()
    config = {"pipeline": {
        "name": "collision",
        "sources": [{"name": "local_db", "type": "sqlite",
                     "path": str(source_db), "table": "clients"}],
        "transforms": [],
        "targets": [_sqlite_target("bad_store", source_db)],
    }}
    with pytest.raises(ConfigError, match="own configured inputs"):
        _validated(tmp_path, config)


# --------------------------------------------------------------------------- #
# Execution: shared stages and fan-out
# --------------------------------------------------------------------------- #


def _two_destination_config(tmp_path) -> dict:
    return _base_config(tmp_path / "config.yaml", [
        _sqlite_target("sqlite_store", tmp_path / "store.db"),
        _parquet_target("parquet_archive", tmp_path / "archive.parquet"),
    ])


def test_all_destinations_succeed(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    summary = _run_config(tmp_path, _two_destination_config(tmp_path))
    assert summary["overall_status"] == "success"
    assert summary["destinations_total"] == 2
    assert summary["destinations_failed"] == 0
    assert all(result["status"] == "success"
               for result in summary["destinations"])
    assert len(_sqlite_rows(tmp_path / "store.db")) == 3
    assert pd.read_parquet(tmp_path / "archive.parquet").shape[0] == 3


def test_extract_and_transform_run_once_for_all_destinations(
        tmp_path, monkeypatch):
    _write_csv(tmp_path / "clients.csv")
    from connectors.csv_source import extract_csv

    calls = {"extract": 0, "transform": 0}
    original_extract = extract_csv

    def counting_extract(*args, **kwargs):
        calls["extract"] += 1
        return original_extract(*args, **kwargs)

    monkeypatch.setattr("connectors.csv_source.extract_csv", counting_extract)
    original_transforms = etl.apply_transforms

    def counting_transforms(frame, steps, **kwargs):
        calls["transform"] += 1
        return original_transforms(frame, steps, **kwargs)

    monkeypatch.setattr(etl, "apply_transforms", counting_transforms)

    summary = _run_config(tmp_path, _two_destination_config(tmp_path))
    assert summary["overall_status"] == "success"
    assert calls["extract"] == 1     # ONE extraction for both destinations
    assert calls["transform"] == 1   # ONE transformation for both


def test_each_destination_receives_equivalent_logical_data(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    _run_config(tmp_path, _two_destination_config(tmp_path))
    rows = _sqlite_rows(tmp_path / "store.db")
    parquet = pd.read_parquet(tmp_path / "archive.parquet")
    assert len(rows) == len(parquet) == 3
    # same values, same order (both went through the same transformation)
    assert [row[1] for row in rows] == list(parquet["nom"])
    assert [row[2] for row in rows] == list(parquet["email"])


def test_destination_specific_mapping_does_not_mutate_the_shared_data(
        tmp_path):
    """One destination's column mapping must not change another's data."""
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("mapped_store", tmp_path / "mapped.db",
                       column_mapping={"id": "client_id", "nom": "name"}),
        _sqlite_target("plain_store", tmp_path / "plain.db"),
    ])
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "success"

    mapped_columns = _sqlite_columns(tmp_path / "mapped.db")
    plain_columns = _sqlite_columns(tmp_path / "plain.db")
    assert mapped_columns == ["client_id", "name", "email", "ville"]
    assert plain_columns == ["id", "nom", "email", "ville"]


def _sqlite_columns(path: Path, table: str = "customers") -> list[str]:
    connection = sqlite3.connect(path)
    try:
        return [row[1] for row in connection.execute(f"PRAGMA table_info({table})")]
    finally:
        connection.close()


# --------------------------------------------------------------------------- #
# Failure handling
# --------------------------------------------------------------------------- #


def test_partial_failure_other_destinations_stay_committed(tmp_path):
    """One failing destination must not affect the committed ones."""
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("good_store", tmp_path / "good.db"),
        # a DuckDB destination that can never open its file
        {"name": "broken_duckdb", "type": "duckdb",
         "path": str(tmp_path / "no_such_dir" / "x" / "broken.duckdb"),
         "table": "customers", "mode": "append",
         "create_if_missing": False},
    ])
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "partial_failure"
    assert summary["destinations_succeeded"] == 1
    assert summary["destinations_failed"] == 1
    statuses = {result["name"]: result["status"]
                for result in summary["destinations"]}
    assert statuses == {"good_store": "success", "broken_duckdb": "failed"}
    # the successful destination really committed:
    assert len(_sqlite_rows(tmp_path / "good.db")) == 3
    failed = next(result for result in summary["destinations"]
                  if result["name"] == "broken_duckdb")
    assert failed["error"]
    assert failed["committed"] is False


def test_failed_destination_is_never_reported_as_rolled_back(tmp_path):
    """A failed append/overwrite did not commit - and must NOT be described
    as a rollback (nothing was ever in a transaction to roll back)."""
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _parquet_target("good_parquet", tmp_path / "good.parquet"),
        {"name": "bad_sqlite", "type": "sqlite",
         "path": str(tmp_path / "missing_dir" / "bad.db"),
         "table": "customers", "mode": "append",
         "create_if_missing": False},
    ])
    summary = _run_config(tmp_path, config)
    failed = next(result for result in summary["destinations"]
                  if result["status"] == "failed")
    assert failed["rolled_back"] is False
    # ... while a failed REFRESH rolls back its own transaction:
    config2 = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("store", tmp_path / "store.db"),
        {"name": "bad_refresh", "type": "sqlite",
         "path": str(tmp_path / "missing_dir2" / "bad.db"),
         "table": "customers", "mode": "refresh"},
    ])
    summary2 = _run_config(tmp_path, config2)
    failed_refresh = next(result for result in summary2["destinations"]
                          if result["status"] == "failed")
    assert failed_refresh["rolled_back"] is True
    succeeded = next(result for result in summary2["destinations"]
                     if result["status"] == "success")
    assert succeeded["rolled_back"] is False


def test_all_destinations_failed_reports_failed(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        {"name": "bad_one", "type": "sqlite",
         "path": str(tmp_path / "missing1" / "one.db"),
         "table": "customers", "mode": "append",
         "create_if_missing": False},
        {"name": "bad_two", "type": "sqlite",
         "path": str(tmp_path / "missing2" / "two.db"),
         "table": "customers", "mode": "append",
         "create_if_missing": False},
    ])
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "failed"
    assert summary["destinations_succeeded"] == 0


def test_shared_extraction_failure_prevents_all_writes(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _two_destination_config(tmp_path)
    config["pipeline"]["sources"][0]["path"] = str(tmp_path / "gone.csv")
    with pytest.raises(ExtractError):
        _run_config(tmp_path, config)
    # no destination output was created:
    assert not (tmp_path / "store.db").exists()
    assert not (tmp_path / "archive.parquet").exists()


def test_shared_transformation_failure_prevents_all_writes(
        tmp_path, monkeypatch):
    _write_csv(tmp_path / "clients.csv")
    config = _two_destination_config(tmp_path)
    config["pipeline"]["transforms"].append(
        {"step": "select_columns", "columns": ["missing_column"]})

    def exploding(frame, steps, **kwargs):
        raise etl.TransformError("transform exploded")

    monkeypatch.setattr(etl, "apply_transforms", exploding)
    with pytest.raises(etl.TransformError):
        _run_config(tmp_path, config)
    assert not (tmp_path / "store.db").exists()
    assert not (tmp_path / "archive.parquet").exists()


def test_append_load_is_never_retried_even_after_another_failure(
        tmp_path, monkeypatch):
    """An append retry could duplicate committed records: whatever the
    failure, an append load runs EXACTLY ONCE."""
    _write_csv(tmp_path / "clients.csv")
    from connectors.sqlite_target import SqliteDestinationConnector
    calls = {"append": 0}
    original_load = SqliteDestinationConnector.load

    def counting_load(self, dataframe, target, mode):
        if target.get("name") == "once_only":
            calls["append"] += 1
            raise LoadError("sqlite append failed (transient-looking)")
        return original_load(self, dataframe, target, mode)

    monkeypatch.setattr(SqliteDestinationConnector, "load", counting_load)
    config = _base_config(tmp_path / "config.yaml", [
        _parquet_target("parquet_archive", tmp_path / "archive.parquet"),
        _sqlite_target("once_only", tmp_path / "once.db"),
    ])
    config["pipeline"]["execution"] = {"retries": {
        "max_attempts": 3, "initial_delay_seconds": 0}}
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "partial_failure"
    assert calls["append"] == 1        # no retry for append, ever
    failed = next(result for result in summary["destinations"]
                  if result["name"] == "once_only")
    assert failed["retries"] == 0


def test_idempotent_refresh_is_retried_on_transient_failures(
        tmp_path, monkeypatch):
    _write_csv(tmp_path / "clients.csv")
    from connectors.sqlite_target import SqliteDestinationConnector
    calls = {"refresh": 0}
    original_load = SqliteDestinationConnector.load

    def flaky_load(self, dataframe, target, mode):
        if target.get("name") == "flaky_refresh":
            calls["refresh"] += 1
            if calls["refresh"] < 3:
                raise LoadError("database is locked (transient)")
            return original_load(self, dataframe, target, mode)
        return original_load(self, dataframe, target, mode)

    monkeypatch.setattr(SqliteDestinationConnector, "load", flaky_load)
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("flaky_refresh", tmp_path / "store.db",
                       mode="refresh"),
    ])
    config["pipeline"]["execution"] = {"retries": {
        "max_attempts": 3, "initial_delay_seconds": 0}}
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "success"
    assert calls["refresh"] == 3       # 2 transient failures recovered
    assert len(_sqlite_rows(tmp_path / "store.db")) == 3


def test_unconfirmed_refresh_in_multi_target_is_refused(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("store", tmp_path / "store.db", mode="refresh"),
        _parquet_target("parquet_archive", tmp_path / "archive.parquet"),
    ])
    with pytest.raises(ConfigError, match="confirm"):
        _run_config(tmp_path, config, confirm_refresh=False)
    assert not (tmp_path / "store.db").exists()


def test_multi_target_batch_mode_is_refused(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    config = _two_destination_config(tmp_path)
    config["pipeline"]["execution"] = {"batch": {"enabled": True,
                                                 "size": 10}}
    with pytest.raises(ConfigError, match="destinations"):
        _run_config(tmp_path, config)
    assert not (tmp_path / "store.db").exists()


def test_single_destination_in_targets_form_keeps_raise_on_failure(tmp_path):
    """A ONE-destination 'targets' pipeline behaves like the legacy form:
    a failed load raises (same error type, same CLI exit code)."""
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        {"name": "bad_store", "type": "sqlite",
         "path": str(tmp_path / "missing" / "bad.db"),
         "table": "customers", "mode": "append",
         "create_if_missing": False},
    ])
    with pytest.raises(LoadError):
        _run_config(tmp_path, config)


# --------------------------------------------------------------------------- #
# CLI integration (exit codes and per-destination output)
# --------------------------------------------------------------------------- #


def _run_cli(tmp_path, config: dict, extra_args=()) -> int:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return etl.main(["run", "--config", str(config_path), *extra_args])


def test_cli_exit_code_zero_when_all_destinations_succeed(tmp_path):
    _write_csv(tmp_path / "clients.csv")
    exit_code = _run_cli(
        tmp_path, _two_destination_config(tmp_path),
        extra_args=("--confirm-overwrite",))
    assert exit_code == 0


def test_cli_exit_code_one_on_partial_failure(tmp_path, capsys):
    _write_csv(tmp_path / "clients.csv")
    config = _base_config(tmp_path / "config.yaml", [
        _sqlite_target("good_store", tmp_path / "good.db"),
        {"name": "broken_duckdb", "type": "duckdb",
         "path": str(tmp_path / "no_such_dir" / "x" / "broken.duckdb"),
         "table": "customers", "mode": "append",
         "create_if_missing": False},
    ])
    exit_code = _run_cli(tmp_path, config,
                                        extra_args=("--confirm-overwrite",))
    assert exit_code == 1
    out = capsys.readouterr().out
    assert "PARTIAL FAILURE" in out          # never hidden
    assert "good_store" in out and "broken_duckdb" in out
    assert "OK" in out                        # the success is still shown
    assert "global distributed transaction" in out


def test_cli_describes_every_destination_in_validate_config(tmp_path, capsys):
    _write_csv(tmp_path / "clients.csv")
    config = _two_destination_config(tmp_path)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")
    exit_code = etl.main(["validate-config", "--config", str(config_path)])
    assert exit_code == 0
    out = capsys.readouterr().out
    assert "sqlite_store" in out and "parquet_archive" in out
    assert "Targets (2 destinations)" in out


# --------------------------------------------------------------------------- #
# Watermark state safety with the fan-out
# --------------------------------------------------------------------------- #


def _incremental_setup(tmp_path) -> tuple[Path, Path, dict]:
    source_db = tmp_path / "source.db"
    connection = sqlite3.connect(source_db)
    connection.execute("CREATE TABLE clients (id INTEGER PRIMARY KEY, "
                       "email TEXT)")
    connection.executemany("INSERT INTO clients VALUES (?, ?)",
                           [(1, "a@x.io"), (2, "b@x.io"), (3, "c@x.io")])
    connection.commit()
    connection.close()
    state_path = tmp_path / "state" / "watermarks.json"
    config = {"pipeline": {
        "name": "incremental_multi",
        "sources": [{
            "name": "clients_db", "type": "sqlite",
            "path": str(source_db), "table": "clients",
            "incremental": {"enabled": True, "watermark_column": "id",
                            "initial_value": 0},
        }],
        "transforms": [{"step": "select_columns", "columns": ["id", "email"]}],
        "targets": [
            _sqlite_target("good_store", tmp_path / "good.db"),
            _parquet_target("parquet_archive", tmp_path / "archive.parquet"),
        ],
        "execution": {"state_path": str(state_path)},
    }}
    return source_db, state_path, config


def test_watermark_advances_only_when_all_destinations_succeed(tmp_path):
    source_db, state_path, config = _incremental_setup(tmp_path)
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "success"
    saved = json.loads(state_path.read_text(encoding="utf-8"))
    assert saved["incremental_multi"]["clients_db"]["last_watermark"] == 3

    # add one record and rerun: ONLY the new record is extracted
    connection = sqlite3.connect(source_db)
    connection.execute("INSERT INTO clients VALUES (4, 'd@x.io')")
    connection.commit()
    connection.close()
    summary2 = _run_config(tmp_path, config)
    assert summary2["extracted"] == 1
    assert summary2["overall_status"] == "success"
    saved = json.loads(state_path.read_text(encoding="utf-8"))
    assert saved["incremental_multi"]["clients_db"]["last_watermark"] == 4


def test_partial_failure_keeps_the_previous_watermark(tmp_path):
    source_db, state_path, config = _incremental_setup(tmp_path)
    summary = _run_config(tmp_path, config)
    assert summary["overall_status"] == "success"
    saved = json.loads(state_path.read_text(encoding="utf-8"))
    assert saved["incremental_multi"]["clients_db"]["last_watermark"] == 3

    # the second destination now points at a file that cannot be created
    config["pipeline"]["targets"][1] = {
        "name": "bad_store", "type": "sqlite",
        "path": str(tmp_path / "no_such_dir" / "x" / "bad.db"),
        "table": "customers", "mode": "append", "create_if_missing": False}
    connection = sqlite3.connect(source_db)
    connection.execute("INSERT INTO clients VALUES (4, 'd@x.io')")
    connection.commit()
    connection.close()
    summary2 = _run_config(tmp_path, config)
    assert summary2["overall_status"] == "partial_failure"
    saved = json.loads(state_path.read_text(encoding="utf-8"))
    assert saved["incremental_multi"]["clients_db"]["last_watermark"] == 3


# --------------------------------------------------------------------------- #
# config_service: destination list management
# --------------------------------------------------------------------------- #


def _document(tmp_path) -> object:
    import config_service
    return config_service.load_document(PROJECT_ROOT / "config.yaml")


def test_config_service_target_crud_and_legacy_conversion(tmp_path):
    import config_service

    config_path = tmp_path / "config.yaml"
    shutil_copy = yaml.safe_load(
        (PROJECT_ROOT / "config.yaml").read_text(encoding="utf-8"))
    config_path.write_text(yaml.safe_dump(shallow_copy(config_path,
                                                       shutil_copy)),
                           encoding="utf-8")
    document = config_service.load_document(config_path)

    # legacy form: one destination, no name
    assert config_service.get_targets(document) \
        == [shallow_copy(config_path, shutil_copy)["pipeline"]["target"]]
    assert config_service.uses_targets_list(document) is False

    # adding a destination converts to the list form
    config_service.add_target(document, _sqlite_target(
        "sqlite_second", tmp_path / "second.db"))
    assert config_service.uses_targets_list(document) is True
    targets = config_service.get_targets(document)
    assert len(targets) == 2
    assert targets[0]["type"] == "postgres"       # legacy entry kept
    assert targets[0]["name"] == "postgres_destination"  # synthesized
    assert targets[1]["name"] == "sqlite_second"

    # duplicate names are refused
    with pytest.raises(config_service.ConfigError, match="already configured"):
        config_service.add_target(document, _sqlite_target(
            "sqlite_second", tmp_path / "third.db"))

    # update by name keeps the position
    updated = dict(targets[1])
    updated["table"] = "other_table"
    config_service.update_target(document, "sqlite_second", updated)
    assert config_service.get_targets(document)[1]["table"] == "other_table"

    # the last remaining destination cannot be removed
    config_service.remove_target(document, "sqlite_second")
    with pytest.raises(config_service.ConfigError, match="last destination"):
        config_service.remove_target(document, "postgres_destination")

    # set_targets replaces the whole list and removes the legacy key
    config_service.set_targets(document, [
        _sqlite_target("one", tmp_path / "one.db"),
        _parquet_target("two", tmp_path / "two.parquet"),
    ])
    names = [target["name"] for target in config_service.get_targets(document)]
    assert names == ["one", "two"]

    with pytest.raises(config_service.ConfigError, match="cannot be empty"):
        config_service.set_targets(document, [])


def shallow_copy(config_path, doc):
    """A plain (deep-copied) configuration dict for assertions."""
    import copy
    return copy.deepcopy(doc)
