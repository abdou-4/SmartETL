"""Phase 3.4 end-to-end tests: incremental (watermark) extraction.

The tests run the REAL engine against a throwaway SQLite source database in
tmp_path: first run / second run / empty result, watermark computation from
RAW records, state persistence and reload, failure safety (extraction,
transformation, destination failure never advance the watermark), corrupted
state files, relative state paths and the protection of credentials.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from state_store import WatermarkStore  # noqa: E402


PIPELINE_BODY = """
pipeline:
  name: 'integration_clients'
  sources:
    - name: 'orders'
      type: 'sqlite'
      path: 'source.db'
      table: 'orders'
      incremental:
        enabled: true
        watermark_column: 'id'
        initial_value: 0
  transforms:
    - step: 'rename'
      mapping:
        id: 'order_id'
  target:
    type: 'sqlite'
    path: 'out.db'
    table: 'orders_target'
    mode: 'append'
    create_if_missing: true
  execution:
    state_path: 'state/watermarks.json'
"""


def _seed_source(tmp_path: Path, ids: list[int]) -> None:
    db = tmp_path / "source.db"
    connection = sqlite3.connect(db)
    connection.execute(
        "CREATE TABLE IF NOT EXISTS orders ("
        "id INTEGER PRIMARY KEY, amount REAL, created TEXT)")
    existing = {row[0] for row in
                connection.execute("SELECT id FROM orders").fetchall()}
    for identifier in ids:
        if identifier not in existing:
            connection.execute(
                "INSERT INTO orders (id, amount, created) VALUES (?, ?, ?)",
                (identifier, float(identifier) * 1.5, f"2026-12-{identifier:02d}"))
    connection.commit()
    connection.close()


def _write_config(tmp_path: Path, body: str = PIPELINE_BODY,
                  name="config.yaml") -> Path:
    config_file = tmp_path / name
    config_file.write_text(body, encoding="utf-8")
    return config_file


def _target_count(tmp_path: Path) -> list[int]:
    connection = sqlite3.connect(tmp_path / "out.db")
    ids = [row[0] for row in connection.execute(
        "SELECT order_id FROM orders_target ORDER BY order_id").fetchall()]
    connection.close()
    return ids


# --------------------------------------------------------------------------- #
# First run, second run, empty result
# --------------------------------------------------------------------------- #


def test_first_run_uses_the_initial_value_and_saves_the_watermark(tmp_path):
    _seed_source(tmp_path, [1, 2, 3])
    config_file = _write_config(tmp_path)

    summary = etl.run(config_file)
    assert summary["extracted"] == 3
    watermark = summary["watermarks"]["orders"]
    assert watermark["saved"] is None       # no state yet
    assert watermark["initial"] == 0
    assert watermark["after"] == 3
    assert watermark["advanced"] is True
    assert _target_count(tmp_path) == [1, 2, 3]
    # The state file holds the new watermark:
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 3


def test_second_run_extracts_only_newer_records(tmp_path):
    _seed_source(tmp_path, [1, 2, 3])
    config_file = _write_config(tmp_path)
    etl.run(config_file)

    _seed_source(tmp_path, [4, 5])          # new records arrive
    summary = etl.run(config_file)
    assert summary["extracted"] == 2        # only ids 4 and 5
    assert summary["watermarks"]["orders"]["saved"] == 3
    assert summary["watermarks"]["orders"]["after"] == 5
    assert _target_count(tmp_path) == [1, 2, 3, 4, 5]


def test_empty_incremental_result_does_not_advance_the_watermark(tmp_path):
    _seed_source(tmp_path, [1, 2, 3])
    config_file = _write_config(tmp_path)
    etl.run(config_file)

    summary = etl.run(config_file)          # no new records
    assert summary["extracted"] == 0
    watermark = summary["watermarks"]["orders"]
    assert watermark["advanced"] is False
    assert watermark["after"] == 3          # previous watermark kept
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 3


def test_state_persists_across_engine_invocations(tmp_path):
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    etl.run(config_file)
    # A NEW store instance reads what the engine saved (persistence):
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 2


# --------------------------------------------------------------------------- #
# Watermark computed from RAW records (rename transform in the pipeline)
# --------------------------------------------------------------------------- #


def test_watermark_comes_from_raw_records_not_transformed_ones(tmp_path):
    # The pipeline RENAMES id -> order_id: the next watermark must still be
    # computed from the raw 'id' column.
    _seed_source(tmp_path, [1, 2, 7])
    config_file = _write_config(tmp_path)
    summary = etl.run(config_file)
    assert summary["watermarks"]["orders"]["after"] == 7
    assert summary["watermarks"]["orders"]["column"] == "id"


def test_missing_watermark_column_in_the_result_is_a_clear_error(tmp_path):
    body = PIPELINE_BODY.replace(
        "        watermark_column: 'id'\n", "        watermark_column: 'nope'\n")
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path, body)
    with pytest.raises(etl.ETLError, match="watermark column 'nope'"):
        etl.run(config_file)
    # Nothing was loaded and no state was written:
    assert not (tmp_path / "out.db").exists()


# --------------------------------------------------------------------------- #
# Failure safety: the watermark is only advanced after a successful load
# --------------------------------------------------------------------------- #


def test_extraction_failure_preserves_the_watermark(tmp_path):
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    etl.run(config_file)
    before = WatermarkStore(tmp_path / "state" / "watermarks.json").read(
        "integration_clients", "orders")
    assert before == 2

    (tmp_path / "source.db").unlink()       # the source disappears
    with pytest.raises(etl.ETLError):
        etl.run(config_file)
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 2


def test_transformation_failure_preserves_the_watermark(tmp_path):
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    etl.run(config_file)

    # A transform that fails on the NEW data (missing column):
    broken = PIPELINE_BODY.replace(
        "  transforms:\n    - step: 'rename'\n      mapping:\n        id: 'order_id'\n",
        "  transforms:\n    - step: 'select_columns'\n      columns: ['missing_column']\n")
    broken_config = _write_config(tmp_path, broken, name="broken.yaml")
    _seed_source(tmp_path, [3])
    with pytest.raises(etl.ETLError):
        etl.run(broken_config)
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 2


def test_destination_failure_preserves_the_watermark(tmp_path):
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    etl.run(config_file)

    # Make the destination fail: point the target at an UNWRITABLE location.
    broken = PIPELINE_BODY.replace("path: 'out.db'",
                                   "path: 'blocked_dir/out.db'")
    broken_config = _write_config(tmp_path, broken, name="broken.yaml")
    (tmp_path / "blocked_dir").mkdir()
    (tmp_path / "blocked_dir" / "out.db").write_text("not a database",
                                                     encoding="utf-8")
    _seed_source(tmp_path, [3, 4])
    with pytest.raises(etl.ETLError):
        etl.run(broken_config)
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 2


def test_quality_gate_failure_preserves_the_watermark_and_skips_the_load(
        tmp_path):
    gated = PIPELINE_BODY.replace(
        "  execution:\n",
        "  quality:\n"
        "    checks:\n"
        "      - name: 'amount_required'\n"
        "        type: 'not_null'\n"
        "        column: 'amount'\n"
        "        severity: 'error'\n"
        "  execution:\n")
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path, gated)
    etl.run(config_file)                    # first run: data is clean

    # A record with a NULL amount arrives - the error-severity rule fails.
    connection = sqlite3.connect(tmp_path / "source.db")
    connection.execute(
        "INSERT INTO orders (id, amount, created) VALUES (3, NULL, 'x')")
    connection.commit()
    connection.close()
    with pytest.raises(etl.QualityGateError, match="amount_required"):
        etl.run(config_file)
    store = WatermarkStore(tmp_path / "state" / "watermarks.json")
    assert store.read("integration_clients", "orders") == 2
    assert _target_count(tmp_path) == [1, 2]   # the load never happened


# --------------------------------------------------------------------------- #
# State file handling
# --------------------------------------------------------------------------- #


def test_corrupted_state_file_stops_the_run_with_a_clear_error(tmp_path):
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    state_file = tmp_path / "state" / "watermarks.json"
    state_file.parent.mkdir(parents=True)
    state_file.write_text("{corrupted", encoding="utf-8")
    with pytest.raises(etl.ETLError, match="not valid JSON"):
        etl.run(config_file)
    # The corrupted file is NOT silently overwritten:
    assert state_file.read_text(encoding="utf-8") == "{corrupted"


def test_invalid_stored_watermark_is_never_silently_reset(tmp_path):
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    state_file = tmp_path / "state" / "watermarks.json"
    state_file.parent.mkdir(parents=True)
    state_file.write_text(json.dumps({
        "integration_clients": {"orders": {"last_watermark": {"nested": 1}}}
    }), encoding="utf-8")
    with pytest.raises(etl.ETLError, match="never reset"):
        etl.run(config_file)
    assert "nested" in state_file.read_text(encoding="utf-8")


def test_relative_state_path_resolves_against_the_config_directory(tmp_path):
    # state/watermarks.json is relative: it must land next to the config
    # file, not in the process working directory.
    _seed_source(tmp_path, [1, 2])
    config_file = _write_config(tmp_path)
    import os
    working_dir = tmp_path / "cwd"
    working_dir.mkdir()
    previous = os.getcwd()
    os.chdir(working_dir)
    try:
        etl.run(config_file)
    finally:
        os.chdir(previous)
    assert (tmp_path / "state" / "watermarks.json").is_file()
    assert not (working_dir / "state").exists()


def test_state_file_never_contains_credentials(tmp_path):
    _seed_source(tmp_path, [1])
    config_file = _write_config(tmp_path)
    etl.run(config_file)
    content = (tmp_path / "state" / "watermarks.json").read_text(
        encoding="utf-8")
    assert "sqlite" not in content.lower()
    assert "dsn" not in content.lower()
    assert "password" not in content.lower()


# --------------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------------- #


def test_query_mode_requires_the_named_watermark_parameter(tmp_path):
    body = ("pipeline:\n"
            "  name: 'p'\n"
            "  sources:\n"
            "    - name: 'orders'\n"
            "      type: 'sqlite'\n"
            "      path: 'source.db'\n"
            "      query: 'SELECT id, amount FROM orders WHERE id > 0'\n"
            "      incremental:\n"
            "        enabled: true\n"
            "        watermark_column: 'id'\n"
            "        initial_value: 0\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'orders_target'\n"
            "    create_if_missing: true\n")
    config_file = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match=":watermark"):
        etl.validate_config(etl.load_config(config_file), config_file)


def test_file_sources_reject_the_incremental_section(tmp_path):
    (tmp_path / "data.csv").write_text("id;name\n1;a\n", encoding="utf-8")
    body = ("pipeline:\n"
            "  name: 'p'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "      incremental:\n"
            "        enabled: true\n"
            "        watermark_column: 'id'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _write_config(tmp_path, body)
    with pytest.raises(etl.ConfigError, match="unknown option 'incremental'"):
        etl.validate_config(etl.load_config(config_file), config_file)


def test_incremental_query_mode_end_to_end(tmp_path):
    # Query mode with the bound :watermark parameter (never concatenation).
    body = PIPELINE_BODY.replace(
        "      table: 'orders'\n",
        "      query: 'SELECT id, amount FROM orders WHERE id > :watermark "
        "ORDER BY id'\n")
    _seed_source(tmp_path, [1, 2, 3])
    config_file = _write_config(tmp_path, body)
    summary = etl.run(config_file)
    assert summary["extracted"] == 3
    _seed_source(tmp_path, [4])
    summary = etl.run(config_file)
    assert summary["extracted"] == 1
    assert summary["watermarks"]["orders"]["after"] == 4


def test_incremental_with_batch_mode_end_to_end(tmp_path):
    # Incremental extraction composes with batch processing: the batches
    # stream from the watermark-filtered query.
    _seed_source(tmp_path, [1, 2, 3, 4, 5])
    config_file = _write_config(tmp_path)
    summary = etl.run(config_file, batch_size=2)
    assert summary["extracted"] == 5
    assert summary["batches"] == 3
    assert summary["watermarks"]["orders"]["after"] == 5
    _seed_source(tmp_path, [6, 7, 8])
    summary = etl.run(config_file, batch_size=2)
    assert summary["extracted"] == 3
    assert summary["watermarks"]["orders"]["after"] == 8
    assert _target_count(tmp_path) == [1, 2, 3, 4, 5, 6, 7, 8]
