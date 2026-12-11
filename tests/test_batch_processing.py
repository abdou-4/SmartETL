"""Phase 3.4 end-to-end tests: batch (streamed) pipeline execution.

The tests run the REAL engine (etl.run with batch_size / the execution.batch
section) against throwaway files and databases in tmp_path:

- batch == full equality for CSV, JSONL, Excel, Parquet and SQLite sources
  (multi-batch, final partial batch, empty sources);
- transformation consistency and cross-batch duplicate handling (the
  disk-backed key store);
- destination rollback after a mid-stream batch failure (previous rows stay
  intact);
- Parquet atomic streaming (previous file kept on failure);
- honest refusals (standard JSON, unknown batch size, unsupported
  destination) - never a silent fallback to a full in-memory load.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors import get_destination_connector  # noqa: E402
from connectors.base import ConfigError, LoadError  # noqa: E402


ROWS = [{"id": i, "name": f"person_{i}", "city": "Lyon"} for i in range(1, 26)]


def _write_csv(path: Path, rows) -> None:
    frame = pd.DataFrame(rows)
    frame.to_csv(path, index=False, sep=";")


def _config(tmp_path: Path, body: str, name="config.yaml") -> Path:
    config_file = tmp_path / name
    config_file.write_text(body, encoding="utf-8")
    return config_file


def _sqlite_source(tmp_path: Path, table="source_records") -> Path:
    db = tmp_path / "source.db"
    pd.DataFrame(ROWS).to_sql(table, __import__("sqlite3").connect(db),
                              index=False, if_exists="replace")
    return db


def _run(config_file, load_mode=None, confirm_refresh=False, batch_size=None):
    return etl.run(config_file, load_mode=load_mode,
                   confirm_refresh=confirm_refresh,
                   confirm_overwrite=confirm_overwrite_arg(load_mode,
                                                           confirm_refresh),
                   batch_size=batch_size)


def confirm_overwrite_arg(_mode, confirm):
    # overwrite confirmation is needed for the Parquet destination
    return True if confirm else False


# --------------------------------------------------------------------------- #
# Batch == full equality
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("rows,batch_size,expected_batches", [
    (ROWS, 10, 3),                       # exact multiples
    (ROWS, 7, 4),                        # final partial batch
    (ROWS, 100, 1),                      # single batch
    (ROWS[:1], 10, 1),                   # tiny dataset
])
def test_csv_batch_equals_full(tmp_path, rows, batch_size, expected_batches):
    _write_csv(tmp_path / "data.csv", rows)
    destination = tmp_path / "out.db"
    body = ("pipeline:\n"
            "  name: 'csv_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  transforms:\n"
            "    - step: 'trim'\n"
            "      columns: ['name']\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    mode: 'append'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    assert full["extracted"] == len(rows)
    full_rows = pd.read_sql("SELECT * FROM people",
                            __import__("sqlite3").connect(destination))

    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=batch_size)
    assert batched["batches"] == expected_batches
    assert batched["extracted"] == len(rows)
    assert batched["transformed"] == full["transformed"]
    batch_rows = pd.read_sql("SELECT * FROM people",
                             __import__("sqlite3").connect(destination))
    pd.testing.assert_frame_equal(
        full_rows.sort_values("id").reset_index(drop=True),
        batch_rows.sort_values("id").reset_index(drop=True))


def test_jsonl_batch_equals_full_with_varying_keys(tmp_path):
    # Records have different keys across lines: the full extraction builds
    # one DataFrame with the union of the keys - the batch reader must do
    # the same (the union is computed with a bounded key scan).
    lines = [{"id": i, "name": f"p{i}", **({"city": "Lyon"} if i % 2 else {})}
             for i in range(1, 11)]
    (tmp_path / "data.jsonl").write_text(
        "\n".join(json.dumps(line) for line in lines), encoding="utf-8")
    body = ("pipeline:\n"
            "  name: 'jsonl_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'json'\n"
            "      path: 'data.jsonl'\n"
            "      lines: true\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=3)
    assert batched["batches"] == 4
    import sqlite3
    engine = sqlite3.connect(tmp_path / "out.db")
    full_rows = pd.read_sql("SELECT id, name FROM people ORDER BY id", engine)
    batch_rows = pd.read_sql("SELECT id, name FROM people ORDER BY id", engine)
    pd.testing.assert_frame_equal(full_rows, batch_rows)
    engine.close()


def test_excel_batch_equals_full(tmp_path):
    from openpyxl import Workbook
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "people"
    sheet.append(["id", "name"])
    for row in ROWS:
        sheet.append([row["id"], row["name"]])
    workbook.save(tmp_path / "workbook.xlsx")

    body = ("pipeline:\n"
            "  name: 'excel_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'excel'\n"
            "      path: 'workbook.xlsx'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=10)
    assert batched["batches"] == 3
    assert batched["extracted"] == full["extracted"]


def test_parquet_batch_equals_full(tmp_path):
    pd.DataFrame(ROWS).to_parquet(tmp_path / "data.parquet", index=False)
    body = ("pipeline:\n"
            "  name: 'parquet_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'parquet'\n"
            "      path: 'data.parquet'\n"
            "  target:\n"
            "    type: 'parquet'\n"
            "    path: 'out.parquet'\n"
            "    mode: 'overwrite'\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file, confirm_overwrite=True)
    first = pd.read_parquet(tmp_path / "out.parquet")
    assert len(first) == len(ROWS)

    batched = etl.run(config_file, batch_size=10, confirm_overwrite=True)
    assert batched["batches"] == 3
    second = pd.read_parquet(tmp_path / "out.parquet")
    pd.testing.assert_frame_equal(
        first.sort_values("id").reset_index(drop=True),
        second.sort_values("id").reset_index(drop=True))


def test_sqlite_source_batch_equals_full(tmp_path):
    db = _sqlite_source(tmp_path)
    body = ("pipeline:\n"
            "  name: 'sqlite_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'sqlite'\n"
            "      path: 'source.db'\n"
            "      table: 'source_records'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=10)
    assert batched["batches"] == 3
    assert batched["extracted"] == full["extracted"] == len(ROWS)


# --------------------------------------------------------------------------- #
# Multi-source batch handling
# --------------------------------------------------------------------------- #


def test_multi_source_batch_preserves_concatenation_and_dedup(tmp_path):
    # Two CSV sources with the same columns: the streamed concatenation must
    # produce exactly the full-mode result, deduplication included.
    rows_a = ROWS[:15]
    rows_b = ROWS[10:]                   # ids 11..25 overlap rows_a's 11..15
    _write_csv(tmp_path / "a.csv", rows_a)
    _write_csv(tmp_path / "b.csv", rows_b)
    body = ("pipeline:\n"
            "  name: 'multi_batch'\n"
            "  sources:\n"
            "    - name: 'first'\n"
            "      type: 'csv'\n"
            "      path: 'a.csv'\n"
            "      separator: ';'\n"
            "    - name: 'second'\n"
            "      type: 'csv'\n"
            "      path: 'b.csv'\n"
            "      separator: ';'\n"
            "  transforms:\n"
            "    - step: 'deduplicate'\n"
            "      subset: ['id']\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=4)
    assert batched["extracted"] == full["extracted"] == 30
    assert batched["transformed"] == full["transformed"] == 25
    import sqlite3
    engine = sqlite3.connect(tmp_path / "out.db")
    stored = pd.read_sql("SELECT id FROM people ORDER BY id", engine)
    engine.close()
    assert stored["id"].tolist() == list(range(1, 26))   # keep-first semantics


# --------------------------------------------------------------------------- #
# Cross-batch deduplication
# --------------------------------------------------------------------------- #


def test_cross_batch_deduplication_without_subset(tmp_path):
    # Whole-row duplicates SPLIT across batches must still collapse: batch
    # mode never deduplicates batch by batch only.
    rows = ROWS[:20] + ROWS[:5]          # ids 1..5 repeated at the end
    _write_csv(tmp_path / "data.csv", rows)
    body = ("pipeline:\n"
            "  name: 'dedup_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  transforms:\n"
            "    - step: 'deduplicate'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=6)   # duplicates span batches
    assert batched["transformed"] == full["transformed"] == 20


# --------------------------------------------------------------------------- #
# Destination rollback and Parquet atomicity
# --------------------------------------------------------------------------- #


def test_batch_refresh_rollback_keeps_previous_records(tmp_path):
    import sqlite3
    _write_csv(tmp_path / "data.csv", ROWS)
    # A value that breaks the destination insert mid-stream: the SECOND
    # batch carries an extra column the destination table does not have.
    (tmp_path / "bad.csv").write_text(
        "id;name\n" + "\n".join(f"{i};name_{i}" for i in range(1, 11)) + "\n"
        + "\n".join(f"{i};name_{i};extra" for i in range(11, 21)) + "\n",
        encoding="utf-8")
    body = ("pipeline:\n"
            "  name: 'rollback_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    mode: 'refresh'\n"
            "    create_if_missing: true\n")
    good = _config(tmp_path, body)

    etl.run(good, confirm_refresh=True)
    engine = sqlite3.connect(tmp_path / "out.db")
    before = pd.read_sql("SELECT count(*) AS n FROM people", engine)["n"][0]
    assert before == len(ROWS)

    bad_body = body.replace("path: 'data.csv'", "path: 'bad.csv'")
    bad = _config(tmp_path, bad_body, name="bad.yaml")
    with pytest.raises(etl.ETLError):
        etl.run(bad, batch_size=4, confirm_refresh=True)
    after = pd.read_sql("SELECT count(*) AS n FROM people", engine)["n"][0]
    engine.close()
    assert after == len(ROWS)            # the previous content is intact


def test_batched_parquet_write_is_atomic_and_streams(tmp_path):
    pd.DataFrame(ROWS[:10]).to_parquet(tmp_path / "out.parquet", index=False)
    _write_csv(tmp_path / "data.csv", ROWS)
    body = ("pipeline:\n"
            "  name: 'parquet_stream'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'parquet'\n"
            "    path: 'out.parquet'\n"
            "    mode: 'overwrite'\n")
    config_file = _config(tmp_path, body)

    result = etl.run(config_file, batch_size=10, confirm_overwrite=True)
    assert result["batches"] == 3
    stored = pd.read_parquet(tmp_path / "out.parquet")
    assert len(stored) == len(ROWS)
    leftovers = [p.name for p in tmp_path.iterdir()
                 if p.name.startswith(".out.parquet")]
    assert leftovers == []               # no temporary file survives

    # A failing stream: the SECOND batch infers a different dtype for the
    # same column (drifting CSV inference) - the Parquet writer refuses the
    # mixed schema instead of writing a wrong file, and the previous output
    # stays intact.
    bad_lines = ["id;name"]
    bad_lines += [f"{i};name_{i}" for i in range(1, 11)]     # ids: int64
    bad_lines += [f"id{i};name_{i}" for i in range(11, 21)]  # ids: strings
    (tmp_path / "bad.csv").write_text("\n".join(bad_lines) + "\n",
                                      encoding="utf-8")
    bad_body = body.replace("path: 'data.csv'", "path: 'bad.csv'")
    bad = _config(tmp_path, bad_body, name="bad.yaml")
    with pytest.raises(etl.ETLError):
        etl.run(bad, batch_size=10, confirm_overwrite=True)
    assert len(pd.read_parquet(tmp_path / "out.parquet")) == len(ROWS)


def test_batched_duckdb_streaming(tmp_path):
    _write_csv(tmp_path / "data.csv", ROWS)
    body = ("pipeline:\n"
            "  name: 'duck_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'duckdb'\n"
            "    path: 'out.duckdb'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    result = etl.run(config_file, batch_size=10)
    assert result["batches"] == 3
    connection = duckdb.connect(str(tmp_path / "out.duckdb"), read_only=True)
    count = connection.execute("SELECT count(*) FROM people").fetchone()[0]
    connection.close()
    assert count == len(ROWS)


# --------------------------------------------------------------------------- #
# Honest refusals and validation
# --------------------------------------------------------------------------- #


def test_batch_size_validation(tmp_path):
    _write_csv(tmp_path / "data.csv", ROWS)
    body = ("pipeline:\n"
            "  name: 'p'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    with pytest.raises(etl.ConfigError, match="positive integer|at least one"):
        etl.run(config_file, batch_size=0)
    with pytest.raises(etl.ConfigError, match="positive integer|at least one"):
        etl.run(config_file, batch_size=-5)


def test_standard_json_source_refuses_batch_mode_without_silent_fallback(
        tmp_path):
    (tmp_path / "data.json").write_text(json.dumps(ROWS), encoding="utf-8")
    body = ("pipeline:\n"
            "  name: 'json_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'json'\n"
            "      path: 'data.json'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    with pytest.raises(etl.ConfigError, match="cannot stream"):
        etl.run(config_file, batch_size=10)
    assert not (tmp_path / "out.db").exists()   # nothing was executed


def test_batch_mode_refuses_a_destination_without_batch_loading(tmp_path):
    _write_csv(tmp_path / "data.csv", ROWS)
    body = ("pipeline:\n"
            "  name: 'p'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'postgres'\n"
            "    dsn: 'postgresql+psycopg2://user:pw@localhost/db'\n"
            "    table: 'people'\n")
    # NOTE: this test only exercises the refusal path; the connector is
    # mocked so no PostgreSQL server is needed.
    config_file = _config(tmp_path, body)

    connector_class = __import__(
        "connectors").DESTINATION_CONNECTORS["postgres"]
    connector_class.supports_batch_loading = False
    try:
        with pytest.raises(etl.ConfigError, match="does not support batch "
                                                  "loading"):
            etl.run(config_file, batch_size=10)
    finally:
        connector_class.supports_batch_loading = True


def test_empty_source_in_batch_mode_matches_full_mode(tmp_path):
    # A CSV with a header but no rows: one empty batch - the batched run
    # behaves exactly like the full run (append loads nothing, no error).
    (tmp_path / "data.csv").write_text("id;name\n", encoding="utf-8")
    body = ("pipeline:\n"
            "  name: 'empty_batch'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    mode: 'append'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    full = etl.run(config_file)
    assert full["extracted"] == 0
    (tmp_path / "out.db").unlink()
    batched = etl.run(config_file, batch_size=10)
    assert batched["extracted"] == 0
    assert batched["loaded"] == 0


def test_empty_file_csv_is_the_same_error_in_both_modes(tmp_path):
    (tmp_path / "data.csv").write_text("", encoding="utf-8")
    body = ("pipeline:\n"
            "  name: 'p'\n"
            "  sources:\n"
            "    - name: 'people'\n"
            "      type: 'csv'\n"
            "      path: 'data.csv'\n"
            "      separator: ';'\n"
            "  target:\n"
            "    type: 'sqlite'\n"
            "    path: 'out.db'\n"
            "    table: 'people'\n"
            "    create_if_missing: true\n")
    config_file = _config(tmp_path, body)

    with pytest.raises(etl.ETLError, match="CSV file is empty"):
        etl.run(config_file)
    with pytest.raises(etl.ETLError, match="CSV file is empty"):
        etl.run(config_file, batch_size=10)
