"""Phase 1.6 tests: repeatable execution (Refresh) and CLI safety.

These tests run the REAL loading code (load_postgres / load_postgres_refresh)
against isolated throwaway SQLite databases created in tmp_path, so the
transaction behaviour (delete + insert committed together, rollback on
failure) is actually executed - nothing is mocked. No user database is ever
touched.

PostgreSQL-specific behaviour is covered separately in test_refresh_integration.py,
which is skipped unless SMARTETL_TEST_POSTGRES_DSN is configured.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, inspect, text

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import csv_source, mysql_source, postgres_target  # noqa: E402

# --------------------------------------------------------------------------- #
# Isolated test database helpers (sqlite, created fresh in tmp_path)
# --------------------------------------------------------------------------- #

TRANSFORMED = pd.DataFrame({
    "id": [1, 2, 3, 4, 5],
    "nom": ["Ali Benali", "Sarah Cohen", "Marc Dupont", "Lea Martin",
            "Omar Haddad"],
    "email": ["ALI@MAIL.COM", "SARAH@MAIL.COM", "MARC@MAIL.COM",
              "LEA@MAIL.COM", "OMAR@MAIL.COM"],
    "ville": ["Alger", "Paris", "Lyon", "Nice", "Oran"],
})

# The real pipeline renames nom -> nom_complet through a transform step and
# maps id -> client_id through target.column_mapping. The tests use the final
# (already mapped) column names, which is what the loading functions receive.
TARGET_FRAME = pd.DataFrame({
    "client_id": [1, 2, 3, 4, 5],
    "nom_complet": ["Ali Benali", "Sarah Cohen", "Marc Dupont", "Lea Martin",
                    "Omar Haddad"],
    "email": ["ALI@MAIL.COM", "SARAH@MAIL.COM", "MARC@MAIL.COM",
              "LEA@MAIL.COM", "OMAR@MAIL.COM"],
    "ville": ["Alger", "Paris", "Lyon", "Nice", "Oran"],
})


@pytest.fixture
def pg_dsn(tmp_path) -> str:
    """A fresh destination database with the exact dim_clients schema."""
    dsn = f"sqlite:///{tmp_path / 'target.db'}"
    engine = create_engine(dsn)
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE dim_clients ("
            "  client_id INTEGER PRIMARY KEY,"
            "  nom_complet VARCHAR(150),"
            "  email VARCHAR(150),"
            "  ville VARCHAR(80))"
        ))
        # Two stale records from an earlier load, so a refresh has something
        # real to delete.
        connection.execute(text(
            "INSERT INTO dim_clients VALUES "
            "(1, 'old record one', 'old1@mail.com', 'Alger'),"
            "(2, 'old record two', 'old2@mail.com', 'Paris')"
        ))
    engine.dispose()
    return dsn


def table_rows(dsn: str, table: str = "dim_clients") -> list[tuple]:
    engine = create_engine(dsn)
    with engine.connect() as connection:
        rows = connection.execute(
            text(f"SELECT * FROM {table} ORDER BY 1")).fetchall()
    engine.dispose()
    return rows


def primary_key_columns(dsn: str, table: str = "dim_clients") -> set[str]:
    inspector = inspect(create_engine(dsn))
    pk = inspector.get_pk_constraint(table)
    return set(pk.get("constrained_columns") or [])


# --------------------------------------------------------------------------- #
# Append keeps the original TP behaviour
# --------------------------------------------------------------------------- #


def test_append_keeps_existing_records_and_inserts(pg_dsn):
    """Append never deletes: old records stay, new records are added."""
    new_records = TARGET_FRAME.assign(client_id=[100, 101, 102, 103, 104])
    inserted = etl.load_postgres(new_records, pg_dsn, "dim_clients")

    assert inserted == 5
    rows = table_rows(pg_dsn)
    assert len(rows) == 7  # 2 old + 5 new - nothing was deleted


def test_append_with_existing_primary_keys_reports_the_limitation(pg_dsn):
    """The documented limitation: appending identical keys fails on the DB.

    This is exactly why Phase 1.6 adds Refresh: append stays untouched, and
    reloading the same records raises a duplicate-key error.
    """
    with pytest.raises(etl.LoadError, match="Could not load"):
        etl.load_postgres(TARGET_FRAME, pg_dsn, "dim_clients")


def test_column_mapping_renames_columns_before_load(pg_dsn):
    """target.column_mapping works exactly as in the earlier phases."""
    frame = pd.DataFrame({"id": [21], "nom_complet": ["Mapped"],
                          "email": ["M@MAIL.COM"], "ville": ["Alger"]})
    inserted = etl.load_postgres(frame, pg_dsn, "dim_clients",
                                 {"id": "client_id"})
    assert inserted == 1
    assert table_rows(pg_dsn)[-1][0] == 21


def test_append_mode_unchanged_signature(pg_dsn):
    """load_postgres still returns just an int, like every earlier phase."""
    new_records = TARGET_FRAME.head(1).assign(client_id=[200])
    result = etl.load_postgres(new_records, pg_dsn, "dim_clients")
    assert isinstance(result, int)


# --------------------------------------------------------------------------- #
# Refresh: repeatable executions
# --------------------------------------------------------------------------- #


def test_first_refresh_loads_five_records(pg_dsn):
    result = etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "dim_clients")

    # Phase 3.3: the result also reports the effective schema (the default
    # 'public' behaves exactly like the historical unqualified access).
    assert result == {"before": 2, "deleted": 2, "inserted": 5,
                      "committed": True, "final_count": 5,
                      "schema": "public"}
    rows = table_rows(pg_dsn)
    assert len(rows) == 5
    assert [row[0] for row in rows] == [1, 2, 3, 4, 5]
    assert rows[0] == (1, "Ali Benali", "ALI@MAIL.COM", "Alger")


def test_second_refresh_succeeds(pg_dsn):
    etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "dim_clients")
    result = etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "dim_clients")

    assert result["before"] == 5
    assert result["deleted"] == 5
    assert result["inserted"] == 5


def test_repeated_refresh_never_duplicates(pg_dsn):
    """Running the same pipeline again must not raise duplicate-key errors."""
    for _ in range(3):
        etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "dim_clients")

    rows = table_rows(pg_dsn)
    assert len(rows) == 5
    assert len({row[0] for row in rows}) == 5  # ids are still unique


def test_final_target_count_stays_five(pg_dsn):
    for _ in range(2):
        etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "dim_clients")
    assert len(table_rows(pg_dsn)) == 5


def test_refresh_preserves_schema_and_primary_key(pg_dsn):
    etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "dim_clients")

    engine = create_engine(pg_dsn)
    columns = inspect(engine).get_columns("dim_clients")
    engine.dispose()
    assert [column["name"] for column in columns] == \
        ["client_id", "nom_complet", "email", "ville"]
    assert primary_key_columns(pg_dsn) == {"client_id"}


def test_refresh_handles_missing_values(pg_dsn):
    """NaN cells are inserted as NULL, not as the string 'nan'."""
    frame = pd.DataFrame({"client_id": [10, 11],
                          "nom_complet": ["With Null", None],
                          "email": [None, "b@mail.com"],
                          "ville": ["Alger", None]})
    etl.load_postgres_refresh(frame, pg_dsn, "dim_clients")

    connection = sqlite3.connect(str(pg_dsn).replace("sqlite:///", ""))
    rows = connection.execute(
        "SELECT nom_complet, email, ville FROM dim_clients "
        "ORDER BY client_id").fetchall()
    connection.close()
    assert rows == [("With Null", None, "Alger"), (None, "b@mail.com", None)]


# --------------------------------------------------------------------------- #
# Refresh: transaction rollback on failure
# --------------------------------------------------------------------------- #


def test_failed_insertion_rolls_back_the_deletion(pg_dsn):
    """If the insert fails, the deleted records must come back (rollback)."""
    broken = pd.DataFrame({
        "client_id": [7, 7],   # duplicate primary key -> insert must fail
        "nom_complet": ["X", "Y"],
        "email": ["x@mail.com", "y@mail.com"],
        "ville": ["Alger", "Paris"],
    })

    with pytest.raises(etl.LoadError, match="rolled back"):
        etl.load_postgres_refresh(broken, pg_dsn, "dim_clients")

    rows = table_rows(pg_dsn)
    assert len(rows) == 2  # exactly the two original records, untouched
    assert rows[0][1] == "old record one"


def test_refresh_rejects_unknown_table(pg_dsn):
    with pytest.raises(etl.LoadError, match="does not exist"):
        etl.load_postgres_refresh(TARGET_FRAME, pg_dsn, "no_such_table")


# --------------------------------------------------------------------------- #
# Refresh: empty dataset protection
# --------------------------------------------------------------------------- #


def test_empty_refresh_is_rejected_by_default(pg_dsn):
    empty = TARGET_FRAME.head(0)

    with pytest.raises(etl.LoadError, match="Refresh refused"):
        etl.load_postgres_refresh(empty, pg_dsn, "dim_clients")

    # Nothing was deleted: the two stale records are still there.
    assert len(table_rows(pg_dsn)) == 2


def test_empty_refresh_allowed_only_when_explicitly_enabled(pg_dsn):
    empty = TARGET_FRAME.head(0)

    result = etl.load_postgres_refresh(empty, pg_dsn, "dim_clients",
                                       allow_empty_refresh=True)
    assert result["inserted"] == 0
    assert result["final_count"] == 0
    assert len(table_rows(pg_dsn)) == 0


def test_allow_empty_refresh_must_be_a_boolean():
    config = {"pipeline": {"name": "p",
                           "sources": [{"name": "s", "type": "csv",
                                        "path": "clients.csv"}],
                           "target": {"type": "postgres", "dsn": "x",
                                      "table": "t", "mode": "append",
                                      "allow_empty_refresh": "yes"}}}
    with pytest.raises(etl.ConfigError, match="allow_empty_refresh"):
        etl.validate_config(config, "config.yaml")


# --------------------------------------------------------------------------- #
# Mode selection and CLI safety
# --------------------------------------------------------------------------- #


def test_unknown_loading_mode_is_rejected(pg_dsn):
    with pytest.raises(etl.ConfigError, match="Unknown loading mode"):
        etl.resolve_load_mode({"mode": "replace"})
    with pytest.raises(etl.ConfigError, match="Unknown loading mode"):
        etl.resolve_load_mode({"mode": "truncate"})
    assert etl.resolve_load_mode({}) == "append"           # YAML default
    assert etl.resolve_load_mode({"mode": "refresh"}) == "refresh"
    assert etl.resolve_load_mode({"mode": "append"},
                                 load_mode="refresh") == "refresh"


def test_cli_rejects_unknown_load_mode():
    with pytest.raises(SystemExit) as excinfo:
        etl.build_parser().parse_args(
            ["run", "--config", "config.yaml", "--load-mode", "replace"])
    assert excinfo.value.code == 2


def test_cli_rejects_refresh_without_confirmation(tmp_path, monkeypatch):
    """Refresh without --confirm-refresh must stop before ANY database work."""
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")

    def forbidden(*args, **kwargs):
        raise AssertionError("database code ran although refresh was not "
                             "confirmed")

    monkeypatch.setattr(mysql_source, "extract_mysql", forbidden)
    monkeypatch.setattr(csv_source, "extract_csv", forbidden)
    monkeypatch.setattr(postgres_target, "load_postgres", forbidden)
    monkeypatch.setattr(postgres_target, "load_postgres_refresh", forbidden)

    exit_code = etl.main(["run", "--config", str(config_path),
                          "--load-mode", "refresh"])
    assert exit_code == 1  # clean failure, nothing executed


def test_cli_accepts_confirmed_refresh(tmp_path, monkeypatch):
    """With --confirm-refresh the destructive operation is allowed to run."""
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    monkeypatch.setattr(mysql_source, "extract_mysql",
                        lambda dsn, query: pd.DataFrame({"id": [1]}))
    monkeypatch.setattr(postgres_target, "load_postgres_refresh",
                        lambda *args, **kwargs: {
                            "before": 0, "deleted": 0, "inserted": 1,
                            "committed": True, "final_count": 1})
    monkeypatch.setattr(postgres_target, "preview_table",
                        lambda *args, **kwargs: pd.DataFrame({"client_id": [1]}))

    exit_code = etl.main(["run", "--config", str(config_path),
                          "--load-mode", "refresh", "--confirm-refresh"])
    assert exit_code == 0


def test_run_emits_refresh_events(tmp_path, monkeypatch):
    """run() with load_mode='refresh' reports the refresh numbers in events."""
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    monkeypatch.setattr(mysql_source, "extract_mysql",
                        lambda dsn, query: pd.DataFrame(
                            {"id": [1], "nom": ["a"], "email": ["a@b.c"],
                             "ville": ["Alger"]}))
    monkeypatch.setattr(csv_source, "extract_csv",
                        lambda path, separator=",": pd.DataFrame(
                            {"id": [2], "nom": ["b"], "email": ["b@b.c"],
                             "ville": ["Paris"]}))
    monkeypatch.setattr(postgres_target, "load_postgres_refresh",
                        lambda frame, dsn, table, mapping=None,
                               allow_empty_refresh=False, schema=None,
                               create_schema=False: {
                            "before": 5, "deleted": 5, "inserted": 2,
                            "committed": True, "final_count": 2,
                            "schema": schema or "public"})
    monkeypatch.setattr(postgres_target, "preview_table",
                        lambda *args, **kwargs: pd.DataFrame({"client_id": [1]}))

    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append,
                      load_mode="refresh", confirm_refresh=True)

    load = [event for event in events if event["stage"] == "load"]
    # Phase 3.1: load events also name the destination connector type.
    # Phase 3.3: events carry the generic output identity ('file' is None for
    # a database table destination). Phase 3.7: the event also names the
    # destination (synthesized for a legacy single target without a name).
    assert load[0] == {"stage": "load", "status": "running",
                       "destination": "destination_1",
                       "table": "dim_people", "file": None, "mode": "refresh",
                       "destination_type": "postgres"}
    assert load[1]["status"] == "success"
    assert load[1]["mode"] == "refresh"
    assert load[1]["before"] == 5 and load[1]["deleted"] == 5
    assert load[1]["inserted"] == 2 and load[1]["committed"] is True

    assert summary["load_mode"] == "refresh"
    assert summary["refresh"]["final_count"] == 2
    assert summary["loaded"] == 2


def test_run_reports_rollback_on_failed_refresh(tmp_path, monkeypatch):
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    monkeypatch.setattr(mysql_source, "extract_mysql",
                        lambda dsn, query: pd.DataFrame(
                            {"id": [1], "nom": ["a"], "email": ["a@b.c"]}))
    monkeypatch.setattr(csv_source, "extract_csv",
                        lambda path, separator=",": pd.DataFrame(
                            {"id": [2], "nom": ["b"], "email": ["b@b.c"]}))

    def failing_refresh(*args, **kwargs):
        raise etl.LoadError("Refresh of PostgreSQL table 'dim_people' "
                            "failed: the transaction was rolled back")

    monkeypatch.setattr(postgres_target, "load_postgres_refresh", failing_refresh)

    events: list[dict] = []
    with pytest.raises(etl.LoadError):
        etl.run(config_path, progress=events.append, load_mode="refresh",
                confirm_refresh=True)

    failed = next(event for event in events
                  if event["stage"] == "load" and event["status"] == "failed")
    assert failed["rolled_back"] is True
    assert "rolled back" in failed["error"]


def test_run_without_confirmation_stops_at_validation(tmp_path, monkeypatch):
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")

    def forbidden(*args, **kwargs):
        raise AssertionError("pipeline stages ran although refresh was not "
                             "confirmed")

    monkeypatch.setattr(mysql_source, "extract_mysql", forbidden)
    monkeypatch.setattr(csv_source, "extract_csv", forbidden)
    monkeypatch.setattr(postgres_target, "load_postgres_refresh", forbidden)

    events: list[dict] = []
    with pytest.raises(etl.ConfigError, match="confirm-refresh"):
        etl.run(config_path, progress=events.append, load_mode="refresh",
                confirm_refresh=False)

    failed = next(event for event in events if event["status"] == "failed")
    assert failed["stage"] == "validate"
    assert "confirmation" in failed["error"] or "confirm" in failed["error"]


# --------------------------------------------------------------------------- #
# Shared helper: a minimal pipeline configuration in a temporary directory
# --------------------------------------------------------------------------- #


def _write_pipeline(directory: Path) -> Path:
    """Write a small valid pipeline (2 sources, 2 transforms, PG target)."""
    directory.mkdir(parents=True, exist_ok=True)
    config_path = directory / "config.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: ui_pipeline\n"
        "  sources:\n"
        "    - name: mysql_source\n"
        "      type: mysql\n"
        "      dsn: \"${MYSQL_DSN}\"\n"
        "      query: \"SELECT id, nom, email FROM clients\"\n"
        "    - name: csv_source\n"
        "      type: csv\n"
        "      path: people.csv\n"
        "      separator: \";\"\n"
        "  transforms:\n"
        "    - step: trim\n"
        "      columns: [\"nom\"]\n"
        "    - step: lower\n"
        "      columns: [\"email\"]\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: \"${POSTGRES_DSN}\"\n"
        "    table: dim_people\n"
        "    mode: append\n",
        encoding="utf-8")
    (directory / "people.csv").write_text(
        "id;nom;email\n3;Charlie;CHARLIE@MAIL.COM\n",
        encoding="utf-8")
    return config_path
