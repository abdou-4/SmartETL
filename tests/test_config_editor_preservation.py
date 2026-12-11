"""Phase 3.3.1 regression tests: the configuration editor preserves settings.

Pure (Streamlit-free) tests of the form helpers of the Pipeline
Configuration page:

- every audited option is DECLARED by its connector (``create_schema`` /
  ``allow_empty_refresh`` for PostgreSQL, ``allow_empty_refresh`` for
  SQLite and DuckDB) and rendered as an Advanced Settings field;
- saving a target of the SAME type never silently removes supported
  optional settings (explicit booleans - even ``false`` - and a configured
  ``column_mapping`` survive);
- an untouched form never injects new ``false`` switches into the YAML;
- unknown keys are never carried over, and a type switch only carries
  compatible values.

``import app`` is safe here: importing app.py never executes the pipeline
(proven by test_app_helpers.py).
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS  # noqa: E402
from connectors.postgres_target import PostgresDestinationConnector  # noqa: E402
from connectors.sqlite_target import SqliteDestinationConnector  # noqa: E402


# --------------------------------------------------------------------------- #
# The declarations expose the previously-hidden options
# --------------------------------------------------------------------------- #


def test_postgres_declares_the_audited_options_as_advanced_fields():
    connector = PostgresDestinationConnector()
    keys = {field["key"] for field in connector.config_form}
    assert {"create_schema", "allow_empty_refresh"} <= keys
    advanced = {field["key"] for field in connector.config_form
                if field.get("advanced")}
    assert {"create_schema", "allow_empty_refresh"} <= advanced
    assert {"create_schema", "allow_empty_refresh"} <= \
        set(connector.optional_options)


def test_sqlite_and_duckdb_declare_allow_empty_refresh_as_advanced():
    for connector in (SqliteDestinationConnector(),
                      DESTINATION_CONNECTORS["duckdb"]()):
        keys = {field["key"] for field in connector.config_form}
        assert "allow_empty_refresh" in keys
        advanced = {field["key"] for field in connector.config_form
                    if field.get("advanced")}
        assert "allow_empty_refresh" in advanced
        assert "allow_empty_refresh" in connector.optional_options


# --------------------------------------------------------------------------- #
# Saving a target of the same type preserves its settings
# --------------------------------------------------------------------------- #


def test_sqlite_target_round_trips_with_all_optional_settings():
    connector = SqliteDestinationConnector()
    current = {"type": "sqlite", "path": "warehouse.db",
               "table": "customers", "mode": "refresh",
               "create_if_missing": True, "allow_empty_refresh": True,
               "column_mapping": {"id": "client_id"}}
    values = app.form_initial_values(connector, current)
    built, errors = app.build_target_from_form(connector, values,
                                               current_target=current)
    assert errors == []
    assert built == current          # nothing silently dropped or added


def test_postgres_explicit_false_survives_and_no_false_is_injected():
    connector = PostgresDestinationConnector()
    current = {"type": "postgres", "dsn": "${POSTGRES_DSN}",
               "table": "dim_clients", "mode": "append",
               "column_mapping": {"id": "client_id"},
               "create_schema": False}
    values = app.form_initial_values(connector, current)
    built, errors = app.build_target_from_form(connector, values,
                                               current_target=current)
    assert errors == []
    assert built["create_schema"] is False       # explicit false kept
    assert "allow_empty_refresh" not in built    # and nothing injected
    assert built["dsn"] == "${POSTGRES_DSN}"
    assert built["column_mapping"] == {"id": "client_id"}
    # (the 'schema' field keeps its long-standing form default 'public')


def test_postgres_true_switches_survive_a_table_only_edit():
    connector = PostgresDestinationConnector()
    current = {"type": "postgres", "dsn": "${POSTGRES_DSN}",
               "table": "dim_clients", "mode": "append",
               "column_mapping": {"id": "client_id"},
               "create_schema": True, "allow_empty_refresh": True}
    values = app.form_initial_values(connector, current)
    values["table"] = "dim_customers"            # the only edited field
    built, errors = app.build_target_from_form(connector, values,
                                               current_target=current)
    assert errors == []
    assert built["table"] == "dim_customers"
    assert built["create_schema"] is True        # preserved
    assert built["allow_empty_refresh"] is True  # preserved
    assert built["column_mapping"] == {"id": "client_id"}  # preserved


def test_clearing_a_rendered_field_removes_it():
    """A rendered field always wins: clearing the mapping removes it."""
    connector = SqliteDestinationConnector()
    current = {"type": "sqlite", "path": "warehouse.db",
               "table": "customers", "mode": "append",
               "column_mapping": {"id": "client_id"}}
    values = app.form_initial_values(connector, current)
    values["column_mapping"] = ""                # user cleared the field
    built, errors = app.build_target_from_form(connector, values,
                                               current_target=current)
    assert errors == []
    assert "column_mapping" not in built


def test_unknown_keys_are_never_carried_over():
    connector = SqliteDestinationConnector()
    current = {"type": "sqlite", "path": "warehouse.db",
               "table": "customers", "mode": "append",
               "schmea": "typo"}                 # unknown key in the YAML
    values = app.form_initial_values(connector, current)
    built, errors = app.build_target_from_form(connector, values,
                                               current_target=current)
    assert errors == []
    assert "schmea" not in built


# --------------------------------------------------------------------------- #
# Type switches only carry compatible values
# --------------------------------------------------------------------------- #


def test_switching_to_postgres_does_not_copy_sqlite_fields():
    pg_connector = PostgresDestinationConnector()
    current = {"type": "sqlite", "path": "warehouse.db",
               "table": "customers", "mode": "append",
               "create_if_missing": True, "allow_empty_refresh": True,
               "column_mapping": {"id": "client_id"}}
    values = app.form_initial_values(pg_connector, current)
    values["dsn"] = "POSTGRES_DSN"
    built, errors = app.build_target_from_form(pg_connector, values,
                                               current_target=current)
    assert errors == []
    assert built["type"] == "postgres"
    assert built["dsn"] == "${POSTGRES_DSN}"
    assert built["table"] == "customers"         # compatible value carried
    for alien_key in ("path", "create_if_missing", "allow_empty_refresh",
                      "column_mapping", "schmea"):
        assert alien_key not in built


# --------------------------------------------------------------------------- #
# The same preservation applies to source edits
# --------------------------------------------------------------------------- #


def test_source_edit_preserves_options_the_form_does_not_render():
    """The JSON form renders path/lines/encoding but not 'orientation'."""
    connector = SOURCE_CONNECTORS["json"]()
    current = {"name": "events", "type": "json",
               "path": "data/events.json", "encoding": "utf-8",
               "orientation": "records"}
    values = app.form_initial_values(connector, current)
    built, errors = app.build_source_from_form(connector, values,
                                               name_value="events",
                                               current_source=current)
    assert errors == []
    assert built["orientation"] == "records"     # not silently removed
    assert built["name"] == "events" and built["type"] == "json"
    assert built["encoding"] == "utf-8"


def test_source_edit_never_carries_unknown_keys():
    connector = SOURCE_CONNECTORS["csv"]()
    current = {"name": "clients", "type": "csv", "path": "clients.csv",
               "separator": ";", "dialect": "excel-eu"}   # unknown key
    values = app.form_initial_values(connector, current)
    built, errors = app.build_source_from_form(connector, values,
                                               name_value="clients",
                                               current_source=current)
    assert errors == []
    assert "dialect" not in built
    assert built["separator"] == ";"
