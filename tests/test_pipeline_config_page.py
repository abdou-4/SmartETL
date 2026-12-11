"""Phase 3.3 / 3.7 tests: the Streamlit Pipeline Configuration page (AppTest).

The REAL page is executed headlessly against a THROWAWAY copy of
config.yaml (app.CONFIG_PATH is redirected). It verifies:

- the sections render (destinations, execution settings, source management);
- every configured destination gets its own editor (Phase 3.7): independent
  type selection, connector-declared fields, name, test and removal;
- saving a changed destination updates the REAL YAML file (nothing invalid
  is ever written) while preserving sources, transforms and quality rules;
- an invalid destination cannot be saved and an unconfirmed save is refused;
- a destination can be added and removed through the page (multi-destination
  list form) - the underlying files are never touched and the ETL is never
  executed by a save;
- the destination availability test is read-only (a permitted-but-missing
  SQLite file is NOT created by the test).
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest
import yaml
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def config_file(tmp_path) -> Path:
    target = tmp_path / "config.yaml"
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    return target


@pytest.fixture(autouse=True)
def pipeline_env(monkeypatch):
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN",
                       "postgresql+psycopg2://u:p@localhost/db")


def _forbid_execution(monkeypatch):
    """The configuration page must NEVER run the pipeline."""
    def exploding_run(*args, **kwargs):
        raise AssertionError("configuring must never execute the pipeline")
    monkeypatch.setattr(etl, "run", exploding_run)


def _run_page(monkeypatch, config_file) -> AppTest:
    import app
    _forbid_execution(monkeypatch)
    monkeypatch.setattr(app, "CONFIG_PATH", config_file)

    def page_under_test():
        import app as app_module   # AppTest.from_function has no globals
        app_module.render_pipeline_config_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at




def _configured_source_names(config_file: Path) -> list[str]:
    """Return source names from the throwaway config before a UI edit."""
    document = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    return [source["name"] for source in document["pipeline"]["sources"]]


def _visible_text(at) -> str:
    """ALL visible text of the page, recursively (expanders included)."""
    chunks: list[str] = []

    def walk(element, seen: set[int]):
        if id(element) in seen:
            return
        seen.add(id(element))
        for attribute in ("value", "label", "body", "help", "caption"):
            chunk = getattr(element, attribute, None)
            if isinstance(chunk, str):
                chunks.append(chunk)
        if hasattr(element, "__iter__"):
            try:
                for child in element:
                    walk(child, seen)
            except TypeError:
                pass

    walk(at.main, set())
    return " ".join(chunks)


# The legacy config.yaml target has no 'name', so the page derives the
# editor name from the connector type (documented conversion behaviour).
LEGACY_DEST = "postgres_destination"
LEGACY_PREFIX = f"dest_edit_0_{LEGACY_DEST}_"


def test_page_renders_the_sections(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    body = _visible_text(at)
    assert "DESTINATIONS" in body
    assert "EXECUTION SETTINGS" in body
    assert "MANAGE DATA SOURCES" in body
    # the configured destination appears as an editor expander:
    assert LEGACY_DEST in body
    # and the source list shows both configured sources:
    assert "clients_mysql" in body and "clients_csv" in body
    # no DSN value is ever displayed (only the ${VAR} reference):
    assert "postgresql+psycopg2://u:p@localhost" not in body


def test_destination_fields_follow_the_selected_type(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    # the legacy postgres destination editor renders its connector fields:
    keys = {widget.key for widget in at.text_input}
    assert f"{LEGACY_PREFIX}dsn" in keys
    assert f"{LEGACY_PREFIX}table" in keys
    assert f"{LEGACY_PREFIX}schema" in keys
    assert f"{LEGACY_PREFIX}column_mapping" in keys
    # no parquet field for a postgres destination:
    assert f"{LEGACY_PREFIX}path" not in keys

    # switching the type (through the add form) changes the fields:
    at.selectbox(key="dest_add_type").select("parquet")
    at.run()
    keys = {widget.key for widget in at.text_input}
    assert "dest_path" in keys
    assert "dest_dsn" not in keys and "dest_table" not in keys
    # the mode radio offers overwrite only for parquet:
    radio = at.radio(key="dest_mode")
    assert len(radio.options) == 1
    assert radio.value == "overwrite"


def test_destination_fields_for_sqlite_and_duckdb(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key="dest_add_type").select("sqlite")
    at.run()
    keys = {widget.key for widget in at.text_input}
    assert {"dest_path", "dest_table"}.issubset(keys)
    assert "dest_schema" not in keys                  # sqlite has no schemas
    checkbox_keys = {box.key for box in at.checkbox}
    assert "dest_create_if_missing" in checkbox_keys

    at.selectbox(key="dest_add_type").select("duckdb")
    at.run()
    keys = {widget.key for widget in at.text_input}
    assert {"dest_path", "dest_table", "dest_schema"}.issubset(keys)


def test_editing_a_destination_updates_the_yaml(monkeypatch, config_file):
    """The legacy destination can be edited in place; the YAML stays valid."""
    original_source_names = _configured_source_names(config_file)
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("sqlite")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value("outputs/warehouse.db")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.checkbox(key=f"{LEGACY_PREFIX}create_if_missing").check()
    at.run()
    at.checkbox(key=f"dest_edit_confirm_0_{LEGACY_DEST}").check()
    at.run()
    at.button(key=f"dest_edit_save_0_{LEGACY_DEST}").click()
    at.run()

    assert not at.exception
    with config_file.open(encoding="utf-8") as handle:
        saved = yaml.safe_load(handle)
    target = saved["pipeline"]["target"]
    assert target["type"] == "sqlite"
    assert target["path"] == "outputs/warehouse.db"
    assert target["table"] == "customers"
    assert target["mode"] == "append"
    assert target["create_if_missing"] is True
    assert target["name"] == LEGACY_DEST      # the editor asked for a name
    # sources, transforms and quality rules are preserved:
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        original_source_names
    assert len(saved["pipeline"]["transforms"]) == 5
    assert saved["pipeline"]["quality"]["checks"][3]["name"] == \
        "clean_client_names"
    # a timestamped backup of the previous configuration exists:
    backups = list(config_file.parent.glob("backups/*.yaml"))
    assert len(backups) == 1
    # the file is valid for the engine and the CLI:
    etl.validate_config(etl.load_config(config_file), config_file)


def test_invalid_destination_cannot_be_saved(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("sqlite")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value("outputs/warehouse.csv")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.run()
    save_button = at.button(key=f"dest_edit_save_0_{LEGACY_DEST}")
    assert save_button.disabled is True
    body = _visible_text(at)
    assert "extension" in body          # the connector error is displayed
    # the file still holds the original postgres target:
    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    assert saved["pipeline"]["target"]["type"] == "postgres"


def test_unconfirmed_save_is_refused(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("sqlite")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value("outputs/warehouse.db")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.run()
    assert at.button(key=f"dest_edit_save_0_{LEGACY_DEST}").disabled is True
    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    assert saved["pipeline"]["target"]["type"] == "postgres"


def test_add_and_remove_a_csv_source_through_the_page(monkeypatch, config_file,
                                                      tmp_path):
    original_source_names = _configured_source_names(config_file)
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key="src_add_type").select("csv")
    at.text_input(key="src_new_name").set_value("orders_csv")
    at.text_input(key="src_new_path").set_value("orders.csv")
    at.run()
    at.checkbox(key="src_add_confirmed").check()
    at.run()
    at.button(key="src_add_button").click()
    at.run()

    assert not at.exception
    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        [*original_source_names, "orders_csv"]
    # adding a source never creates the underlying file and never extracts:
    assert not (config_file.parent / "orders.csv").exists()

    # removing a source only removes the YAML entry:
    at.checkbox(key=f"src_remove_confirm_orders_csv").check()
    at.run()
    at.button(key="src_remove_orders_csv").click()
    at.run()
    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        original_source_names


def test_destination_connection_test_is_read_only(monkeypatch, config_file,
                                                  tmp_path):
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("sqlite")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value(
        "outputs/not_created_yet.db")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.checkbox(key=f"{LEGACY_PREFIX}create_if_missing").check()
    at.run()
    at.button(key=f"dest_test_0_{LEGACY_DEST}").click()
    at.run()

    body = _visible_text(at)
    assert "destination available" in body.lower()
    # the test must NEVER create the destination file:
    assert not (config_file.parent / "outputs" / "not_created_yet.db").exists()


def test_missing_environment_variable_is_reported(monkeypatch, config_file):
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    at = _run_page(monkeypatch, config_file)          # postgres stays selected
    at.button(key=f"dest_test_0_{LEGACY_DEST}").click()
    at.run()
    body = _visible_text(at)
    assert "POSTGRES_DSN" in body                     # the missing variable
    # ... and no connection string is exposed:
    assert "postgresql+psycopg2://u:p@localhost" not in body


# --------------------------------------------------------------------------- #
# Phase 3.3.1: configuration-editor preservation and normalized testing
# --------------------------------------------------------------------------- #


def _save_edited_destination(at):
    at.checkbox(key=f"dest_edit_confirm_0_{LEGACY_DEST}").check()
    at.run()
    at.button(key=f"dest_edit_save_0_{LEGACY_DEST}").click()
    at.run()


def test_advanced_settings_section_renders_for_postgres(monkeypatch,
                                                        config_file):
    """The audited options are rendered in the destination editor."""
    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    checkbox_keys = {box.key for box in at.checkbox}
    assert {f"{LEGACY_PREFIX}create_schema",
            f"{LEGACY_PREFIX}allow_empty_refresh"} <= checkbox_keys


def test_saving_preserves_postgres_optional_settings(monkeypatch, config_file):
    """create_schema / allow_empty_refresh / column_mapping survive a save."""
    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["target"]["create_schema"] = True
    doc["pipeline"]["target"]["allow_empty_refresh"] = True
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")

    at = _run_page(monkeypatch, config_file)
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("dim_customers")
    at.run()
    _save_edited_destination(at)
    assert not at.exception

    target = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    target = target["pipeline"]["target"]
    assert target["table"] == "dim_customers"          # the edit applied
    assert target["create_schema"] is True             # not silently removed
    assert target["allow_empty_refresh"] is True       # not silently removed
    assert target["column_mapping"] == {"id": "client_id"}  # preserved
    assert target["dsn"] == "${POSTGRES_DSN}"
    # the whole file stays valid for the engine and the CLI:
    etl.validate_config(etl.load_config(config_file), config_file)


def test_explicit_false_setting_survives_and_no_false_is_injected(
        monkeypatch, config_file):
    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["target"]["create_schema"] = False
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")

    at = _run_page(monkeypatch, config_file)
    _save_edited_destination(at)          # nothing changed, just save
    assert not at.exception

    target = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    target = target["pipeline"]["target"]
    assert target["create_schema"] is False    # explicit false kept
    assert "allow_empty_refresh" not in target # no new false injected


def test_saving_a_sqlite_target_preserves_allow_empty_refresh(
        monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("sqlite")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value("outputs/warehouse.db")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.checkbox(key=f"{LEGACY_PREFIX}create_if_missing").check()
    _save_edited_destination(at)
    target = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    assert "allow_empty_refresh" not in target["pipeline"]["target"]

    # now the saved YAML carries the switch explicitly - a further edit of
    # the same target must not drop it:
    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["target"]["allow_empty_refresh"] = True
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")
    at = _run_page(monkeypatch, config_file)
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("orders")
    at.run()
    _save_edited_destination(at)
    target = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    target = target["pipeline"]["target"]
    assert target["table"] == "orders"
    assert target["allow_empty_refresh"] is True       # preserved


def test_switching_destination_type_copies_no_unrelated_fields(
        monkeypatch, config_file):
    original_source_names = _configured_source_names(config_file)
    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("duckdb")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value("warehouse.duckdb")
    at.text_input(key=f"{LEGACY_PREFIX}schema").set_value("analytics")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.run()
    _save_edited_destination(at)
    assert not at.exception

    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    target = saved["pipeline"]["target"]
    assert target["type"] == "duckdb"
    assert target["path"] == "warehouse.duckdb"
    assert target["schema"] == "analytics"
    assert target["table"] == "customers"
    assert target["mode"] == "append"
    assert "dsn" not in target and "column_mapping" not in target
    # sources, transforms and quality rules are untouched:
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        original_source_names
    etl.validate_config(etl.load_config(config_file), config_file)


def test_source_availability_expands_the_dsn(monkeypatch, config_file):
    """${MYSQL_DSN} resolves before the connector's test runs - and the
    expanded value (a credential) is never displayed."""
    from connectors.mysql_source import MySQLSourceConnector
    captured: dict = {}

    def fake_test_connection(self, source):
        captured["dsn"] = source.get("dsn")
        return {"available": False, "error": "connect timed out"}

    monkeypatch.setattr(MySQLSourceConnector, "test_connection",
                        fake_test_connection)
    at = _run_page(monkeypatch, config_file)
    at.button(key="src_test_clients_mysql").click()
    at.run()
    assert not at.exception
    assert captured["dsn"] == "mysql+pymysql://u:p@localhost/db"
    assert "${MYSQL_DSN}" not in captured["dsn"]       # expansion happened
    body = _visible_text(at)
    assert "not available" in body.lower()
    assert "mysql+pymysql://u:p@localhost" not in body  # no credential shown


def test_source_availability_resolves_relative_paths(monkeypatch, config_file):
    """A SQLite source path resolves against the CONFIG file directory."""
    from connectors.sqlite_source import SqliteSourceConnector
    captured: dict = {}

    def fake_test_connection(self, source):
        captured["path"] = source.get("path")
        return {"available": True, "error": None,
                "detail": "file exists"}

    # a real file next to the CONFIG file (not next to the process cwd):
    (config_file.parent / "local_data.db").write_bytes(b"")

    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["sources"].append(
        {"name": "local_sqlite", "type": "sqlite", "path": "local_data.db",
         "table": "clients"})
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")

    monkeypatch.setattr(SqliteSourceConnector, "test_connection",
                        fake_test_connection)
    at = _run_page(monkeypatch, config_file)
    at.button(key="src_test_local_sqlite").click()
    at.run()
    assert not at.exception
    assert Path(captured["path"]).is_absolute()
    assert Path(captured["path"]) == config_file.parent / "local_data.db"
    body = _visible_text(at)
    assert "Source available" in body


def test_destination_test_resolves_relative_paths(monkeypatch, config_file):
    """The destination test normalizes the path against the config file -
    a relative path works wherever the application was started."""
    import sqlite3
    db_path = config_file.parent / "existing_destination.db"
    connection = sqlite3.connect(db_path)
    connection.execute("CREATE TABLE customers (id INTEGER)")
    connection.commit()
    connection.close()

    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("sqlite")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value(
        "existing_destination.db")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.run()
    at.button(key=f"dest_test_0_{LEGACY_DEST}").click()
    at.run()

    body = _visible_text(at)
    assert "destination available" in body.lower()
    # the test stays read-only:
    import yaml as _yaml
    assert _yaml.safe_load(
        config_file.read_text(encoding="utf-8"))["pipeline"]["target"][
        "type"] == "postgres"


def test_postgres_source_availability_expands_its_dsn(monkeypatch,
                                                      config_file):
    """A ${POSTGRES_SOURCE_DSN} source reference resolves before the test."""
    from connectors.postgres_source import PostgresSourceConnector
    monkeypatch.setenv("POSTGRES_SOURCE_DSN",
                       "postgresql+psycopg2://u:p@localhost/source_db")
    captured: dict = {}

    def fake_test_connection(self, source):
        captured["dsn"] = source.get("dsn")
        return {"available": False, "error": "connection refused"}

    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["sources"].append(
        {"name": "pg_source", "type": "postgres",
         "dsn": "${POSTGRES_SOURCE_DSN}", "table": "raw_orders"})
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")

    monkeypatch.setattr(PostgresSourceConnector, "test_connection",
                        fake_test_connection)
    at = _run_page(monkeypatch, config_file)
    at.button(key="src_test_pg_source").click()
    at.run()
    assert not at.exception
    assert captured["dsn"] == \
        "postgresql+psycopg2://u:p@localhost/source_db"
    assert "${POSTGRES_SOURCE_DSN}" not in captured["dsn"]
    body = _visible_text(at)
    assert "postgresql+psycopg2://u:p@localhost" not in body


def test_destination_test_resolves_relative_duckdb_paths(monkeypatch,
                                                         config_file):
    """A relative DuckDB path resolves against the config file directory."""
    import duckdb
    db_path = config_file.parent / "rel_warehouse.duckdb"
    connection = duckdb.connect(str(db_path))
    connection.execute("CREATE TABLE main.customers (id INTEGER)")
    connection.close()

    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("duckdb")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value("rel_warehouse.duckdb")
    at.text_input(key=f"{LEGACY_PREFIX}table").set_value("customers")
    at.run()
    at.button(key=f"dest_test_0_{LEGACY_DEST}").click()
    at.run()
    assert "destination available" in _visible_text(at).lower()


def test_destination_test_resolves_relative_parquet_paths(monkeypatch,
                                                          config_file):
    """A relative Parquet output path resolves against the config dir and
    the existing file is inspected (never modified)."""
    import pandas as pd
    parquet_path = config_file.parent / "outputs" / "rel_customers.parquet"
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"id": [1, 2], "nom": ["Ali", "Sarah"]}).to_parquet(
        parquet_path, index=False, engine="pyarrow")

    at = _run_page(monkeypatch, config_file)
    at.selectbox(key=f"dest_edit_type_0_{LEGACY_DEST}").select("parquet")
    at.run()
    at.text_input(key=f"{LEGACY_PREFIX}path").set_value(
        "outputs/rel_customers.parquet")
    at.run()
    at.button(key=f"dest_test_0_{LEGACY_DEST}").click()
    at.run()
    body = _visible_text(at)
    assert "destination available" in body.lower()
    assert "existing output file" in body.lower()


# --------------------------------------------------------------------------- #
# Phase 3.7: multi-destination management through the interface
# --------------------------------------------------------------------------- #


def _add_duckdb_destination(at):
    """Add a DuckDB destination through the page (confirmed, not executed)."""
    at.selectbox(key="dest_add_type").select("duckdb")
    at.text_input(key="dest_add_name").set_value("duckdb_reporting")
    at.text_input(key="dest_path").set_value("outputs/reporting.duckdb")
    at.text_input(key="dest_table").set_value("customers")
    at.checkbox(key="dest_create_if_missing").check()
    at.run()
    at.checkbox(key="dest_add_confirmed").check()
    at.run()
    at.button(key="dest_add_button").click()
    at.run()


def test_adding_a_destination_writes_the_targets_list(monkeypatch, config_file):
    """Adding a second destination converts the pipeline to the 'targets'
    list form (the legacy entry keeps its configuration) and the file stays
    valid. Nothing is executed and no file/database is touched."""
    original_source_names = _configured_source_names(config_file)
    at = _run_page(monkeypatch, config_file)
    _add_duckdb_destination(at)
    assert not at.exception

    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    targets = saved["pipeline"]["targets"]
    assert "target" not in saved["pipeline"]           # legacy form replaced
    assert targets[0]["type"] == "postgres"            # legacy entry kept
    assert targets[0]["dsn"] == "${POSTGRES_DSN}"
    assert targets[0]["column_mapping"] == {"id": "client_id"}
    assert targets[1] == {"name": "duckdb_reporting", "type": "duckdb",
                          "path": "outputs/reporting.duckdb",
                          "table": "customers",
                          "schema": "main", "mode": "append",
                          "create_if_missing": True}
    # sources, transforms and quality rules are untouched:
    assert [source["name"] for source in saved["pipeline"]["sources"]] == \
        original_source_names
    assert len(saved["pipeline"]["transforms"]) == 5
    etl.validate_config(etl.load_config(config_file), config_file)


def test_added_destination_is_never_executed_and_file_not_created(
        monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    _add_duckdb_destination(at)
    assert not at.exception
    # adding a destination never creates the underlying file:
    assert not (config_file.parent / "outputs" / "reporting.duckdb").exists()


def test_removing_a_destination_requires_confirmation(monkeypatch, config_file):
    at = _run_page(monkeypatch, config_file)
    _add_duckdb_destination(at)
    at.run()
    # two destinations now: the removal button stays disabled until the
    # explicit confirmation checkbox is ticked.
    remove_button = at.button(key="dest_remove_0_postgres_destination")
    assert remove_button.disabled is True
    at.checkbox(key="dest_remove_confirm_0_postgres_destination").check()
    at.run()
    at.button(key="dest_remove_0_postgres_destination").click()
    at.run()
    assert not at.exception

    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    targets = saved["pipeline"]["targets"]
    assert [target["name"] for target in targets] == ["duckdb_reporting"]
    etl.validate_config(etl.load_config(config_file), config_file)


def test_saving_multi_target_yaml_preserves_every_destination(
        monkeypatch, config_file):
    """A 'targets' pipeline round-trips through the page: editing ONE
    destination leaves the other destinations untouched."""
    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["targets"] = [
        {"name": "postgres_analytics", "type": "postgres",
         "dsn": "${POSTGRES_DSN}", "schema": "analytics",
         "table": "customers", "mode": "append",
         "column_mapping": {"id": "client_id"}},
        {"name": "parquet_archive", "type": "parquet",
         "path": "outputs/archive/customers.parquet", "mode": "overwrite"},
    ]
    del doc["pipeline"]["target"]
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")

    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    # edit only the FIRST destination's table:
    at.text_input(key="dest_edit_0_postgres_analytics_table").set_value(
        "dim_customers")
    at.run()
    at.checkbox(key="dest_edit_confirm_0_postgres_analytics").check()
    at.run()
    at.button(key="dest_edit_save_0_postgres_analytics").click()
    at.run()
    assert not at.exception

    saved = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    targets = saved["pipeline"]["targets"]
    assert targets[0]["table"] == "dim_customers"
    assert targets[0]["column_mapping"] == {"id": "client_id"}  # preserved
    assert targets[0]["dsn"] == "${POSTGRES_DSN}"
    # the second destination is untouched:
    assert targets[1] == {"name": "parquet_archive", "type": "parquet",
                          "path": "outputs/archive/customers.parquet",
                          "mode": "overwrite"}
    etl.validate_config(etl.load_config(config_file), config_file)


def test_multi_target_page_shows_every_destination_editor(
        monkeypatch, config_file):
    doc = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    doc["pipeline"]["targets"] = [
        {"name": "postgres_analytics", "type": "postgres",
         "dsn": "${POSTGRES_DSN}", "table": "customers", "mode": "append"},
        {"name": "parquet_archive", "type": "parquet",
         "path": "outputs/archive/customers.parquet", "mode": "overwrite"},
    ]
    del doc["pipeline"]["target"]
    config_file.write_text(yaml.safe_dump(doc), encoding="utf-8")

    at = _run_page(monkeypatch, config_file)
    assert not at.exception
    body = _visible_text(at)
    assert "postgres_analytics" in body
    assert "parquet_archive" in body
    text_keys = {widget.key for widget in at.text_input}
    assert "dest_edit_name_0_postgres_analytics" in text_keys
    assert "dest_edit_name_1_parquet_archive" in text_keys
    # no DSN value is ever displayed:
    assert "postgresql+psycopg2://u:p@localhost" not in body
