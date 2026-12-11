"""Phase 4 Stage 3 tests: the metadata-driven Connections page.

The Connections page replaces the former Data Sources navigation
experience. These tests verify its Stage 3 promises:

- source and destination forms are GENERATED from the Phase 3 connector
  metadata (``core/discovery``) - a newly registered connector appears
  without any UI change;
- required, optional, sensitive and advanced fields are distinguished
  exactly as the metadata declares them;
- connector capabilities are displayed exactly as advertised;
- connection testing is offered ONLY where the connector really
  implements ``test_connection`` (the SQLite destination is exercised
  explicitly, including the never-creates guarantee);
- source previews are bounded and strictly read-only through the
  existing connector ``preview`` contract (never a user query);
- secrets are masked and failures are sanitized;
- configuration changes persist through ``config_service`` with the
  authoritative ``etl.validate_config`` and respect the ACTIVE project
  context;
- the former file-exploration workflows still work inside the page.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import config_service  # noqa: E402
import etl  # noqa: E402
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS  # noqa: E402
from core.discovery import (  # noqa: E402
    component_config_schema,
    describe_component,
)
from ui.pages import connections as connections_page  # noqa: E402


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def _flatten(block):
    children = getattr(block, "children", None)
    items = (list(children.values()) if hasattr(children, "values")
             else (children or []))
    for child in items:
        if hasattr(child, "children"):
            yield from _flatten(child)
        else:
            yield child


def _body(at) -> str:
    """Text of the rendered page (values, labels and placeholders)."""
    parts = []
    for element in _flatten(at.main):
        parts.append(str(getattr(element, "value", "")))
        parts.append(str(getattr(element, "label", "")))
        parts.append(str(getattr(element, "placeholder", "")))
        parts.append(str(getattr(element, "help", "")))
    return " ".join(parts)


def _run_connections_page(monkeypatch, config_path,
                          timeout: int = 120) -> AppTest:
    """Render the Connections page against ONE active configuration."""
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401  (AppTest.from_function has no globals)
        app.render_connections_page()

    at = AppTest.from_function(page_under_test, default_timeout=timeout)
    at.run()
    return at


@pytest.fixture
def connections_dir(tmp_path: Path) -> Path:
    """A small single-pipeline project: one CSV source, one SQLite target."""
    (tmp_path / "clients.csv").write_text(
        "id,nom\n1,Ali\n2,Sarah\n3,David Lee\n", encoding="utf-8")
    (tmp_path / "config.yaml").write_text(
        "pipeline:\n"
        "  name: connections_stage3\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ','\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: sqlite\n"
        "    path: out.db\n"
        "    table: integrated\n"
        "    mode: append\n",
        encoding="utf-8")
    return tmp_path


# --------------------------------------------------------------------------- #
# 1 + 2: metadata-driven source and destination forms
# --------------------------------------------------------------------------- #


def test_source_form_schemas_come_from_the_discovery_layer():
    """The forms are generated from ``core.discovery`` - no second metadata."""
    for identifier in SOURCE_CONNECTORS:
        schema = connections_page._form_schema("source", identifier)
        assert schema == component_config_schema("source", identifier)
        assert schema, f"{identifier}: the discovery schema must not be empty"
        # Labels come from the connector metadata, not from the UI:
        for field in schema:
            assert field["label"], f"{identifier}/{field['key']}: no label"


def test_destination_form_schemas_come_from_the_discovery_layer():
    for identifier in DESTINATION_CONNECTORS:
        schema = connections_page._form_schema("destination", identifier)
        assert schema == component_config_schema("destination", identifier)
    # Concrete example: the SQLite destination form fields (from metadata,
    # in the connector's declared order).
    keys = [field["key"] for field in
            connections_page._form_schema("destination", "sqlite")]
    assert keys == ["path", "table", "mode", "create_if_missing",
                    "column_mapping", "allow_empty_refresh", "key_columns",
                    "duplicate_keys_policy"]


def test_form_values_build_the_yaml_shape_from_metadata():
    """env_var -> ${VAR}, defaults from metadata, ints as ints."""
    metadata = describe_component("source", "mysql")
    schema = connections_page._form_schema("source", "mysql")
    values = connections_page.initial_form_values(schema, None, metadata)
    entry, errors = connections_page.build_entry_from_form(
        "source", "mysql", schema,
        {"dsn": "MYSQL_DSN", "query": "SELECT id, nom FROM clients",
         "string_columns": ""},
        name_value="clients_mysql")
    assert errors == []
    assert entry == {"type": "mysql", "name": "clients_mysql",
                     "dsn": "${MYSQL_DSN}",
                     "query": "SELECT id, nom FROM clients"}
    # The prefill is credential-safe: env-var fields start EMPTY.
    assert values["dsn"] == ""

    excel_schema = connections_page._form_schema("source", "excel")
    excel_meta = describe_component("source", "excel")
    initial = connections_page.initial_form_values(excel_schema, None,
                                                   excel_meta)
    entry, errors = connections_page.build_entry_from_form(
        "source", "excel", excel_schema,
        {"path": "w.xlsx", "sheet_name": "", "sheet_index": "1",
         "header": "0", "string_columns": ""},
        name_value="w_excel")
    assert errors == []
    assert entry["sheet_index"] == 1 and entry["header"] == 0


def test_newly_registered_connector_appears_without_ui_changes(
        monkeypatch, connections_dir):
    """A new registry entry shows up on the page - no hardcoded forms."""
    from connectors.base import SourceConnector

    class FakeCsvSourceConnector(SourceConnector):
        type_name = "fakecsv"
        display_name = "FakeCSV"
        description = "A connector registered ONLY by this test."
        explorer_kind = None
        required_options = frozenset({"path"})
        optional_options = frozenset({"sep"})
        config_form = (
            {"key": "path", "label": "Fake file path", "kind": "path",
             "help": "Where the fake file lives."},
            {"key": "sep", "label": "Fake separator", "kind": "text",
             "default": ";", "help": "Fake separator help."},
        )

        def extract(self, source):  # pragma: no cover - never executed here
            raise AssertionError("the page must never extract")

        def get_metadata(self, source):  # pragma: no cover - never executed
            raise AssertionError("the page must not inspect the fake source")

        def preview(self, source, limit=10):  # pragma: no cover - never runs
            raise AssertionError("the page must not preview the fake source")

    monkeypatch.setitem(SOURCE_CONNECTORS, "fakecsv", FakeCsvSourceConnector)
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    assert not at.exception
    body = _body(at)
    # The catalog entry and the add-form choice are metadata-driven:
    assert "A connector registered ONLY by this test." in body
    add_type = [box for box in at.selectbox
                if box.key == "conn_src_add_type"]
    assert add_type, "the add-a-source type selector must exist"
    # AppTest reports the FORMATTED labels (format_func) - the choice comes
    # from the registry, not a hardcoded list:
    assert "FakeCSV (fakecsv)" in add_type[0].options
    # Selecting it generates the form from ITS config_form declaration:
    add_type[0].set_value("FakeCSV (fakecsv)").run()
    assert not at.exception
    body = _body(at)
    assert "Fake file path" in body
    assert "Fake separator" in body


# --------------------------------------------------------------------------- #
# 3: required, optional, sensitive and advanced fields
# --------------------------------------------------------------------------- #


def test_advanced_and_required_fields_follow_the_metadata(connections_dir,
                                                          monkeypatch):
    main, advanced = connections_page.split_config_fields(
        connections_page._form_schema("destination", "sqlite"))
    assert [field["key"] for field in advanced] == \
        ["allow_empty_refresh", "duplicate_keys_policy"]
    assert {field["key"] for field in advanced if field.get("required")} == \
        set()

    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    assert not at.exception
    body = _body(at)
    # Required fields are marked with '*' (CSV 'path' is required):
    assert "File path *" in body
    # Optional fields are NOT marked (CSV 'separator' is optional):
    assert "Separator *" not in body

    # Advanced settings live in their own expander (SQLite destination):
    role = [radio for radio in at.radio if radio.key == "conn_role_selection"]
    role[0].set_value("Destinations").run()
    assert not at.exception
    body = _body(at)
    assert "Allow empty refresh" in body
    assert "Duplicate keys policy" in body
    # The advanced switches are rendered under the destination's manager:
    assert any("allow_empty_refresh" in str(box.key) for box in at.checkbox)
    assert any("duplicate_keys_policy" in str(box.key)
               for box in at.text_input)


def test_sensitive_env_var_fields_never_prefill_values(connections_dir,
                                                       monkeypatch):
    """The MySQL DSN stays an env-var reference; the value never echoes."""
    (connections_dir / "config.yaml").write_text(
        "pipeline:\n"
        "  name: connections_stage3\n"
        "  sources:\n"
        "    - name: clients_mysql\n"
        "      type: mysql\n"
        "      dsn: \"${SMARTETL_TEST_DSN}\"\n"
        "      query: \"SELECT id, nom FROM clients\"\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: sqlite\n"
        "    path: out.db\n"
        "    table: integrated\n"
        "    mode: append\n",
        encoding="utf-8")
    monkeypatch.setenv("SMARTETL_TEST_DSN",
                       "mysql+pymysql://etl_user:super_secret_password@"
                       "127.0.0.1:1/db")
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    assert not at.exception
    body = _body(at)
    assert "super_secret_password" not in body
    assert "mysql+pymysql://etl_user" not in body


def test_sensitive_non_env_var_field_left_blank_keeps_its_value():
    """A masked sensitive field never echoes; blank = keep configured."""
    schema = [{"key": "token", "label": "API token", "kind": "text",
               "sensitive": True, "help": "A credential held in the YAML."}]
    entry, errors = connections_page.build_entry_from_form(
        "source", "tokenized", schema, {"token": ""},
        name_value="t", current_entry={"type": "tokenized",
                                       "name": "t", "token": "sk-configured"},
        sensitive_keys={"token"})
    assert errors == []
    assert entry["token"] == "sk-configured"
    # And a typed value replaces it:
    entry, errors = connections_page.build_entry_from_form(
        "source", "tokenized", schema, {"token": "sk-new"},
        name_value="t", current_entry={"type": "tokenized",
                                       "name": "t", "token": "sk-configured"},
        sensitive_keys={"token"})
    assert errors == [] and entry["token"] == "sk-new"


# --------------------------------------------------------------------------- #
# 4: connector capability display
# --------------------------------------------------------------------------- #


def test_capabilities_are_shown_exactly_as_advertised(connections_dir,
                                                     monkeypatch):
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    assert not at.exception
    body = _body(at)
    assert "Capabilities advertised by this connector:" in body
    assert "schema_discovery" in body
    assert "incremental_extraction" in body          # mysql/csv metadata
    assert "Batching limitation:" in body            # honest limitations

    # Nothing is advertised beyond the metadata: the page capability lines
    # per connector come verbatim from ``capability_descriptions``.
    for entry in (describe_component("source", "csv"),
                  describe_component("source", "excel")):
        for capability in entry["capabilities"]:
            assert entry["capability_descriptions"][capability]


def test_destination_roles_show_load_modes_and_limitations(connections_dir,
                                                           monkeypatch):
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    role = [radio for radio in at.radio if radio.key == "conn_role_selection"]
    assert role, "the Sources/Destinations role switch must exist"
    role[0].set_value("Destinations").run()
    assert not at.exception
    body = _body(at)
    assert "REGISTERED DESTINATION CONNECTORS" in body
    assert "Load modes:" in body
    assert "Default load mode:" in body
    assert "transaction_support" in body             # sqlite destination
    # The parquet destination does NOT advertise transaction support:
    parquet = describe_component("destination", "parquet")
    assert "transaction_support" not in parquet["capabilities"]


# --------------------------------------------------------------------------- #
# 5: connection-test capability gating
# --------------------------------------------------------------------------- #


def test_connection_test_is_gated_on_the_real_connector(monkeypatch):
    """The page never assumes the operation - it checks the connector."""
    assert connections_page.supports_connection_test("destination",
                                                     "sqlite") is True
    assert connections_page.supports_connection_test("source", "csv") is True
    assert connections_page.supports_connection_test("source",
                                                     "not_registered") is False

    # A connector WITHOUT test_connection gets no test action:
    monkeypatch.setattr(app, "get_destination_connector",
                        lambda name: object(), raising=False)
    import ui.services.registry as registry
    monkeypatch.setattr(registry, "get_destination_connector",
                        lambda name: object())
    assert connections_page.supports_connection_test("destination",
                                                     "sqlite") is False


def test_destination_without_test_connection_shows_honest_caption(
        connections_dir, monkeypatch):
    import ui.services.registry as registry
    monkeypatch.setattr(registry, "get_destination_connector",
                        lambda name: object())
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    role = [radio for radio in at.radio if radio.key == "conn_role_selection"]
    role[0].set_value("Destinations").run()
    assert not at.exception
    body = _body(at)
    assert "does not implement a connection test" in body


# --------------------------------------------------------------------------- #
# 6: SQLite destination behavior (test_connection without side effects)
# --------------------------------------------------------------------------- #


def test_sqlite_destination_test_never_creates_a_missing_file(connections_dir,
                                                              monkeypatch):
    assert not (connections_dir / "out.db").exists()
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    role = [radio for radio in at.radio if radio.key == "conn_role_selection"]
    role[0].set_value("Destinations").run()
    button = [b for b in at.button
              if b.key == "conn_dst_edit_destination_1_test"]
    assert button, "the sqlite destination test action must be offered"
    button[0].click().run()
    assert not at.exception
    body = _body(at)
    assert "not available" in body
    assert "does not exist" in body
    # The test is strictly read-only: it never created the file.
    assert not (connections_dir / "out.db").exists()


def test_sqlite_destination_test_reports_an_existing_file_as_available(
        connections_dir, monkeypatch):
    connection = sqlite3.connect(connections_dir / "out.db")
    try:
        connection.execute("CREATE TABLE integrated (id INTEGER)")
        connection.commit()
    finally:
        connection.close()
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    role = [radio for radio in at.radio if radio.key == "conn_role_selection"]
    role[0].set_value("Destinations").run()
    button = [b for b in at.button
              if b.key == "conn_dst_edit_destination_1_test"]
    button[0].click().run()
    assert not at.exception
    assert "Destination available." in _body(at)


# --------------------------------------------------------------------------- #
# 7: safe, bounded source preview
# --------------------------------------------------------------------------- #


def test_source_preview_is_bounded_and_read_only(connections_dir,
                                                 monkeypatch):
    real_csv_class = SOURCE_CONNECTORS["csv"]
    calls: list[dict] = []

    class _Spy(real_csv_class):
        def extract(self, source):  # pragma: no cover - must never run
            calls.append({"stage": "extract"})
            raise AssertionError("preview must never extract")

        def preview(self, source, limit=10):
            calls.append({"stage": "preview", "limit": limit})
            return pd.DataFrame({"id": [1], "nom": ["Ali"]})

    monkeypatch.setitem(SOURCE_CONNECTORS, "csv", _Spy)
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    assert not at.exception
    # The preserved file explorer already previewed through the connector
    # (bounded by ITS contract); the page must never have extracted:
    assert calls and all(call["stage"] == "preview" for call in calls)

    button = [b for b in at.button
              if b.key == "conn_src_edit_clients_csv_preview"]
    assert button, "the preview action must be offered for csv sources"
    button[0].click().run()
    assert not at.exception
    body = _body(at)
    assert "Read-only preview" in body
    assert "Ali" in body                     # a real record, from the connector
    assert not any(call["stage"] == "extract" for call in calls)
    # The management preview used the page's smallest bound by default
    # (the preserved explorer previews with ITS OWN limit of 10):
    assert any(call["limit"] == 5 for call in calls)

    # The limit selectbox offers ONLY the bounded choices of the page:
    limit_box = [box for box in at.selectbox
                 if box.key == "conn_src_edit_clients_csv_preview_limit"]
    assert limit_box, "the preview limit selector must exist"
    assert [str(option) for option in limit_box[0].options] == \
        ["5", "10", "20", "50"]
    limit_box[0].set_value(limit_box[0].options[2]).run()
    button = [b for b in at.button
              if b.key == "conn_src_edit_clients_csv_preview"]
    button[0].click().run()
    assert calls[-1]["stage"] == "preview"
    assert any(call["limit"] == 20 for call in calls)
    assert not any(call["stage"] == "extract" for call in calls)


def test_preview_of_a_broken_source_reports_a_sanitized_error(connections_dir,
                                                              monkeypatch):
    (connections_dir / "clients.csv").write_text(
        "id,nom\n1,\"unterminated\n", encoding="utf-8")
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    button = [b for b in at.button
              if b.key == "conn_src_edit_clients_csv_preview"]
    button[0].click().run()
    assert not at.exception
    assert "could not be parsed" in _body(at).lower() or \
        "read-only preview" not in _body(at)


# --------------------------------------------------------------------------- #
# 8: secret masking and sanitized failures
# --------------------------------------------------------------------------- #


def test_failed_connection_test_is_sanitized_and_masked(connections_dir,
                                                       monkeypatch):
    (connections_dir / "config.yaml").write_text(
        "pipeline:\n"
        "  name: connections_stage3\n"
        "  sources:\n"
        "    - name: clients_mysql\n"
        "      type: mysql\n"
        "      dsn: \"${SMARTETL_TEST_DSN}\"\n"
        "      query: \"SELECT id, nom FROM clients\"\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: sqlite\n"
        "    path: out.db\n"
        "    table: integrated\n"
        "    mode: append\n",
        encoding="utf-8")
    monkeypatch.setenv("SMARTETL_TEST_DSN",
                       "mysql+pymysql://etl_user:super_secret_password@"
                       "127.0.0.1:1/db")
    at = _run_connections_page(monkeypatch, connections_dir / "config.yaml")
    button = [b for b in at.button
              if b.key == "conn_src_edit_clients_mysql_test"]
    assert button, "the mysql source test action must be offered"
    button[0].click().run()
    assert not at.exception
    body = _body(at)
    assert "not available" in body
    assert "super_secret_password" not in body
    assert "mysql+pymysql://etl_user" not in body


# --------------------------------------------------------------------------- #
# 9: configuration persistence and validation
# --------------------------------------------------------------------------- #


def test_add_source_persists_through_the_configuration_service(
        connections_dir, monkeypatch):
    config_path = connections_dir / "config.yaml"
    at = _run_connections_page(monkeypatch, config_path)

    name_field = [box for box in at.text_input
                  if box.key == "conn_src_add_name"]
    path_field = [box for box in at.text_input
                  if box.key == "conn_src_add_path"]
    assert name_field and path_field
    name_field[0].set_value("clients_copy")
    path_field[0].set_value("clients.csv")
    save_button = [b for b in at.button if b.key == "conn_src_add_save"]
    assert save_button
    save_button[0].click().run()
    assert not at.exception

    document = config_service.load_document(config_path)
    names = [str(source.get("name"))
             for source in config_service.get_sources(document)]
    assert "clients_copy" in names
    new_source = next(source for source in config_service.get_sources(document)
                      if str(source.get("name")) == "clients_copy")
    assert str(new_source.get("type")) == "csv"
    assert str(new_source.get("path")) == "clients.csv"
    # The saved file passes the AUTHORITATIVE validation (raises on error):
    etl.validate_config(etl.load_config(config_path), config_path)
    # A timestamped backup of the previous configuration exists:
    backups = list((connections_dir / "backups").glob("config.yaml.backup-*"))
    assert backups, "the service must back up the previous configuration"


def test_invalid_add_is_refused_and_nothing_is_written(connections_dir,
                                                       monkeypatch):
    config_path = connections_dir / "config.yaml"
    before = config_path.read_bytes()
    at = _run_connections_page(monkeypatch, config_path)
    # No name -> the page refuses (a source needs a non-empty name):
    save_button = [b for b in at.button if b.key == "conn_src_add_save"]
    save_button[0].click().run()
    assert not at.exception
    body = _body(at)
    assert "does not pass validation" in body or \
        "could not be converted" in body or "needs a non-empty name" in body
    assert config_path.read_bytes() == before


def test_add_second_destination_converts_to_the_targets_list(
        connections_dir, monkeypatch):
    config_path = connections_dir / "config.yaml"
    (connections_dir / "out.parquet").touch()
    at = _run_connections_page(monkeypatch, config_path)
    role = [radio for radio in at.radio if radio.key == "conn_role_selection"]
    role[0].set_value("Destinations").run()

    add_type = [box for box in at.selectbox if box.key == "conn_dst_add_type"]
    assert add_type
    add_type[0].set_value("parquet").run()
    path_field = [box for box in at.text_input if box.key == "conn_dst_add_path"]
    name_field = [box for box in at.text_input if box.key == "conn_dst_add_name"]
    path_field[0].set_value("out.parquet")
    name_field[0].set_value("parquet_out")
    save_button = [b for b in at.button if b.key == "conn_dst_add_save"]
    save_button[0].click().run()
    assert not at.exception

    document = config_service.load_document(config_path)
    targets = config_service.get_targets(document)
    assert config_service.uses_targets_list(document)
    assert len(targets) == 2
    assert sorted(str(target.get("name")) for target in targets) == \
        ["parquet_out", "sqlite_destination"]
    assert sorted(str(target.get("type")) for target in targets) == \
        ["parquet", "sqlite"]
    # The saved file passes the AUTHORITATIVE validation (raises on error):
    etl.validate_config(etl.load_config(config_path), config_path)


# --------------------------------------------------------------------------- #
# 10: active project context
# --------------------------------------------------------------------------- #


def test_edits_target_the_active_configuration_only(connections_dir,
                                                    monkeypatch):
    """The page edits the ACTIVE configuration - never the default one."""
    config_path = connections_dir / "config.yaml"
    default_path = Path(app.CONFIG_PATH)
    default_before = default_path.read_bytes()
    at = _run_connections_page(monkeypatch, config_path)
    name_field = [box for box in at.text_input if box.key == "conn_src_add_name"]
    path_field = [box for box in at.text_input if box.key == "conn_src_add_path"]
    name_field[0].set_value("active_context_source")
    path_field[0].set_value("clients.csv")
    save_button = [b for b in at.button if b.key == "conn_src_add_save"]
    save_button[0].click().run()
    assert not at.exception
    document = config_service.load_document(config_path)
    assert "active_context_source" in [str(source.get("name")) for source
                                       in config_service.get_sources(document)]
    # The default configuration file was never touched:
    assert default_path.read_bytes() == default_before


# --------------------------------------------------------------------------- #
# 11: preservation of the existing file-exploration workflows
# --------------------------------------------------------------------------- #


def test_file_exploration_workflows_are_preserved(tmp_path, monkeypatch):
    (tmp_path / "clients.csv").write_text("id,nom\n1,Ali\n2,Sarah\n",
                                          encoding="utf-8")
    with pd.ExcelWriter(tmp_path / "employees.xlsx",
                        engine="openpyxl") as writer:
        pd.DataFrame({"emp_id": [7, 8],
                      "emp_name": ["Nadia", "Karim"]}).to_excel(
            writer, sheet_name="Staff", index=False)
    pd.DataFrame({"product": ["desk", "chair"],
                  "price": [120.0, 45.5]}).to_parquet(
        tmp_path / "products.parquet", engine="pyarrow", index=False)
    (tmp_path / "config.yaml").write_text(
        "pipeline:\n"
        "  name: connections_stage3\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "    - name: employees_excel\n"
        "      type: excel\n"
        "      path: employees.xlsx\n"
        "      sheet_name: Staff\n"
        "    - name: products_parquet\n"
        "      type: parquet\n"
        "      path: products.parquet\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: sqlite\n"
        "    path: out.db\n"
        "    table: integrated\n"
        "    mode: append\n",
        encoding="utf-8")
    at = _run_connections_page(monkeypatch, tmp_path / "config.yaml")
    assert not at.exception
    body = _body(at)
    # The former Data Sources explorers are preserved inside the page:
    assert "EXPLORE CONFIGURED SOURCES" in body
    assert "Refresh metadata" in body
    assert "CSV files" in body
    assert "Excel workbooks" in body
    assert "Parquet files" in body
    assert "Staff" in body                      # selected Excel sheet
    assert "strictly read-only" in body
    assert "Ali" in body                        # CSV preview through connector
