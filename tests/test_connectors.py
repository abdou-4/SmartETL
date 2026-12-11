"""Connector architecture contract tests (Phase 3.1).

These tests pin down the contracts the whole project now relies on:

- the registries resolve connectors by type and reject unknown types,
- every connector validates and normalizes its own configuration,
- metadata, previews and extraction results have a consistent structure,
- the PostgreSQL connector declares and really implements append + refresh,
- registering a NEW connector type is enough for validate-config, the
  profiler and the interface to accept it (no engine rewrite),
- the existing CSV / MySQL / PostgreSQL behaviour is unchanged.

No real MySQL or PostgreSQL server is needed: CSV fixtures are temporary
files, MySQL is mocked at the connector boundary and the destination tests
run against SQLite (same SQLAlchemy Core behaviour as the Phase 1.6 tests).
"""

import contextlib
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        ConfigError, DestinationConnector, ExtractionResult,
                        LoadResult, SourceConnector, SourceMetadata,
                        destination_type_names, get_destination_connector,
                        get_source_connector, register_destination,
                        register_source, source_type_names)  # noqa: E402
from connectors.base import ExtractError, LoadError  # noqa: E402
from connectors import mysql_source as mysql_module  # noqa: E402


# --------------------------------------------------------------------------- #
# Small helpers and fakes
# --------------------------------------------------------------------------- #


class _FakeEngine:
    """Minimal SQLAlchemy engine stand-in that records disposal."""

    def __init__(self, dsn: str):
        self.dsn = dsn
        self.disposed = False

    def connect(self):
        return contextlib.nullcontext(object())

    def dispose(self):
        self.disposed = True


class _FakeApiConnector(SourceConnector):
    """A minimal source connector, as a future phase would add one."""

    type_name = "fakeapi"
    display_name = "FakeAPI"
    description = "Read records from a hypothetical local API."
    explorer_kind = None
    required_options = frozenset({"endpoint"})
    optional_options: frozenset = frozenset()

    def extract(self, source: dict) -> ExtractionResult:
        return ExtractionResult(pd.DataFrame({"value": [42]}),
                                str(source.get("name", "")), self.type_name)

    def get_metadata(self, source: dict) -> SourceMetadata:
        return SourceMetadata(str(source.get("name", "")), self.type_name,
                              True, extra={"endpoint":
                                           source.get("endpoint")})

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        return pd.DataFrame({"value": [42]}).head(limit)

    def describe_for_display(self, source: dict) -> dict:
        return {"endpoint": str(source.get("endpoint", ""))}


class _SimpleDestination(DestinationConnector):
    """A destination that deliberately supports only 'append'."""

    type_name = "simplefile"
    display_name = "SimpleFile"
    supported_load_modes = frozenset({"append"})

    def test_connection(self, target):
        return {"available": True, "error": None}

    def inspect_destination(self, target):
        return {"connected": True, "tables": [], "error": None}

    def load(self, dataframe, target, mode):
        raise NotImplementedError


@pytest.fixture
def csv_file(tmp_path: Path) -> Path:
    path = tmp_path / "clients.csv"
    path.write_text("id;nom\n1;Ali\n2;Sarah\n", encoding="utf-8")
    return path


@pytest.fixture
def sqlite_destination(tmp_path: Path) -> dict:
    """A prepared SQLite 'destination': dim_clients with a real primary key
    and 2 rows (a primary key is needed so a duplicate insert genuinely
    fails, exactly like the PostgreSQL tests)."""
    dsn = f"sqlite:///{tmp_path / 'dest.sqlite'}"
    engine = create_engine(dsn)
    with engine.begin() as connection:
        connection.execute(text(
            "CREATE TABLE dim_clients (id INTEGER PRIMARY KEY, nom TEXT)"))
        connection.execute(text(
            "INSERT INTO dim_clients (id, nom) VALUES (1, 'Ali'), "
            "(2, 'Sarah')"))
    engine.dispose()
    return {"type": "postgres", "dsn": dsn, "table": "dim_clients",
            "mode": "append"}


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #


def test_registry_resolves_the_shipped_connectors():
    csv_connector = get_source_connector("csv")
    mysql_connector = get_source_connector("mysql")
    assert csv_connector.type_name == "csv"
    assert mysql_connector.type_name == "mysql"
    assert get_destination_connector("postgres").type_name == "postgres"
    # Phase 3.2 plus MongoDB: every supported source is registry-driven.
    assert source_type_names() == ("csv", "excel", "json", "mongodb", "mysql",
                                   "parquet", "postgres", "sqlite")
    # Phase 3.3: PostgreSQL, SQLite, DuckDB and Parquet destinations.
    assert destination_type_names() == ("duckdb", "parquet", "postgres",
                                        "sqlite")
    for type_name in source_type_names():
        connector = get_source_connector(type_name)
        assert connector.type_name == type_name
        assert connector.display_name
        assert connector.description
        assert connector.required_options or type_name in {"csv"}


def test_unknown_source_type_lists_the_registered_types():
    with pytest.raises(ConfigError) as excinfo:
        get_source_connector("oracle")
    assert "Unknown source type 'oracle'" in str(excinfo.value)
    assert "csv" in str(excinfo.value) and "mysql" in str(excinfo.value)


def test_unknown_destination_type_is_rejected():
    with pytest.raises(ConfigError, match="Unknown destination type 'bigquery'"):
        get_destination_connector("bigquery")
    # 'duckdb' became a REGISTERED destination in Phase 3.3.
    assert get_destination_connector("duckdb").type_name == "duckdb"


def test_connectors_are_stateless_instances():
    # Two lookups return two independent instances - no shared mutable state.
    first = get_source_connector("csv")
    second = get_source_connector("csv")
    assert first is not second
    first.cleanup()  # contract: always safe to call, releases nothing here
    second.cleanup()


def test_double_registration_of_a_different_class_is_rejected():
    class _Other(SourceConnector):
        type_name = "csv"

    with pytest.raises(ValueError, match="already registered"):
        register_source(_Other)
    # The registry still holds the real connector.
    assert SOURCE_CONNECTORS["csv"].type_name == "csv"


def test_registration_without_a_type_name_is_rejected():
    class _Anonymous(SourceConnector):
        pass

    with pytest.raises(ValueError, match="no type_name"):
        register_source(_Anonymous)


def test_register_can_be_used_as_a_decorator():
    class _Decorated(SourceConnector):
        type_name = "decorated_test_only"

    class _DecoratedDestination(DestinationConnector):
        type_name = "decorated_dest_test_only"

        def test_connection(self, target):
            return {"available": True, "error": None}

        def inspect_destination(self, target):
            return {"connected": True, "tables": [], "error": None}

        def load(self, dataframe, target, mode):
            raise NotImplementedError

    assert register_source(_Decorated) is _Decorated
    assert SOURCE_CONNECTORS["decorated_test_only"] is _Decorated
    del SOURCE_CONNECTORS["decorated_test_only"]  # clean up
    assert register_destination(_DecoratedDestination) is _DecoratedDestination
    assert DESTINATION_CONNECTORS["decorated_dest_test_only"] \
        is _DecoratedDestination
    del DESTINATION_CONNECTORS["decorated_dest_test_only"]  # clean up


# --------------------------------------------------------------------------- #
# Source connector configuration validation
# --------------------------------------------------------------------------- #


def test_connector_option_contracts():
    csv_connector = get_source_connector("csv")
    mysql_connector = get_source_connector("mysql")
    assert csv_connector.required_options == frozenset({"path"})
    # Phase A: every source connector accepts the documented optional
    # 'string_columns' option (explicit business-key preservation).
    assert csv_connector.optional_options == frozenset(
        {"separator", "string_columns"})
    assert mysql_connector.required_options == frozenset({"dsn", "query"})
    for type_name in source_type_names():
        connector = get_source_connector(type_name)
        assert "string_columns" in connector.optional_options, (
            f"the {type_name} source connector must declare the Phase A "
            f"'string_columns' option")


def test_missing_required_options_are_reported_by_validate_config():
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [
                               {"name": "no_path", "type": "csv"},
                               {"name": "no_dsn", "type": "mysql",
                                "query": "SELECT 1"},
                           ],
                           "target": {"type": "postgres", "dsn": "d", "table": "t"}}}
    with pytest.raises(etl.ConfigError) as excinfo:
        etl.validate_config(config, "config.yaml")
    message = str(excinfo.value)
    assert "'path' is required" in message
    assert "'dsn' is required" in message


def test_unknown_source_options_are_reported_by_validate_config():
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "s", "type": "csv",
                                        "path": "x.csv", "delimiter": ";"}],
                           "target": {"type": "postgres", "dsn": "d", "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="unknown option 'delimiter'"):
        etl.validate_config(config, "config.yaml")


def test_mysql_connector_rejects_non_select_and_select_star():
    connector = get_source_connector("mysql")
    errors = connector.validate_config(
        {"name": "m", "type": "mysql", "query": "DELETE FROM clients"})
    assert any("must be a SELECT statement" in error for error in errors)
    errors = connector.validate_config(
        {"name": "m", "type": "mysql", "query": "SELECT * FROM clients"})
    assert any("'SELECT *' is not allowed" in error for error in errors)
    assert connector.validate_config(
        {"name": "m", "type": "mysql",
         "query": "SELECT id FROM clients"}) == []


def test_unknown_type_in_the_yaml_lists_supported_types():
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "s", "type": "oracle"}],
                           "target": {"type": "postgres", "dsn": "d", "table": "t"}}}
    with pytest.raises(etl.ConfigError,
                       match="unsupported type 'oracle'.*csv, excel, json, mongodb, "
                             "mysql, parquet, postgres, sqlite"):
        etl.validate_config(config, "config.yaml")


# --------------------------------------------------------------------------- #
# Source connector normalization, metadata, preview, extraction
# --------------------------------------------------------------------------- #


def test_csv_connector_normalizes_the_path_and_separator(tmp_path):
    connector = get_source_connector("csv")
    normalized = connector.normalize_config(
        {"name": "c", "type": "csv", "path": "data/clients.csv"},
        base_dir=tmp_path)
    assert normalized["path"] == str(tmp_path / "data" / "clients.csv")
    assert normalized["separator"] == ","


def test_mysql_connector_normalizes_the_dsn_placeholder():
    connector = get_source_connector("mysql")
    expanded = connector.normalize_config(
        {"name": "m", "type": "mysql", "dsn": "${MYSQL_DSN}",
         "query": "SELECT 1"},
        expand=lambda value, context: "mysql+pymysql://expanded")
    assert expanded["dsn"] == "mysql+pymysql://expanded"


def test_csv_metadata_structure(csv_file):
    metadata = get_source_connector("csv").get_metadata(
        {"name": "clients", "type": "csv", "path": str(csv_file),
         "separator": ";"})
    assert isinstance(metadata, SourceMetadata)
    payload = metadata.as_dict()
    assert payload["source_name"] == "clients"
    assert payload["source_type"] == "csv"
    assert payload["available"] is True
    assert payload["error"] is None
    assert payload["columns"] == ["id", "nom"]
    assert payload["dtypes"] == ["int64", "object"]
    assert payload["record_count"] == 2
    assert payload["extra"]["separator"] == ";"


def test_missing_csv_file_is_metadata_not_an_exception(tmp_path):
    metadata = get_source_connector("csv").get_metadata(
        {"name": "gone", "type": "csv",
         "path": str(tmp_path / "deleted.csv")})
    assert metadata.available is False
    assert metadata.error and "not found" in metadata.error.lower()
    assert metadata.columns is None and metadata.record_count is None


def test_mysql_metadata_reports_an_offline_database_without_raising():
    connector = get_source_connector("mysql")
    metadata = connector.get_metadata(
        {"name": "m", "type": "mysql",
         "dsn": "mysql+pymysql://u:p@127.0.0.1:1/db",
         "query": "SELECT id FROM clients"})
    assert metadata.available is False
    assert metadata.error  # sanitized message, never a credential
    assert metadata.extra["query_tables"] == ["clients"]
    assert metadata.columns is None  # never faked for an offline database


def test_csv_test_connection_and_preview(csv_file):
    connector = get_source_connector("csv")
    available = connector.test_connection(
        {"name": "c", "type": "csv", "path": str(csv_file), "separator": ";"})
    assert available == {"available": True, "error": None}
    preview = connector.preview(
        {"name": "c", "type": "csv", "path": str(csv_file), "separator": ";"},
        limit=1)
    assert len(preview) == 1 and list(preview.columns) == ["id", "nom"]


def test_mysql_test_connection_is_offline_without_a_server():
    connector = get_source_connector("mysql")
    status = connector.test_connection(
        {"name": "m", "type": "mysql",
         "dsn": "mysql+pymysql://u:p@127.0.0.1:1/db", "query": "SELECT 1"})
    assert status["available"] is False
    assert status["error"]


def test_extraction_result_structure(csv_file):
    connector = get_source_connector("csv")
    result = connector.extract({"name": "clients", "type": "csv",
                                "path": str(csv_file), "separator": ";"})
    assert isinstance(result, ExtractionResult)
    assert result.record_count == 2
    assert list(result.frame.columns) == ["id", "nom"]
    assert result.source_name == "clients"
    assert result.source_type == "csv"
    assert result.duration_s >= 0.0


def test_etl_extract_functions_keep_working(csv_file):
    # Backward compatibility: the engine module still exposes the same
    # functions with the same behaviour (they are the connector modules').
    frame = etl.extract_csv(csv_file, ";")
    assert list(frame.columns) == ["id", "nom"]
    with pytest.raises(ExtractError, match="CSV file not found"):
        etl.extract_csv(csv_file.parent / "nope.csv", ";")


def test_mysql_connector_disposes_the_engine_even_on_failure(monkeypatch):
    engines: list[_FakeEngine] = []

    def fake_create_engine(dsn: str) -> _FakeEngine:
        engine = _FakeEngine(dsn)
        engines.append(engine)
        return engine

    monkeypatch.setattr(mysql_module, "create_engine", fake_create_engine)
    monkeypatch.setattr(mysql_module.pd, "read_sql_query",
                        lambda *args, **kwargs: pd.DataFrame({"id": [1, 2]}))
    connector = get_source_connector("mysql")
    result = connector.extract(
        {"name": "m", "type": "mysql", "dsn": "mysql+pymysql://u:p@db/db",
         "query": "SELECT id FROM clients"})
    assert result.record_count == 2
    assert engines[0].disposed is True  # resource cleanup after success

    def failing_read(*args, **kwargs):
        raise SQLAlchemyError("connection lost")

    monkeypatch.setattr(mysql_module.pd, "read_sql_query", failing_read)
    with pytest.raises(ExtractError, match="MySQL query failed"):
        connector.extract(
            {"name": "m", "type": "mysql", "dsn": "mysql+pymysql://u:p@db/db",
             "query": "SELECT id FROM clients"})
    assert engines[-1].disposed is True  # ... and after a failure too


# --------------------------------------------------------------------------- #
# Destination connector
# --------------------------------------------------------------------------- #


def test_postgres_connector_declares_append_refresh_and_upsert():
    connector = get_destination_connector("postgres")
    # Phase 3.4 added 'upsert' as a third declared mode of PostgreSQL.
    assert connector.supported_load_modes == \
        frozenset({"append", "refresh", "upsert"})


def test_destination_validation_reports_unsupported_mode_and_options():
    connector = get_destination_connector("postgres")
    # 'overwrite' is a Parquet-only mode: the PostgreSQL destination has
    # never declared it.
    errors = connector.validate_config({"mode": "overwrite"})
    assert any("'target.mode': unsupported value 'overwrite'" in error
               for error in errors)
    errors = connector.validate_config(
        {"mode": "append", "allow_empty_refresh": "yes"})
    assert any("'target.allow_empty_refresh' must be a boolean" in error
               for error in errors)
    errors = connector.validate_config(
        {"mode": "append", "column_mapping": ["id"]})
    assert any("'target.column_mapping' must be a mapping" in error
               for error in errors)
    assert connector.validate_config(
        {"mode": "refresh", "column_mapping": {"id": "client_id"}}) == []


def test_destination_normalizes_mode_and_dsn():
    connector = get_destination_connector("postgres")
    normalized = connector.normalize_config(
        {"type": "postgres", "dsn": "${POSTGRES_DSN}", "table": "dim"},
        expand=lambda value, context: "postgresql+psycopg2://expanded")
    assert normalized["dsn"] == "postgresql+psycopg2://expanded"
    assert normalized["mode"] == "append"
    assert normalized["allow_empty_refresh"] is False


def test_append_load_result_structure(sqlite_destination):
    connector = get_destination_connector("postgres")
    result = connector.load(
        pd.DataFrame({"id": [3], "nom": ["Cara"]}), sqlite_destination,
        "append")
    assert isinstance(result, LoadResult)
    assert result.destination_type == "postgres"
    assert result.table == "dim_clients"
    assert result.records_written == 1
    assert result.records_removed is None   # append never deletes
    assert result.committed is None         # no explicit transaction story
    assert result.load_mode == "append"
    assert result.duration_s >= 0.0


def test_refresh_load_result_structure(sqlite_destination):
    connector = get_destination_connector("postgres")
    result = connector.load(
        pd.DataFrame({"id": [9], "nom": ["Zoe"]}), sqlite_destination,
        "refresh")
    assert result.records_written == 1
    assert result.records_removed == 2      # the two previous rows
    assert result.committed is True
    assert result.details == {"before": 2, "deleted": 2, "inserted": 1,
                              "committed": True, "final_count": 1,
                              "schema": "public",
                              "qualified_table": "public.dim_clients"}


def test_refresh_rollback_leaves_previous_content_intact(sqlite_destination):
    connector = get_destination_connector("postgres")
    # A duplicate primary key makes the INSERT fail mid-transaction.
    broken = pd.DataFrame({"id": [7, 7], "nom": ["X", "Y"]})
    with pytest.raises(LoadError, match="rolled back"):
        connector.load(broken, sqlite_destination, "refresh")
    engine = create_engine(sqlite_destination["dsn"])
    with engine.connect() as connection:
        rows = connection.execute(
            text("SELECT id FROM dim_clients")).fetchall()
    engine.dispose()
    assert [row[0] for row in rows] == [1, 2]  # previous content intact


def test_empty_refresh_is_refused(sqlite_destination):
    connector = get_destination_connector("postgres")
    with pytest.raises(LoadError, match="Refresh refused"):
        connector.load(pd.DataFrame({"id": [], "nom": []}),
                       sqlite_destination, "refresh")


def test_load_with_an_undeclared_mode_is_rejected(sqlite_destination):
    connector = get_destination_connector("postgres")
    with pytest.raises(ConfigError, match="Unknown loading mode 'replace'"):
        connector.load(pd.DataFrame({"id": [1]}), sqlite_destination, "replace")


def test_append_into_a_missing_table_is_a_clear_load_error(tmp_path):
    connector = get_destination_connector("postgres")
    target = {"type": "postgres",
              "dsn": f"sqlite:///{tmp_path / 'empty.sqlite'}",
              "table": "no_such_table", "mode": "append"}
    with pytest.raises(LoadError, match="does not exist"):
        connector.load(pd.DataFrame({"id": [1]}), target, "append")


def test_destination_connection_and_inspection(sqlite_destination):
    connector = get_destination_connector("postgres")
    assert connector.test_connection(sqlite_destination) == \
        {"available": True, "error": None}
    inspection = connector.inspect_destination(sqlite_destination)
    assert inspection["connected"] is True
    assert "dim_clients" in inspection["tables"]
    preview = connector.preview_destination(sqlite_destination, limit=1)
    assert len(preview) == 1


# --------------------------------------------------------------------------- #
# Compatibility: PostgreSQL loading behaviour through etl.py
# --------------------------------------------------------------------------- #


def test_etl_load_postgres_and_refresh_keep_working(sqlite_destination):
    # The Phase 1 functions remain available on etl and behave identically.
    written = etl.load_postgres(pd.DataFrame({"id": [7], "nom": ["Gil"]}),
                                sqlite_destination["dsn"], "dim_clients")
    assert written == 1
    refresh = etl.load_postgres_refresh(
        pd.DataFrame({"id": [8], "nom": ["Hana"]}),
        sqlite_destination["dsn"], "dim_clients")
    assert refresh["before"] == 3 and refresh["inserted"] == 1
    assert refresh["committed"] is True and refresh["final_count"] == 1


def test_resolve_load_mode_validates_against_the_destination():
    assert etl.resolve_load_mode({"type": "postgres", "mode": "append"}) == "append"
    assert etl.resolve_load_mode({}) == "append"           # YAML default
    with pytest.raises(etl.ConfigError, match="Unknown loading mode"):
        etl.resolve_load_mode({"type": "postgres", "mode": "replace"})


# --------------------------------------------------------------------------- #
# Integration: the whole application resolves connectors through the registry
# --------------------------------------------------------------------------- #


def test_validate_config_accepts_a_newly_registered_source(tmp_path, monkeypatch):
    monkeypatch.setitem(SOURCE_CONNECTORS, "fakeapi", _FakeApiConnector)
    config = {"pipeline": {
        "name": "p",
        "sources": [{"name": "s1", "type": "fakeapi",
                     "endpoint": "http://localhost/data"}],
        "transforms": [],
        "target": {"type": "postgres", "dsn": "postgresql://u:p@localhost/db",
                   "table": "t"}}}
    normalized = etl.validate_config(config, "config.yaml")
    assert normalized["pipeline"]["sources"][0]["type"] == "fakeapi"


def test_a_destination_only_gets_modes_it_declares(monkeypatch):
    monkeypatch.setitem(DESTINATION_CONNECTORS, "simplefile",
                        _SimpleDestination)
    # 'append' is declared and therefore accepted ...
    assert etl.resolve_load_mode(
        {"type": "simplefile", "mode": "append"}) == "append"
    # ... while 'refresh' is NOT declared: rejected before any destination
    # is touched, so a connector can never improvise an untested mode.
    with pytest.raises(etl.ConfigError, match="Unknown loading mode"):
        etl.resolve_load_mode({"type": "simplefile", "mode": "refresh"})


def test_profiling_extracts_through_the_registered_connector(tmp_path,
                                                             monkeypatch):
    (tmp_path / "clients.csv").write_text("id;nom\n1;Ali\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: registry_flow\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")

    real_csv_class = SOURCE_CONNECTORS["csv"]
    extracted: list[str] = []

    class _Spy(real_csv_class):
        def extract(self, source):
            extracted.append(source["name"])
            return super().extract(source)

    monkeypatch.setitem(SOURCE_CONNECTORS, "csv", _Spy)

    report = etl.profile_pipeline(str(config), write_files=False)
    assert extracted == ["clients_csv"]          # registry was used
    assert report["combined"]["profile"]["dataset"]["rows"] == 1


def test_data_sources_page_reads_through_the_registered_connector(
        tmp_path, monkeypatch):
    import app  # noqa: F401  (Streamlit import, like the other page tests)

    (tmp_path / "whatever.csv").write_text("x\n1\n", encoding="utf-8")
    real_csv_class = SOURCE_CONNECTORS["csv"]

    class _FakeCsv(real_csv_class):
        def get_metadata(self, source):
            return SourceMetadata(str(source.get("name", "")), "csv", True,
                                  columns=["from_fake_connector"],
                                  dtypes=["object"], record_count=1,
                                  extra={"column_count": 1})

        def preview(self, source, limit=10):
            return pd.DataFrame({"from_fake_connector": ["x"]})

    monkeypatch.setitem(SOURCE_CONNECTORS, "csv", _FakeCsv)
    info = app.csv_source_info(tmp_path / "whatever.csv", separator=",")
    assert info["columns"] == ["from_fake_connector"]   # connector was used
    assert info["exists"] is True


def test_interface_discovers_the_registered_connector_types():
    import app

    assert set(app.SOURCE_LABELS) == set(SOURCE_CONNECTORS)
    assert app.SOURCE_LABELS == {"mysql": "MySQL", "csv": "CSV",
                                 "json": "JSON", "excel": "Excel",
                                 "parquet": "Parquet",
                                 "postgres": "PostgreSQL",
                                 "sqlite": "SQLite",
                                 "mongodb": "MongoDB"}
    assert set(app.DESTINATION_LABELS) == set(DESTINATION_CONNECTORS)
    assert app.DESTINATION_LABELS == {"postgres": "PostgreSQL",
                                      "sqlite": "SQLite", "duckdb": "DuckDB",
                                      "parquet": "Parquet"}
    # The per-card explanations come from the connector descriptions.
    assert app.SOURCE_EXPLANATIONS["mysql"] == \
        get_source_connector("mysql").description


def test_flow_strip_discovers_a_newly_registered_connector(monkeypatch):
    import app

    monkeypatch.setitem(SOURCE_CONNECTORS, "fakeapi", _FakeApiConnector)
    html = app.render_flow_strip(
        app.new_state(),
        {"sources": [], "transforms": [],
         "target": {"type": "postgres", "table": "dim_clients",
                    "mode": "append"}})
    assert "FakeAPI" in html          # new connector got its node ...
    assert "not configured" in html   # ... shown as any unconfigured type


def test_describe_config_uses_the_connector_display_keys(monkeypatch):
    import app

    monkeypatch.setitem(SOURCE_CONNECTORS, "fakeapi", _FakeApiConnector)
    view = app.describe_config({"pipeline": {
        "name": "p",
        "sources": [{"name": "s1", "type": "fakeapi",
                     "endpoint": "http://localhost/data"}],
        "transforms": [],
        "target": {"type": "postgres", "table": "t", "mode": "append"}}})
    assert view["sources"][0]["endpoint"] == "http://localhost/data"


def test_cli_validate_config_still_works(tmp_path):
    (tmp_path / "clients.csv").write_text("id;nom\n1;Ali\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: cli_flow\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: dim_clients\n"
        "    mode: append\n",
        encoding="utf-8")
    assert etl.main(["validate-config", "--config", str(config)]) == 0


def test_single_source_profiling_still_profiles_only_that_source(tmp_path):
    # Phase 2.1 regression, now on top of the connector architecture: with
    # --source, the second source is never extracted.
    (tmp_path / "clients_a.csv").write_text("id;nom\n1;Ali\n", encoding="utf-8")
    (tmp_path / "clients_b.csv").write_text("id;nom\n2;Sarah\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: scoped\n"
        "  sources:\n"
        "    - name: clients_a\n"
        "      type: csv\n"
        "      path: clients_a.csv\n"
        "      separator: ';'\n"
        "    - name: clients_b\n"
        "      type: csv\n"
        "      path: clients_b.csv\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")

    extracted: list[str] = []
    real_extract = etl._extract_source

    def recording_extract(source):
        extracted.append(source["name"])
        return real_extract(source)

    monkey_source = pytest.MonkeyPatch()
    monkey_source.setattr(etl, "_extract_source", recording_extract)
    try:
        report = etl.profile_pipeline(str(config), source_name="clients_a",
                                      write_files=False)
    finally:
        monkey_source.undo()

    assert extracted == ["clients_a"]
    assert report["meta"]["source_names"] == ["clients_a"]
    assert report["source_errors"] == []
