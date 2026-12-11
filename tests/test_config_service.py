"""Phase 3.3 tests: the shared configuration-management service.

The service is the ONE way every configuration edit happens (UI and any
future caller): round-trip YAML that preserves comments, full validation
before writing (nothing invalid is ever saved), timestamped backups that
are never deleted, and atomic file writes.
"""

from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import config_service as cs  # noqa: E402
import etl  # noqa: E402
from connectors.base import ConfigError  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def config_path(tmp_path) -> Path:
    """A copy of the shipped config.yaml in an isolated directory."""
    target = tmp_path / "config.yaml"
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    return target


@pytest.fixture(autouse=True)
def pipeline_env(monkeypatch):
    """The validation expands ${MYSQL_DSN}/${POSTGRES_DSN}: provide them."""
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN",
                       "postgresql+psycopg2://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_SOURCE_DSN",
                       "postgresql+psycopg2://u:p@localhost/db")


# --------------------------------------------------------------------------- #
# Round-trip document handling
# --------------------------------------------------------------------------- #


def test_load_document_is_the_real_yaml(config_path):
    document = cs.load_document(config_path)
    pipeline = document["pipeline"]
    assert pipeline["name"] == "integration_clients"
    source_names = [source["name"] for source in pipeline["sources"]]
    # The project owner's config may include additional sources (for example
    # the optional MongoDB source). The original demo sources must remain,
    # but tests must not reject legitimate user-added sources.
    assert source_names[:2] == ["clients_mysql", "clients_csv"]
    assert len(source_names) == len(set(source_names))


def test_dump_then_validate_keeps_the_document_valid(config_path):
    document = cs.load_document(config_path)
    assert cs.validate_document(document, config_path) == []


def test_comments_survive_a_full_round_trip(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "sqlite", "path": "outputs/wh.db",
                             "table": "customers", "mode": "refresh",
                             "create_if_missing": True})
    cs.save_config(document, config_path)
    text = config_path.read_text(encoding="utf-8")
    # The file header comment and the quality-section comments survive:
    assert "# SmartETL - Phase 1 pipeline configuration." in text
    assert "created automatically" in text
    assert "# ---- Phase 2: optional data-quality rules" in text
    assert "checked after the rename transform" in text
    # ... and the quality rules themselves too:
    assert "clean_client_names" in text
    assert "nom_complet" in text


# --------------------------------------------------------------------------- #
# set_target
# --------------------------------------------------------------------------- #


def test_set_target_switches_the_destination_and_preserves_the_rest(
        config_path):
    document = cs.load_document(config_path)
    original_source_names = [source["name"]
                             for source in document["pipeline"]["sources"]]
    cs.set_target(document, {"type": "duckdb", "path": "outputs/wh.duckdb",
                             "schema": "analytics", "table": "customers",
                             "mode": "refresh", "create_if_missing": True})
    result = cs.save_config(document, config_path)
    assert result["backup"] is not None

    reloaded = etl.load_config(config_path)
    target = reloaded["pipeline"]["target"]
    assert target["type"] == "duckdb"
    assert target["schema"] == "analytics"
    assert target["table"] == "customers"
    # sources, transforms, quality: all preserved:
    assert [source["name"] for source in reloaded["pipeline"]["sources"]] == \
        original_source_names
    assert len(reloaded["pipeline"]["transforms"]) == 5
    assert reloaded["pipeline"]["quality"]["checks"][3]["name"] == \
        "clean_client_names"
    # the engine still accepts the file (CLI compatibility):
    assert etl.validate_config(reloaded, config_path)["pipeline"]["name"]


def test_set_target_can_change_schema_and_table_only(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "postgres",
                             "dsn": "${POSTGRES_DSN}",
                             "schema": "analytics",
                             "table": "monthly_orders", "mode": "refresh"})
    cs.save_config(document, config_path)
    target = etl.load_config(config_path)["pipeline"]["target"]
    assert target["schema"] == "analytics"
    assert target["table"] == "monthly_orders"
    assert target["mode"] == "refresh"


def test_set_target_can_switch_to_parquet_and_back(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "parquet",
                             "path": "outputs/customers.parquet"})
    cs.save_config(document, config_path)
    target = etl.load_config(config_path)["pipeline"]["target"]
    assert target["type"] == "parquet"
    assert "dsn" not in target          # the postgres fields are gone

    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "postgres", "dsn": "${POSTGRES_DSN}",
                             "table": "dim_clients", "mode": "append",
                             "column_mapping": {"id": "client_id"}})
    cs.save_config(document, config_path)
    target = etl.load_config(config_path)["pipeline"]["target"]
    assert target["type"] == "postgres"
    assert target["column_mapping"] == {"id": "client_id"}


# --------------------------------------------------------------------------- #
# Validation before writing
# --------------------------------------------------------------------------- #


def test_an_invalid_target_is_never_written(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "parquet", "path": "out/x.parquet",
                             "mode": "append"})      # unsupported for parquet
    with pytest.raises(ConfigError, match="nothing was saved"):
        cs.save_config(document, config_path)
    # The file on disk still holds the ORIGINAL target:
    assert etl.load_config(config_path)["pipeline"]["target"]["type"] == \
        "postgres"


def test_a_missing_environment_variable_rejects_the_save(config_path,
                                                         monkeypatch):
    monkeypatch.delenv("MYSQL_DSN", raising=False)
    document = cs.load_document(config_path)
    # The document itself is untouched - the missing variable only matters
    # when the whole file is validated (existing rules, existing behavior).
    errors = cs.validate_document(document, config_path)
    assert any("MYSQL_DSN" in error for error in errors)


def test_a_broken_connector_config_is_rejected(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "postgres", "dsn": "${POSTGRES_DSN}",
                             "table": "dim clients",       # not an identifier
                             "mode": "append"})
    with pytest.raises(ConfigError, match="plain identifier"):
        cs.save_config(document, config_path)


# --------------------------------------------------------------------------- #
# Backup + atomic write
# --------------------------------------------------------------------------- #


def test_backup_is_created_and_retained(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "postgres", "dsn": "${POSTGRES_DSN}",
                             "table": "dim_clients", "mode": "refresh"})
    first = cs.save_config(document, config_path)
    assert Path(first["backup"]).is_file()
    cs.set_target(document, {"type": "postgres", "dsn": "${POSTGRES_DSN}",
                             "table": "dim_clients", "mode": "append"})
    second = cs.save_config(document, config_path)
    backups = sorted((config_path.parent / "backups").glob("*.yaml"))
    assert len(backups) == 2                      # backups are never deleted
    assert first["backup"] != second["backup"]
    # The oldest backup holds the ORIGINAL configuration:
    assert "mode: \"append\"" in Path(first["backup"]).read_text()


def test_atomic_write_leaves_no_temporary_files(config_path):
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "postgres", "dsn": "${POSTGRES_DSN}",
                             "table": "dim_clients", "mode": "refresh"})
    cs.save_config(document, config_path)
    leftovers = [path.name for path in config_path.parent.iterdir()
                 if path.name.startswith(".config.yaml")]
    assert leftovers == []


def test_save_never_executes_the_pipeline(config_path, monkeypatch):
    def exploding_run(*args, **kwargs):
        raise AssertionError("saving must never execute the pipeline")

    monkeypatch.setattr(etl, "run", exploding_run)
    document = cs.load_document(config_path)
    cs.set_target(document, {"type": "postgres", "dsn": "${POSTGRES_DSN}",
                             "table": "dim_clients", "mode": "refresh"})
    cs.save_config(document, config_path)         # must not raise


# --------------------------------------------------------------------------- #
# Source management
# --------------------------------------------------------------------------- #


def test_add_edit_and_remove_a_source(config_path):
    document = cs.load_document(config_path)
    original_source_names = [source["name"]
                             for source in document["pipeline"]["sources"]]
    cs.add_source(document, {"name": "orders_csv", "type": "csv",
                             "path": "orders.csv", "separator": ";"})
    cs.save_config(document, config_path)
    assert [source["name"]
            for source in etl.load_config(config_path)["pipeline"]["sources"]] \
        == [*original_source_names, "orders_csv"]

    document = cs.load_document(config_path)
    cs.update_source(document, "orders_csv", {"name": "orders_csv",
                                              "type": "csv",
                                              "path": "other.csv"})
    cs.save_config(document, config_path)
    reloaded = etl.load_config(config_path)
    orders = next(source for source in reloaded["pipeline"]["sources"]
                  if source["name"] == "orders_csv")
    assert orders["path"] == "other.csv"
    assert reloaded["pipeline"]["sources"][len(original_source_names)]["name"] == \
        "orders_csv"  # newly added source keeps its appended position

    document = cs.load_document(config_path)
    cs.remove_source(document, "orders_csv")
    cs.save_config(document, config_path)
    assert [source["name"]
            for source in etl.load_config(config_path)["pipeline"]["sources"]] \
        == original_source_names


def test_duplicate_source_names_are_rejected(config_path):
    document = cs.load_document(config_path)
    with pytest.raises(ConfigError, match="already configured"):
        cs.add_source(document, {"name": "clients_csv", "type": "csv",
                                 "path": "x.csv"})
    with pytest.raises(ConfigError, match="non-empty"):
        cs.add_source(document, {"name": "  ", "type": "csv", "path": "x.csv"})


def test_removing_a_source_touches_no_underlying_data(config_path, tmp_path):
    """Removing the entry never deletes the file it pointed to."""
    data_file = tmp_path / "orders.csv"
    data_file.write_text("id;amount\n1;10\n", encoding="utf-8")
    document = cs.load_document(config_path)
    cs.add_source(document, {"name": "orders_csv", "type": "csv",
                             "path": str(data_file)})
    cs.save_config(document, config_path)
    document = cs.load_document(config_path)
    cs.remove_source(document, "orders_csv")
    cs.save_config(document, config_path)
    assert data_file.is_file()
    assert data_file.read_text() == "id;amount\n1;10\n"


def test_editing_preserves_unrelated_configuration(config_path):
    document = cs.load_document(config_path)
    cs.add_source(document, {"name": "orders_csv", "type": "csv",
                             "path": "orders.csv", "separator": ";"})
    cs.save_config(document, config_path)
    document = cs.load_document(config_path)
    cs.update_source(document, "clients_csv", {"name": "clients_csv",
                                               "type": "csv",
                                               "path": "clients.csv",
                                               "separator": ","})
    cs.save_config(document, config_path)
    reloaded = etl.load_config(config_path)
    # the edited source changed, everything else stayed:
    clients_csv = next(source for source in reloaded["pipeline"]["sources"]
                       if source["name"] == "clients_csv")
    assert clients_csv["separator"] == ","
    mysql = next(source for source in reloaded["pipeline"]["sources"]
                 if source["name"] == "clients_mysql")
    assert mysql["query"].startswith("SELECT id, nom")
    assert len(reloaded["pipeline"]["transforms"]) == 5
    assert reloaded["pipeline"]["target"]["type"] == "postgres"


def test_update_and_remove_of_unknown_names_raise(config_path):
    document = cs.load_document(config_path)
    with pytest.raises(ConfigError, match="No source named"):
        cs.update_source(document, "ghost", {"name": "ghost", "type": "csv",
                                             "path": "x.csv"})
    with pytest.raises(ConfigError, match="No source named"):
        cs.remove_source(document, "ghost")
