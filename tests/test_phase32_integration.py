"""Phase 3.2 cross-connector integration tests.

These tests verify the promises the connector architecture makes once all
seven source connectors are registered:

- every connector returns the SAME extraction-result structure,
- several sources of different formats extract together and combine into
  one DataFrame (multiple sources, different columns),
- the profiler and the quality engine consume the new sources through the
  same code path (no per-format profiling code),
- the CLI can inspect one configured source (inspect-source),
- the Data Sources page discovers and renders the new connectors.

Everything runs without any database server: JSON / Excel / Parquet are
temporary files, SQLite is a temporary file database, MySQL/PostgreSQL
sources are only referenced by unreachable DSNs where an error must be
reported instead of breaking the page.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import etl  # noqa: E402
from connectors import get_source_connector  # noqa: E402
from connectors.base import ExtractionResult  # noqa: E402


# --------------------------------------------------------------------------- #
# Fixtures: one small file of each Phase 3.2 format
# --------------------------------------------------------------------------- #


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    """A config directory with one CSV, JSON, Excel, Parquet and SQLite file."""
    (tmp_path / "clients.csv").write_text(
        "id;nom\n1;Ali\n2;Sarah\n", encoding="utf-8")

    (tmp_path / "orders.json").write_text(
        json.dumps([{"order_id": 100, "client_id": 1, "amount": 49.5},
                    {"order_id": 101, "client_id": 2, "amount": 12.0}]),
        encoding="utf-8")

    with pd.ExcelWriter(tmp_path / "employees.xlsx",
                        engine="openpyxl") as writer:
        pd.DataFrame({"emp_id": [7, 8],
                      "emp_name": ["Nadia", "Karim"]}).to_excel(
            writer, sheet_name="Staff", index=False)

    pd.DataFrame({"product": ["desk", "chair", "lamp"],
                  "price": [120.0, 45.5, 19.9]}).to_parquet(
        tmp_path / "products.parquet", engine="pyarrow", index=False)

    connection = sqlite3.connect(tmp_path / "inventory.db")
    try:
        connection.execute("CREATE TABLE products (id INTEGER PRIMARY KEY, "
                           "name TEXT)")
        connection.execute("INSERT INTO products VALUES (1, 'apple'), "
                           "(2, 'pear')")
        connection.commit()
    finally:
        connection.close()
    return tmp_path


MULTI_SOURCE_YAML = """\
pipeline:
  name: phase32_multi_source
  sources:
    - name: clients_csv
      type: csv
      path: clients.csv
      separator: ";"
    - name: orders_json
      type: json
      path: orders.json
      orientation: records
    - name: employees_excel
      type: excel
      path: employees.xlsx
      sheet_name: Staff
    - name: products_parquet
      type: parquet
      path: products.parquet
    - name: inventory_sqlite
      type: sqlite
      path: inventory.db
      table: products
  transforms: []
  target:
    type: postgres
    dsn: postgresql+psycopg2://u:p@localhost:5432/db
    table: integrated_data
    mode: append
"""


def _write_multi_config(data_dir: Path) -> Path:
    config = data_dir / "config.yaml"
    config.write_text(MULTI_SOURCE_YAML, encoding="utf-8")
    return config


# --------------------------------------------------------------------------- #
# Consistent result structures across all connectors
# --------------------------------------------------------------------------- #


def test_every_file_connector_returns_the_same_extraction_result(data_dir):
    sources = {
        "csv": {"name": "s", "type": "csv",
                "path": str(data_dir / "clients.csv"), "separator": ";"},
        "json": {"name": "s", "type": "json",
                 "path": str(data_dir / "orders.json")},
        "excel": {"name": "s", "type": "excel",
                  "path": str(data_dir / "employees.xlsx"),
                  "sheet_name": "Staff"},
        "parquet": {"name": "s", "type": "parquet",
                    "path": str(data_dir / "products.parquet")},
        "sqlite": {"name": "s", "type": "sqlite",
                   "path": str(data_dir / "inventory.db"),
                   "table": "products"},
    }
    for type_name, source in sources.items():
        connector = get_source_connector(type_name)
        normalized = connector.normalize_config(source,
                                                base_dir=data_dir)
        result = connector.extract(normalized)
        assert isinstance(result, ExtractionResult), type_name
        assert result.source_type == type_name
        assert result.source_name == "s"
        assert isinstance(result.frame, pd.DataFrame)
        assert result.record_count == len(result.frame)
        assert result.duration_s >= 0.0
        assert isinstance(result.metadata, dict)
        metadata = connector.get_metadata(normalized)
        assert metadata.available is True, (type_name, metadata.error)
        assert metadata.columns and metadata.dtypes
        assert len(metadata.columns) == len(metadata.dtypes)


def test_database_connectors_report_offline_servers_consistently():
    """MySQL and PostgreSQL follow the same unavailable-source contract."""
    for type_name, dsn in (("mysql", "mysql+pymysql://u:p@127.0.0.1:1/db"),
                           ("postgres",
                            "postgresql+psycopg2://u:p@127.0.0.1:1/db")):
        connector = get_source_connector(type_name)
        source = connector.normalize_config(
            {"name": "s", "type": type_name, "dsn": dsn,
             "query": "SELECT id FROM clients"} if type_name == "mysql" else
            {"name": "s", "type": type_name, "dsn": dsn, "table": "clients"})
        metadata = connector.get_metadata(source)
        assert metadata.available is False
        assert metadata.error
        assert ":p@" not in metadata.error      # credentials stay masked
        result_test = connector.test_connection(source)
        assert result_test["available"] is False


# --------------------------------------------------------------------------- #
# Multiple sources: extraction, combination, profiling
# --------------------------------------------------------------------------- #


def test_multi_source_pipeline_profiles_every_new_format(data_dir):
    """One pipeline, five formats - one code path, no per-format profiling."""
    config = _write_multi_config(data_dir)
    report = etl.profile_pipeline(str(config), write_files=False)

    assert report["meta"]["source_names"] == ["clients_csv", "orders_json",
                                              "employees_excel",
                                              "products_parquet",
                                              "inventory_sqlite"]
    assert report["source_errors"] == []
    rows = {name: profile["profile"]["dataset"]["rows"]
            for name, profile in report["source_profiles"].items()}
    assert rows == {"clients_csv": 2, "orders_json": 2, "employees_excel": 2,
                    "products_parquet": 3, "inventory_sqlite": 2}
    # Sources have DIFFERENT columns; the combined frame unions them.
    combined_columns = set(report["combined"]["profile"]["columns"])
    assert "nom" in combined_columns               # from the CSV
    assert "amount" in combined_columns            # from the JSON
    assert "emp_name" in combined_columns          # from the Excel sheet
    assert "price" in combined_columns             # from the Parquet file
    assert "name" in combined_columns              # from the SQLite table
    assert report["combined"]["profile"]["dataset"]["rows"] == 11


def test_multi_source_etl_run_through_the_registry(data_dir, monkeypatch):
    """A full run combines the five sources - the load itself is mocked out,
    because this test verifies EXTRACTION, not PostgreSQL loading. The mock
    sits on the destination connector, exactly where run() calls it."""
    from connectors.base import LoadResult
    from connectors.postgres_target import PostgresDestinationConnector

    config = _write_multi_config(data_dir)
    captured: dict = {}

    def fake_load(self, dataframe, target, mode):
        captured["rows"] = len(dataframe)
        captured["columns"] = list(dataframe.columns)
        return LoadResult(destination_type="postgres",
                          table=str(target["table"]),
                          records_written=len(dataframe), load_mode=mode)

    monkeypatch.setattr(PostgresDestinationConnector, "load", fake_load)
    summary = etl.run(str(config))
    assert summary["extracted"] == 11              # 2+2+2+3+2
    assert summary["loaded"] == 11
    assert summary["sources"] == [("clients_csv", "csv"),
                                  ("orders_json", "json"),
                                  ("employees_excel", "excel"),
                                  ("products_parquet", "parquet"),
                                  ("inventory_sqlite", "sqlite")]
    assert captured["rows"] == 11
    # The transformed data is the union of all sources' columns:
    for column in ("nom", "amount", "emp_name", "price", "name"):
        assert column in captured["columns"]


def test_single_source_profiling_extracts_only_that_source(data_dir):
    """Phase 2.1 regression, extended to a Phase 3.2 source: with --source,
    no other source is connected to or read."""
    config = _write_multi_config(data_dir)
    extracted: list[str] = []
    real_extract = etl._extract_source

    def recording_extract(source):
        extracted.append(source["name"])
        return real_extract(source)

    monkey_patch = pytest.MonkeyPatch()
    monkey_patch.setattr(etl, "_extract_source", recording_extract)
    try:
        report = etl.profile_pipeline(str(config),
                                      source_name="products_parquet",
                                      write_files=False)
    finally:
        monkey_patch.undo()

    assert extracted == ["products_parquet"]
    assert report["meta"]["source_names"] == ["products_parquet"]
    assert report["source_errors"] == []


def test_quality_rules_run_on_a_json_source(data_dir):
    """The quality engine consumes connector DataFrames unchanged.

    The not_null rule on 'amount' legitimately fails: only the JSON source
    provides that column, so the other 9 combined records count as missing
    values. The point of the test is that the rule ENGINE works identically
    no matter which connector produced the DataFrame.
    """
    config_path = data_dir / "config.yaml"
    config_path.write_text(
        MULTI_SOURCE_YAML.replace(
            "  transforms: []",
            "  transforms: []\n"
            "  quality:\n"
            "    checks:\n"
            "      - name: amount_required\n"
            "        type: not_null\n"
            "        column: amount\n"
            "        severity: error"),
        encoding="utf-8")
    outcome = etl.quality_check_pipeline(str(config_path), stage="raw")
    assert [result["name"] for result in outcome["results"]] == \
        ["amount_required"]
    result = outcome["results"][0]
    assert result["passed"] is False              # 9 missing cells in 'amount'
    assert result["checked"] == 11 and result["affected"] == 9
    assert outcome["records"] == 11
    assert outcome["source_errors"] == []


# --------------------------------------------------------------------------- #
# CLI: inspect-source
# --------------------------------------------------------------------------- #


def test_inspect_source_cli_describes_a_json_source(data_dir, capsys):
    config = _write_multi_config(data_dir)
    exit_code = etl.main(["inspect-source", "--config", str(config),
                          "--source", "orders_json"])
    assert exit_code == 0
    output = capsys.readouterr().out
    assert "orders_json" in output and "(json)" in output
    assert "available" in output
    assert "order_id" in output                    # column schema
    assert "amount" in output
    assert "Preview" in output                     # actual records
    assert "100" in output


def test_inspect_source_cli_works_for_sqlite_and_excel(data_dir, capsys):
    config = _write_multi_config(data_dir)
    assert etl.main(["inspect-source", "--config", str(config),
                     "--source", "inventory_sqlite"]) == 0
    output = capsys.readouterr().out
    assert "products" in output and "apple" in output

    assert etl.main(["inspect-source", "--config", str(config),
                     "--source", "employees_excel"]) == 0
    output = capsys.readouterr().out
    assert "Staff" in output                       # selected sheet


def test_inspect_source_cli_masks_database_secrets(data_dir, capsys):
    """A postgres source is inspected without leaking its credentials."""
    config_path = data_dir / "pg.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: pg_inspect\n"
        "  sources:\n"
        "    - name: pg_people\n"
        "      type: postgres\n"
        "      dsn: postgresql+psycopg2://etl_user:topsecret@127.0.0.1:1/db\n"
        "      schema: hr\n"
        "      table: employees\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n",
        encoding="utf-8")
    assert etl.main(["inspect-source", "--config", str(config_path),
                     "--source", "pg_people"]) == 0
    output = capsys.readouterr().out
    assert "UNAVAILABLE" in output                 # offline, reported not raised
    assert "topsecret" not in output
    assert ":p@" not in output


def test_inspect_source_cli_rejects_an_unknown_source(data_dir):
    config = _write_multi_config(data_dir)
    with pytest.raises(etl.ConfigError, match="Unknown source 'nope'"):
        etl.inspect_source(str(config), "nope")


# --------------------------------------------------------------------------- #
# Data Sources page integration (Streamlit AppTest)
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
    """Text of the rendered page (values + labels of every element)."""
    parts = []
    for element in _flatten(at.main):
        parts.append(str(getattr(element, "value", "")))
        parts.append(str(getattr(element, "label", "")))
    return " ".join(parts)


def _sources_page_under_test():
    import app  # noqa: F401  (AppTest.from_function has no module globals)
    app.render_connections_page()


def test_data_sources_page_renders_the_new_file_and_sqlite_sources(
        data_dir, monkeypatch):
    from streamlit.testing.v1 import AppTest

    config = _write_multi_config(data_dir)
    monkeypatch.setattr(app, "CONFIG_PATH", config)

    at = AppTest.from_function(_sources_page_under_test, default_timeout=120)
    at.run()
    assert not at.exception, at.exception

    body = _body(at)
    # One section per registered connector type, discovered from the registry:
    assert "MySQL database" in body
    assert "CSV files" in body
    assert "JSON files" in body
    assert "Excel workbooks" in body
    assert "Parquet files" in body
    assert "SQLite database" in body
    assert "PostgreSQL database" in body
    # Unconfigured connectors say so instead of failing:
    assert "No MySQL source is configured" in body
    assert "No PostgreSQL source is configured" in body
    # The file explorers show real metadata through their connectors:
    assert "customers" in body or "orders.json" in body
    assert "Staff" in body                         # selected Excel sheet
    # The SQLite explorer discovers the real table:
    assert "products" in body
    assert "suppliers" in body or "products" in body


def test_data_sources_page_reports_an_unreachable_mysql_without_breaking(
        data_dir, monkeypatch):
    """One offline database must not break the previews of the other sources."""
    from streamlit.testing.v1 import AppTest

    config = data_dir / "config.yaml"
    config.write_text(
        MULTI_SOURCE_YAML.replace(
            "    - name: clients_csv",
            "    - name: clients_mysql\n"
            "      type: mysql\n"
            "      dsn: \"mysql+pymysql://etl_user:secret@127.0.0.1:1/db\"\n"
            "      query: \"SELECT id, nom FROM clients\"\n"
            "    - name: clients_csv", 1),
        encoding="utf-8")
    monkeypatch.setattr(app, "CONFIG_PATH", config)

    at = AppTest.from_function(_sources_page_under_test, default_timeout=120)
    at.run()
    assert not at.exception
    body = _body(at)
    # The MySQL section reports the failure clearly ...
    assert "MySQL is unreachable" in body
    # ... while the file explorers still show their previews:
    assert "orders.json" in body
    assert "products" in body
