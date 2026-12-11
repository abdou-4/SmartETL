"""Phase A - business-key and identifier preservation ('string_columns').

Covers the required behaviour with synthetic identifier values:

- 'INF001', 'MAT001', 'ECO001'          (student/module business keys)
- 'ENSINF01', 'ENSMAT01'                (teacher codes)
- 'BD01', 'ANA01'                       (department codes)
- '001', '0007'                         (leading-zero numeric codes)
- null and empty values                 (must stay null / empty, never
  the literal strings "nan", "None" or "<NA>")

No live service is used: MongoDB is exercised through the same fake PyMongo
boundary as tests/test_mongodb_source.py, SQL through a disposable SQLite
file, and files through pytest tmp_path fixtures.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,  # noqa: E402
                        ConfigError, ExtractError, get_source_connector)
from connectors import mongodb_source as mongo_module  # noqa: E402

IDENTIFIERS = ["INF001", "MAT001", "ECO001", "ENSINF01", "ENSMAT01",
               "BD01", "ANA01", "001", "0007"]


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #

def write_csv(path: Path) -> None:
    """A ';'-separated file with identifier columns and null/empty values."""
    rows = [
        "matricule;code_module;code_departement;note",
        "INF001;BD01;001;15",
        "MAT001;ANA01;0007;12",
        "ECO001;;ECO001;17",
    ]
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


def write_excel(path: Path) -> None:
    """A workbook whose identifier cells are stored as TEXT (and one numeric)."""
    import openpyxl

    book = openpyxl.Workbook()
    sheet = book.active
    sheet.title = "students"
    sheet.append(["matricule", "code_module", "note"])
    sheet.append(["ENSINF01", "BD01", 15])       # text cells
    sheet.append(["ENSMAT01", "ANA01", 12])
    sheet.append([None, 7, 9])                   # numeric module code + null
    book.save(path)


def write_json(path: Path) -> None:
    records = [
        {"matricule": "001", "code_module": "BD01", "note": 15},
        {"matricule": 7, "code_module": "ANA01", "note": None},
    ]
    path.write_text(json.dumps(records), encoding="utf-8")


def write_jsonl(path: Path) -> None:
    lines = [
        json.dumps({"matricule": "001", "code_module": "BD01"}),
        json.dumps({"matricule": 7, "code_module": "ANA01"}),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_parquet(path: Path) -> None:
    frame = pd.DataFrame({
        "matricule": ["INF001", "MAT001", None],
        "code_departement": ["001", "0007", "BD01"],
        "note": pd.array([15, None, 17], dtype="Int64"),
    })
    pq.write_table(pa.Table.from_pandas(frame, preserve_index=False), path)


def write_sqlite(path: Path) -> None:
    import sqlite3

    connection = sqlite3.connect(path)
    connection.execute(
        "CREATE TABLE students (matricule TEXT, code_departement TEXT, "
        "note INTEGER)")
    connection.executemany(
        "INSERT INTO students VALUES (?, ?, ?)",
        [("INF001", "BD01", 15), ("MAT001", "0007", None),
         (None, "ANA01", 17)])
    connection.commit()
    connection.close()


def csv_source(path: Path, **overrides) -> dict:
    source = {"name": "students_csv", "type": "csv", "path": str(path),
              "separator": ";",
              "string_columns": ["matricule", "code_module",
                                 "code_departement"]}
    source.update(overrides)
    return source


def assert_identifier_column(frame: pd.DataFrame, column: str,
                             expected: list) -> None:
    """The column is object dtype, has the expected values, nulls stay null."""
    assert str(frame[column].dtype) == "object"
    values = list(frame[column])
    assert len(values) == len(expected)
    for got, want in zip(values, expected):
        if want is None:
            assert pd.isna(got), f"null became {got!r}"
        else:
            assert got == want, f"expected {want!r}, got {got!r}"
            assert isinstance(got, str), f"{want!r} is not a str: {got!r}"


# --------------------------------------------------------------------------- #
# 1 + 2 + 8. CSV: leading zeros and letters kept, other columns unchanged,
#              nulls stay null
# --------------------------------------------------------------------------- #

def test_csv_preserves_leading_zeros_and_letters(tmp_path):
    path = tmp_path / "students.csv"
    write_csv(path)
    connector = get_source_connector("csv")
    result = connector.extract(csv_source(path))
    frame = result.frame

    assert_identifier_column(
        frame, "matricule", ["INF001", "MAT001", "ECO001"])
    assert_identifier_column(
        frame, "code_module", ["BD01", "ANA01", None])
    assert_identifier_column(
        frame, "code_departement", ["001", "0007", "ECO001"])


def test_csv_non_configured_numeric_columns_keep_inference(tmp_path):
    path = tmp_path / "students.csv"
    write_csv(path)
    connector = get_source_connector("csv")
    frame = connector.extract(csv_source(path)).frame
    # 'note' is NOT in string_columns: the existing inference behaviour is
    # unchanged (whole numbers become a numeric dtype).
    assert str(frame["note"].dtype) != "object"
    assert list(frame["note"].dropna().astype(int)) == [15, 12, 17]


def test_csv_null_and_empty_values_stay_missing(tmp_path):
    path = tmp_path / "students.csv"
    write_csv(path)
    connector = get_source_connector("csv")
    frame = connector.extract(csv_source(path)).frame
    # Empty cells in configured string columns are real missing values,
    # never the literal strings "nan"/"None"/"<NA>".
    for value in frame["code_module"]:
        if pd.isna(value):
            continue
        assert value not in {"nan", "None", "<NA>", ""}
    assert pd.isna(frame["code_module"].iloc[2])
    assert pd.isna(frame["matricule"].iloc[2]) is False


# --------------------------------------------------------------------------- #
# 3. Excel: configured identifiers are strings (text cells exactly)
# --------------------------------------------------------------------------- #

def test_excel_configured_identifiers_are_strings(tmp_path):
    path = tmp_path / "teachers.xlsx"
    write_excel(path)
    connector = get_source_connector("excel")
    source = {"name": "teachers_xlsx", "type": "excel", "path": str(path),
              "sheet_name": "students",
              "string_columns": ["matricule", "code_module"]}
    frame = connector.extract(source).frame

    assert_identifier_column(frame, "matricule",
                             ["ENSINF01", "ENSMAT01", None])
    assert_identifier_column(frame, "code_module", ["BD01", "ANA01", "7"])
    # Documented limitation: the workbook stores the numeric cell 7 - the
    # text form "7" is what the data actually contains.
    assert frame["code_module"].iloc[2] == "7"
    # Non-configured columns keep their types.
    assert str(frame["note"].dtype) != "object"


# --------------------------------------------------------------------------- #
# 4. JSON / JSONL / Parquet / MongoDB / SQL behaviour
# --------------------------------------------------------------------------- #

def test_json_native_strings_and_configured_conversion(tmp_path):
    connector = get_source_connector("json")

    records_path = tmp_path / "students.json"
    write_json(records_path)
    source = {"name": "students_json", "type": "json",
              "path": str(records_path),
              "string_columns": ["matricule", "code_module"]}
    frame = connector.extract(source).frame
    assert_identifier_column(frame, "matricule", ["001", "7"])
    assert_identifier_column(frame, "code_module", ["BD01", "ANA01"])
    assert pd.isna(frame["note"].iloc[1])

    lines_path = tmp_path / "students.jsonl"
    write_jsonl(lines_path)
    lines_source = {"name": "students_jsonl", "type": "json",
                    "path": str(lines_path), "lines": True,
                    "string_columns": ["matricule", "code_module"]}
    frame_lines = connector.extract(lines_source).frame
    assert_identifier_column(frame_lines, "matricule", ["001", "7"])
    # JSON Lines batch extraction agrees with the full extraction.
    batches = list(connector.iter_batches(lines_source, batch_size=1))
    assert_identifier_column(pd.concat(batches, ignore_index=True),
                             "matricule", ["001", "7"])


def test_json_unconfigured_columns_keep_native_types(tmp_path):
    path = tmp_path / "students.json"
    write_json(path)
    connector = get_source_connector("json")
    source = {"name": "students_json", "type": "json", "path": str(path),
              "string_columns": ["matricule"]}
    frame = connector.extract(source).frame
    # 'note' is not configured: native numbers stay numbers.
    assert frame["note"].iloc[0] == 15


def test_parquet_configured_conversion_preserves_nulls(tmp_path):
    path = tmp_path / "students.parquet"
    write_parquet(path)
    connector = get_source_connector("parquet")
    source = {"name": "students_parquet", "type": "parquet",
              "path": str(path),
              "string_columns": ["matricule", "code_departement"]}
    frame = connector.extract(source).frame
    assert_identifier_column(frame, "matricule",
                             ["INF001", "MAT001", None])
    assert_identifier_column(frame, "code_departement",
                             ["001", "0007", "BD01"])
    batches = list(connector.iter_batches(source, batch_size=2))
    combined = pd.concat(batches, ignore_index=True)
    assert_identifier_column(combined, "code_departement",
                             ["001", "0007", "BD01"])


class _FakeCursor:
    def __init__(self, documents):
        self.documents = list(documents)

    def batch_size(self, size):
        return self

    def limit(self, count):
        self.documents = self.documents[:count]
        return self

    def __iter__(self):
        return iter(self.documents)


class _FakeCollection:
    def __init__(self, documents):
        self.documents = list(documents)

    def find(self, query_filter=None, projection=None):
        return _FakeCursor(self.documents)

    def count_documents(self, query_filter):
        return len(self.documents)


class _FakeDatabase:
    def __init__(self, collections):
        self.collections = collections

    def __getitem__(self, name):
        return self.collections[name]

    def list_collection_names(self):
        return sorted(self.collections)


class _FakeAdmin:
    def command(self, name):
        return {"ok": 1}


class _FakeClient:
    def __init__(self, collections):
        self.database = _FakeDatabase(collections)
        self.admin = _FakeAdmin()

    def __getitem__(self, name):
        return self.database

    def close(self):
        pass


@pytest.fixture
def mongo_documents(monkeypatch):
    documents = [
        {"matricule": "BD01", "note": 15},
        {"matricule": "001", "note": None},
        {"matricule": 7, "profile.code_departement": "0007"},
    ]

    def create(_uri):
        return _FakeClient({"students": _FakeCollection(documents)})

    monkeypatch.setattr(mongo_module, "_new_client", create)
    return documents


def test_mongodb_native_strings_kept_and_flattened_paths_supported(
        mongo_documents):
    connector = get_source_connector("mongodb")
    source = {"name": "mongo_students", "type": "mongodb",
              "uri": "mongodb://localhost:27017", "database": "school",
              "collection": "students",
              "string_columns": ["matricule", "profile.code_departement"]}
    frame = connector.extract(source).frame
    assert_identifier_column(frame, "matricule", ["BD01", "001", "7"])
    # A dotted name addresses the FLATTENED column.
    assert_identifier_column(frame, "profile.code_departement",
                             [None, None, "0007"])
    # Native strings were already strings and are untouched; the numeric
    # 7 becomes the text "7" (the only value the document carries).


def test_mongodb_batches_and_preview_agree(mongo_documents):
    connector = get_source_connector("mongodb")
    source = {"name": "mongo_students", "type": "mongodb",
              "uri": "mongodb://localhost:27017", "database": "school",
              "collection": "students", "string_columns": ["matricule"]}
    batches = list(connector.iter_batches(source, batch_size=2))
    combined = pd.concat(batches, ignore_index=True)
    assert_identifier_column(combined, "matricule", ["BD01", "001", "7"])
    preview = connector.preview(source, limit=3)
    assert_identifier_column(preview, "matricule", ["BD01", "001", "7"])


def test_sqlite_configured_conversion_and_batch_agreement(tmp_path):
    path = tmp_path / "school.db"
    write_sqlite(path)
    connector = get_source_connector("sqlite")
    source = {"name": "school_sqlite", "type": "sqlite", "path": str(path),
              "table": "students",
              "string_columns": ["matricule", "code_departement"]}
    frame = connector.extract(source).frame
    assert_identifier_column(frame, "matricule",
                             ["INF001", "MAT001", None])
    assert_identifier_column(frame, "code_departement",
                             ["BD01", "0007", "ANA01"])
    # Non-configured numeric columns keep their types.
    assert str(frame["note"].dtype) != "object"
    batches = list(connector.iter_batches(source, batch_size=2))
    combined = pd.concat(batches, ignore_index=True)
    assert str(combined["matricule"].dtype) == "object"
    assert list(combined["code_departement"]) == ["BD01", "0007", "ANA01"]
    # Query mode behaves the same.
    query_source = dict(source, table=None,
                        query="SELECT matricule, code_departement, note "
                              "FROM students")
    frame_query = connector.extract(query_source).frame
    assert list(frame_query["code_departement"]) == ["BD01", "0007", "ANA01"]
    # Preview agrees with the extraction.
    preview = connector.preview(source, limit=3)
    assert list(preview["code_departement"]) == ["BD01", "0007", "ANA01"]


def test_mysql_and_postgres_connectors_convert_the_read_result(tmp_path):
    """The shared SQLAlchemy read path, exercised without a live server.

    The MySQL and PostgreSQL connectors run any SQLAlchemy URL; a disposable
    SQLite file keeps the standard suite free of live services while still
    covering the conversion the connectors apply to the read DataFrame
    (the production behaviour is identical: same code path, same conversion).
    """
    path = tmp_path / "school.db"
    write_sqlite(path)
    dsn = f"sqlite:///{path}"

    mysql = get_source_connector("mysql")
    frame = mysql.extract(
        {"name": "m", "type": "mysql", "dsn": dsn,
         "query": "SELECT matricule, code_departement FROM students",
         "string_columns": ["matricule", "code_departement"]}).frame
    assert list(frame["code_departement"]) == ["BD01", "0007", "ANA01"]
    assert str(frame["matricule"].dtype) == "object"

    postgres = get_source_connector("postgres")
    frame = postgres.extract(
        {"name": "p", "type": "postgres", "dsn": dsn,
         "query": "SELECT matricule, code_departement, note FROM students",
         "string_columns": ["code_departement"]}).frame
    assert list(frame["code_departement"]) == ["BD01", "0007", "ANA01"]
    assert str(frame["matricule"].dtype) == "object"


# --------------------------------------------------------------------------- #
# 5. Batch and non-batch results are identical (CSV covered here too)
# --------------------------------------------------------------------------- #

def test_csv_batch_and_non_batch_are_identical(tmp_path):
    path = tmp_path / "students.csv"
    write_csv(path)
    connector = get_source_connector("csv")
    source = csv_source(path)
    full = connector.extract(source).frame
    batches = list(connector.iter_batches(source, batch_size=2))
    combined = pd.concat(batches, ignore_index=True).reset_index(drop=True)
    for column in ("matricule", "code_module", "code_departement"):
        assert str(combined[column].dtype) == str(full[column].dtype)
        assert list(combined[column]) == list(full[column])


# --------------------------------------------------------------------------- #
# 6. Preview, profiler and ETL agree
# --------------------------------------------------------------------------- #

def test_preview_profiler_and_etl_agree(tmp_path, monkeypatch):
    path = tmp_path / "students.csv"
    write_csv(path)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: business_keys\n"
        "  sources:\n"
        "    - name: students_csv\n"
        "      type: csv\n"
        f"      path: {path}\n"
        "      separator: ';'\n"
        "      string_columns:\n"
        "        - matricule\n"
        "        - code_departement\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        f"    path: {tmp_path / 'out.parquet'}\n",
        encoding="utf-8")

    config = etl.load_config(config_path)
    source = config["pipeline"]["sources"][0]
    connector = get_source_connector("csv")

    # Preview and the Data Sources metadata use the SAME rules.
    preview = connector.preview(source, limit=3)
    assert list(preview["code_departement"]) == ["001", "0007", "ECO001"]
    metadata = connector.get_metadata(source)
    assert metadata.available
    dtypes = dict(zip(metadata.columns, metadata.dtypes))
    assert dtypes["code_departement"] == "object"

    # Profiling extracts through the same connector: string identifiers in.
    from profiling.profiler import profile_dataframe

    frames, _errors = etl._extract_all_for_profiling([source])
    assert list(frames[0]["frame"]["code_departement"]) == \
        ["001", "0007", "ECO001"]
    column_profile = profile_dataframe(frames[0]["frame"])[
        "columns"]["code_departement"]
    assert column_profile["dtype"] == "object"
    assert {"001": None, "0007": None, "ECO001": None} == \
        {value: None for value, _count in column_profile["top_values"]}

    # The ETL run loads the preserved identifiers to the destination file.
    etl.run(config_path, confirm_overwrite=True)
    out = pd.read_parquet(tmp_path / "out.parquet", engine="pyarrow")
    assert list(out["code_departement"]) == ["001", "0007", "ECO001"]
    assert str(out["code_departement"].dtype) == "object"


# --------------------------------------------------------------------------- #
# 7. Missing configured columns produce clear, source-specific errors
# --------------------------------------------------------------------------- #

def test_missing_configured_columns_raise_clear_errors(tmp_path):
    path = tmp_path / "students.csv"
    write_csv(path)
    connector = get_source_connector("csv")
    with pytest.raises(ExtractError) as excinfo:
        connector.extract(csv_source(path, string_columns=["code_jour"]))
    assert "code_jour" in str(excinfo.value)
    assert "Available columns" in str(excinfo.value)

    xlsx = tmp_path / "teachers.xlsx"
    write_excel(xlsx)
    excel = get_source_connector("excel")
    with pytest.raises(ExtractError, match="string_columns"):
        excel.extract({"name": "t", "type": "excel", "path": str(xlsx),
                       "string_columns": ["code_jour"]})

    jsn = tmp_path / "students.json"
    write_json(jsn)
    jsn_connector = get_source_connector("json")
    with pytest.raises(ExtractError, match="string_columns"):
        jsn_connector.extract({"name": "j", "type": "json",
                               "path": str(jsn),
                               "string_columns": ["code_jour"]})

    db = tmp_path / "school.db"
    write_sqlite(db)
    sqlite = get_source_connector("sqlite")
    with pytest.raises(ExtractError, match="code_jour"):
        sqlite.extract({"name": "s", "type": "sqlite", "path": str(db),
                        "table": "students", "string_columns": ["code_jour"]})

    pq_file = tmp_path / "students.parquet"
    write_parquet(pq_file)
    parquet = get_source_connector("parquet")
    with pytest.raises(ExtractError, match="code_jour"):
        parquet.extract({"name": "p", "type": "parquet", "path": str(pq_file),
                         "string_columns": ["code_jour"]})


# --------------------------------------------------------------------------- #
# 9. Validation and backward compatibility
# --------------------------------------------------------------------------- #

def test_string_columns_configuration_validation():
    connector = get_source_connector("csv")
    # Absent or empty: valid, default behaviour.
    assert connector.validate_config({"name": "s", "type": "csv"}) == []
    assert connector.validate_config(
        {"name": "s", "type": "csv", "string_columns": []}) == []
    # A list of non-empty names: valid.
    assert connector.validate_config(
        {"name": "s", "type": "csv", "string_columns": ["matricule"]}) == []
    # Malformed values are rejected for EVERY source connector.
    for type_name in sorted(SOURCE_CONNECTORS):
        conn = get_source_connector(type_name)
        for bad in ("matricule", 42, ["matricule", ""], ["  "],
                    {"matricule": True}):
            errors = conn.validate_config(
                {"name": "s", "type": type_name, "string_columns": bad})
            assert errors, (type_name, bad)
            assert any("string_columns" in error for error in errors), \
                (type_name, bad, errors)


def test_string_columns_round_trips_through_yaml(tmp_path):
    """The option survives config_service writes with the list-of-names shape."""
    import config_service

    document = config_service.load_document("config.yaml")
    source = {"name": "keys_source", "type": "csv",
              "path": str(tmp_path / "students.csv"), "separator": ";",
              "string_columns": ["matricule", "code_departement"]}
    config_service.add_source(document, source)
    # save_config raises ConfigError and writes nothing when invalid.
    config_service.save_config(document, tmp_path / "round.yaml")
    reloaded = config_service.load_document(tmp_path / "round.yaml")
    sources = config_service.get_sources(reloaded)
    added = [entry for entry in sources if entry["name"] == "keys_source"]
    assert added and added[0]["string_columns"] == \
        ["matricule", "code_departement"]


def test_engine_accepts_string_columns_and_rejects_unknown_options(tmp_path):
    path = tmp_path / "students.csv"
    write_csv(path)
    config_path = tmp_path / "with_option.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: p\n"
        "  sources:\n"
        "    - name: students_csv\n"
        "      type: csv\n"
        f"      path: {path}\n"
        "      separator: ';'\n"
        "      string_columns:\n"
        "        - matricule\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        f"    path: {tmp_path / 'out.parquet'}\n",
        encoding="utf-8")
    normalized = etl.validate_config(etl.load_config(config_path),
                                     "config.yaml")
    assert normalized["pipeline"]["sources"][0]["string_columns"] == \
        ["matricule"]

    # An unknown sibling option is still rejected (no silent acceptance).
    config_path.write_text(
        config_path.read_text(encoding="utf-8").replace(
            "        - matricule\n",
            "        - matricule\n      delimiter: ','\n"),
        encoding="utf-8")
    with pytest.raises(ConfigError, match="unknown option 'delimiter'"):
        etl.validate_config(etl.load_config(config_path), "config.yaml")


def _write_yaml(tmp_path, text: str) -> Path:
    path = tmp_path / "inline.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_backward_compatible_without_string_columns(tmp_path):
    """No 'string_columns' configured: behaviour is EXACTLY as before."""
    path = tmp_path / "codes.csv"
    path.write_text("matricule;code_departement\n"
                    "INF001;001\n"
                    "MAT001;0007\n",
                    encoding="utf-8")
    connector = get_source_connector("csv")
    frame = connector.extract({"name": "codes", "type": "csv",
                               "path": str(path), "separator": ";"}).frame
    # Inference behaviour unchanged: '001' becomes the integer 1 by default
    # (that is precisely what string_columns exists to opt out of).
    assert str(frame["code_departement"].dtype) != "object"
    assert list(frame["code_departement"]) == [1, 7]
    # ... and with the option the same file keeps the identifiers.
    preserved = connector.extract(csv_source(
        path, string_columns=["code_departement"])).frame
    assert list(preserved["code_departement"]) == ["001", "0007"]

    # The engine accepts a pipeline without the option on every connector.
    config_path = tmp_path / "no_option.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: legacy\n"
        "  sources:\n"
        "    - name: students_csv\n"
        "      type: csv\n"
        f"      path: {path}\n"
        "      separator: ';'\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        f"    path: {tmp_path / 'out.parquet'}\n",
        encoding="utf-8")
    normalized = etl.validate_config(etl.load_config(config_path),
                                     "config.yaml")
    assert "string_columns" not in normalized["pipeline"]["sources"][0]


def test_multiple_sources_keep_independent_string_columns(tmp_path):
    csv_one = tmp_path / "one.csv"
    csv_one.write_text("matricule;note\n001;15\n0007;12\n", encoding="utf-8")
    json_two = tmp_path / "two.json"
    write_json(json_two)

    config_path = tmp_path / "two_sources.yaml"
    config_path.write_text(
        "pipeline:\n"
        "  name: multi\n"
        "  sources:\n"
        "    - name: one\n"
        "      type: csv\n"
        f"      path: {csv_one}\n"
        "      separator: ';'\n"
        "      string_columns:\n"
        "        - matricule\n"
        "    - name: two\n"
        "      type: json\n"
        f"      path: {json_two}\n"
        "      string_columns:\n"
        "        - code_module\n"
        "  transforms: []\n"
        "  target:\n"
        "    type: parquet\n"
        f"    path: {tmp_path / 'out.parquet'}\n",
        encoding="utf-8")
    normalized = etl.validate_config(etl.load_config(config_path),
                                     "config.yaml")
    first, second = normalized["pipeline"]["sources"]
    assert first["string_columns"] == ["matricule"]
    assert second["string_columns"] == ["code_module"]

    connector_csv = get_source_connector("csv")
    connector_json = get_source_connector("json")
    assert list(connector_csv.extract(first).frame["matricule"]) == \
        ["001", "0007"]
    frame_two = connector_json.extract(second).frame
    assert list(frame_two["matricule"]) == ["001", 7]  # native, untouched
    assert list(frame_two["code_module"]) == ["BD01", "ANA01"]


# --------------------------------------------------------------------------- #
# 10. Connector contracts stay intact (registered types unchanged)
# --------------------------------------------------------------------------- #

def test_source_connector_registry_is_unchanged():
    assert set(SOURCE_CONNECTORS) == {
        "csv", "excel", "json", "parquet", "mongodb", "mysql", "postgres",
        "sqlite"}
    for type_name in SOURCE_CONNECTORS:
        connector = get_source_connector(type_name)
        assert any(field.get("key") == "string_columns"
                   for field in connector.form_fields()), (
            f"the {type_name} source must declare a String columns form "
            f"field for the Pipeline Configuration page")
