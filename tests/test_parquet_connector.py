"""Contract tests of the Parquet source connector (Phase 3.2).

Covered: extraction with PyArrow, DATA TYPE PRESERVATION (Parquet's stored
schema must survive into the DataFrame - nothing becomes a string), schema
inspection through the file footer, row counts, empty datasets, invalid or
missing files and the read-only guarantee.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import get_source_connector  # noqa: E402
from connectors.base import ExtractError, SourceMetadata  # noqa: E402
from connectors.parquet_source import extract_parquet, parquet_schema_info  # noqa: E402


@pytest.fixture
def typed_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "id": pd.array([1, 2, 3], dtype="int64"),
        "score": [1.5, 2.5, 3.5],
        "when": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
        "flag": [True, False, True],
        "label": ["alpha", "beta", "gamma"],
    })


@pytest.fixture
def parquet_file(tmp_path: Path, typed_frame: pd.DataFrame) -> Path:
    path = tmp_path / "transactions.parquet"
    typed_frame.to_parquet(path, engine="pyarrow", index=False)
    return path


def _connector_source(path):
    connector = get_source_connector("parquet")
    return connector, connector.normalize_config(
        {"name": "t", "type": "parquet", "path": str(path)})


# --------------------------------------------------------------------------- #
# Extraction and type preservation
# --------------------------------------------------------------------------- #


def test_valid_parquet_extraction(parquet_file):
    frame = extract_parquet(parquet_file)
    assert len(frame) == 3
    assert list(frame.columns) == ["id", "score", "when", "flag", "label"]
    assert frame.loc[0, "label"] == "alpha"


def test_data_types_are_preserved_not_stringified(parquet_file,
                                                  typed_frame):
    frame = extract_parquet(parquet_file)
    # The round-trip must keep the SAME pandas dtypes - a connector that
    # converts every column to strings would silently corrupt the data.
    assert list(frame.dtypes) == list(typed_frame.dtypes)
    assert str(frame["when"].dtype).startswith("datetime64")
    assert frame["flag"].dtype == bool
    assert frame["id"].dtype == "int64"
    assert frame["score"].dtype == "float64"


def test_connector_extract_result_structure(parquet_file):
    connector, source = _connector_source(parquet_file)
    result = connector.extract(source)
    assert result.source_type == "parquet"
    assert result.record_count == 3
    assert result.duration_s >= 0.0


# --------------------------------------------------------------------------- #
# Schema inspection
# --------------------------------------------------------------------------- #


def test_schema_info_reads_the_stored_schema_without_loading_data(
        parquet_file):
    info = parquet_schema_info(parquet_file)
    assert info["num_rows"] == 3
    assert info["format_version"]
    stored = {entry["column"]: entry["arrow_type"]
              for entry in info["parquet_schema"]}
    # PyArrow's stored types (the Parquet schema), not the pandas view:
    assert stored["id"] == "int64"
    assert stored["score"] == "double"
    assert stored["flag"] == "bool"
    assert stored["label"] == "string"


def test_metadata_reports_both_schemas(parquet_file):
    """Stored Arrow schema AND resulting pandas dtypes are both reported."""
    connector, source = _connector_source(parquet_file)
    metadata = connector.get_metadata(source)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True
    assert metadata.record_count == 3
    assert metadata.extra["num_rows"] == 3
    stored = {entry["column"]: entry["arrow_type"]
              for entry in metadata.extra["parquet_schema"]}
    pandas_dtypes = dict(zip(metadata.columns, metadata.dtypes))
    # stored schema is Arrow-typed ...
    assert stored["score"] == "double"
    # ... while the dtypes are the pandas view of the same data:
    assert pandas_dtypes["score"] == "float64"
    # and the two views describe the same columns:
    assert set(stored) == set(pandas_dtypes)


# --------------------------------------------------------------------------- #
# Error handling
# --------------------------------------------------------------------------- #


def test_missing_file(tmp_path):
    with pytest.raises(ExtractError, match="Parquet file not found"):
        extract_parquet(tmp_path / "missing.parquet")


def test_invalid_parquet_file(tmp_path):
    path = tmp_path / "bogus.parquet"
    path.write_text("not a parquet file", encoding="utf-8")
    with pytest.raises(ExtractError, match="Could not read Parquet file"):
        extract_parquet(path)


def test_unsupported_extension(tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("id\n1\n", encoding="utf-8")
    with pytest.raises(ExtractError, match="Unsupported Parquet file extension"):
        extract_parquet(path)


def test_connector_rejects_a_bad_extension_in_the_config():
    connector = get_source_connector("parquet")
    errors = connector.validate_config(
        {"name": "t", "type": "parquet", "path": "data.avro"})
    assert any("unsupported Parquet file extension" in error
               for error in errors)


def test_empty_dataset_is_a_valid_empty_source(tmp_path):
    path = tmp_path / "empty.parquet"
    pd.DataFrame({"a": pd.array([], dtype="int64")}).to_parquet(
        path, engine="pyarrow", index=False)
    connector, source = _connector_source(path)
    frame = connector.extract(source).frame
    assert len(frame) == 0
    metadata = connector.get_metadata(source)
    assert metadata.available is True
    assert metadata.record_count == 0
    assert metadata.extra["num_rows"] == 0


def test_metadata_reports_a_missing_file_without_raising(tmp_path):
    connector, source = _connector_source(tmp_path / "gone.parquet")
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert "not found" in metadata.error


def test_metadata_reports_an_invalid_file_without_raising(tmp_path):
    path = tmp_path / "bogus.parquet"
    path.write_text("garbage", encoding="utf-8")
    connector, source = _connector_source(path)
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert metadata.error


# --------------------------------------------------------------------------- #
# Config, preview, read-only guarantee
# --------------------------------------------------------------------------- #


def test_normalize_config_resolves_the_path(tmp_path):
    connector = get_source_connector("parquet")
    normalized = connector.normalize_config(
        {"name": "t", "type": "parquet", "path": "d.parquet"},
        base_dir=tmp_path)
    assert normalized["path"] == str(tmp_path / "d.parquet")


def test_unknown_options_are_rejected_by_validate_config(tmp_path):
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "t", "type": "parquet",
                                        "path": "d.parquet",
                                        "engine": "fastparquet"}],
                           "target": {"type": "postgres", "dsn": "d",
                                      "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="unknown option 'engine'"):
        etl.validate_config(config, "config.yaml")


def test_preview_limits_the_records(parquet_file):
    connector, source = _connector_source(parquet_file)
    assert len(connector.preview(source, limit=2)) == 2


def test_inspection_never_modifies_the_file(parquet_file):
    before = parquet_file.read_bytes()
    connector, source = _connector_source(parquet_file)
    connector.get_metadata(source)
    connector.preview(source)
    connector.extract(source)
    assert parquet_file.read_bytes() == before


def test_describe_for_display_and_cli_lines(parquet_file):
    connector, source = _connector_source(parquet_file)
    display = connector.describe_for_display(source)
    assert display["file_name"] == "transactions.parquet"
    lines = connector.cli_lines(source, mask_dsn=lambda d: d)
    assert any("transactions.parquet" in line and "pyarrow" in line
               for line in lines)
