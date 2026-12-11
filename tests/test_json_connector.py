"""Contract tests of the JSON / JSON Lines source connector (Phase 3.2).

Covered: standard JSON arrays of flat objects, JSON Lines, option
validation, empty/invalid/missing files, nested structures (rejected, never
silently flattened), configurable encoding, metadata and preview structure
and the fact that the file is only ever read.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import get_source_connector  # noqa: E402
from connectors.base import ExtractError, SourceMetadata  # noqa: E402
from connectors.json_source import extract_json  # noqa: E402


RECORDS = [
    {"id": 1, "name": "Alice", "city": "Paris"},
    {"id": 2, "name": "Bob", "city": "Lyon"},
]


@pytest.fixture
def records_file(tmp_path: Path) -> Path:
    path = tmp_path / "customers.json"
    path.write_text(json.dumps(RECORDS), encoding="utf-8")
    return path


@pytest.fixture
def jsonl_file(tmp_path: Path) -> Path:
    path = tmp_path / "events.jsonl"
    path.write_text(
        '{"id": 1, "name": "Alice", "city": "Paris"}\n'
        "\n"
        '{"id": 2, "name": "Bob", "city": "Lyon"}\n',
        encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# Extraction
# --------------------------------------------------------------------------- #


def test_standard_json_array_of_objects(records_file):
    frame = extract_json(records_file)
    assert list(frame.columns) == ["id", "name", "city"]
    assert len(frame) == 2
    assert frame["id"].tolist() == [1, 2]          # numbers stay numbers
    assert frame.loc[0, "city"] == "Paris"


def test_json_lines_mode(jsonl_file):
    frame = extract_json(jsonl_file, lines=True)
    assert len(frame) == 2                          # blank line skipped
    assert list(frame.columns) == ["id", "name", "city"]
    assert frame["name"].tolist() == ["Alice", "Bob"]


def test_connector_extract_uses_the_configured_mode(records_file):
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(records_file)})
    result = connector.extract(source)
    assert result.source_name == "c"
    assert result.source_type == "json"
    assert result.record_count == 2
    assert result.duration_s >= 0.0
    assert isinstance(result.frame, pd.DataFrame)


def test_records_with_different_keys_become_missing_values(tmp_path):
    path = tmp_path / "partial.json"
    path.write_text(json.dumps(
        [{"id": 1, "name": "Alice"}, {"id": 2, "city": "Lyon"}]),
        encoding="utf-8")
    frame = extract_json(path)
    assert pd.isna(frame.loc[1, "name"])            # real NaN, not "nan"
    assert frame.loc[0, "name"] == "Alice"


def test_configurable_encoding(tmp_path):
    path = tmp_path / "latin.json"
    path.write_text(json.dumps([{"nom": "Caf\u00e9"}], ensure_ascii=False),
                    encoding="latin-1")
    assert extract_json(path, encoding="latin-1").loc[0, "nom"] == "Café"
    with pytest.raises(ExtractError, match="encoding"):
        extract_json(path, encoding="utf-8")


# --------------------------------------------------------------------------- #
# Error handling
# --------------------------------------------------------------------------- #


def test_missing_file_raises_a_clear_error(tmp_path):
    with pytest.raises(ExtractError, match="JSON file not found"):
        extract_json(tmp_path / "nope.json")


def test_empty_file_raises_a_clear_error(tmp_path):
    path = tmp_path / "empty.json"
    path.write_text("   \n", encoding="utf-8")
    with pytest.raises(ExtractError, match="empty"):
        extract_json(path)


def test_invalid_json_reports_line_and_position(tmp_path):
    path = tmp_path / "broken.json"
    path.write_text('[{"id": 1},\n{"id": 2,,}]', encoding="utf-8")
    with pytest.raises(ExtractError, match=r"Invalid JSON .*line 2"):
        extract_json(path)


def test_invalid_json_line_names_the_offending_line(tmp_path):
    path = tmp_path / "broken.jsonl"
    path.write_text('{"id": 1}\nnot json at all\n', encoding="utf-8")
    with pytest.raises(ExtractError, match="line 2"):
        extract_json(path, lines=True)


def test_single_json_object_is_rejected_with_guidance(tmp_path):
    path = tmp_path / "one.json"
    path.write_text('{"id": 1, "name": "Alice"}', encoding="utf-8")
    with pytest.raises(ExtractError, match="ARRAY of objects|lines: true"):
        extract_json(path)


def test_object_wrapping_a_dataset_is_rejected(tmp_path):
    path = tmp_path / "values.json"
    path.write_text(json.dumps({"columns": ["id"], "data": [[1], [2]]}),
                    encoding="utf-8")
    # A single JSON object (whatever its keys) is not a supported structure:
    # the connector says which structures ARE supported instead of guessing.
    with pytest.raises(ExtractError, match="supported JSON structure|ARRAY"):
        extract_json(path)


def test_nested_objects_are_not_silently_flattened(tmp_path):
    path = tmp_path / "nested.json"
    path.write_text(json.dumps([
        {"id": 1, "address": {"street": "Main St"}},
        {"id": 2, "address": {"street": "Rue"}},
    ]), encoding="utf-8")
    with pytest.raises(ExtractError, match="nested|'address'"):
        extract_json(path)


def test_nested_arrays_are_rejected_too(tmp_path):
    path = tmp_path / "tags.json"
    path.write_text(json.dumps([{"id": 1, "tags": ["a", "b"]}]),
                    encoding="utf-8")
    with pytest.raises(ExtractError, match="nested|'tags'"):
        extract_json(path)


def test_non_object_entries_are_rejected(tmp_path):
    path = tmp_path / "scalars.json"
    path.write_text(json.dumps([1, 2, 3]), encoding="utf-8")
    with pytest.raises(ExtractError, match="not a JSON object"):
        extract_json(path)


def test_json_line_that_is_not_an_object_is_rejected(tmp_path):
    path = tmp_path / "scalar.jsonl"
    path.write_text('42\n', encoding="utf-8")
    with pytest.raises(ExtractError, match="one flat object per line"):
        extract_json(path, lines=True)


# --------------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------------- #


def test_connector_rejects_unknown_orientation():
    connector = get_source_connector("json")
    errors = connector.validate_config(
        {"name": "j", "type": "json", "path": "a.json",
         "orientation": "split"})
    assert any("unsupported orientation" in error for error in errors)


def test_connector_rejects_orientation_and_lines_together():
    connector = get_source_connector("json")
    errors = connector.validate_config(
        {"name": "j", "type": "json", "path": "a.json",
         "orientation": "records", "lines": True})
    assert any("not both" in error for error in errors)


def test_connector_rejects_a_non_boolean_lines_option():
    connector = get_source_connector("json")
    errors = connector.validate_config(
        {"name": "j", "type": "json", "path": "a.json", "lines": "yes"})
    assert any("'lines' must be a boolean" in error for error in errors)


def test_connector_rejects_an_unknown_encoding():
    connector = get_source_connector("json")
    errors = connector.validate_config(
        {"name": "j", "type": "json", "path": "a.json", "encoding": "utf-42"})
    assert any("codec name" in error for error in errors)


def test_connector_accepts_a_valid_configuration():
    connector = get_source_connector("json")
    assert connector.validate_config(
        {"name": "j", "type": "json", "path": "a.json", "lines": True,
         "encoding": "utf-8"}) == []


def test_unknown_options_are_rejected_by_validate_config(tmp_path):
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "j", "type": "json",
                                        "path": "a.json", "flatten": True}],
                           "target": {"type": "postgres", "dsn": "d",
                                      "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="unknown option 'flatten'"):
        etl.validate_config(config, "config.yaml")


def test_normalize_config_resolves_the_path_and_defaults(tmp_path):
    connector = get_source_connector("json")
    normalized = connector.normalize_config(
        {"name": "j", "type": "json", "path": "a.json"}, base_dir=tmp_path)
    assert normalized["path"] == str(tmp_path / "a.json")
    assert normalized["lines"] is False
    assert normalized["encoding"] == "utf-8"


# --------------------------------------------------------------------------- #
# Metadata / preview / test_connection (never raise)
# --------------------------------------------------------------------------- #


def test_metadata_structure_of_a_valid_file(records_file):
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(records_file)})
    metadata = connector.get_metadata(source)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True
    assert metadata.error is None
    assert metadata.columns == ["id", "name", "city"]
    assert metadata.record_count == 2
    assert metadata.extra["structure"] == "records"
    assert metadata.extra["encoding"] == "utf-8"
    assert metadata.extra["file_name"] == "customers.json"


def test_metadata_of_json_lines_reports_the_structure(jsonl_file):
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "e", "type": "json", "path": str(jsonl_file), "lines": True})
    metadata = connector.get_metadata(source)
    assert metadata.available is True
    assert metadata.extra["structure"] == "json-lines"


def test_metadata_reports_a_missing_file_without_raising(tmp_path):
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(tmp_path / "gone.json")})
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert "not found" in metadata.error


def test_metadata_reports_invalid_json_without_raising(tmp_path):
    path = tmp_path / "broken.json"
    path.write_text("{oops", encoding="utf-8")
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(path)})
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert "Invalid JSON" in metadata.error


def test_preview_limits_the_records(records_file):
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(records_file)})
    preview = connector.preview(source, limit=1)
    assert len(preview) == 1


def test_test_connection_never_raises(tmp_path):
    connector = get_source_connector("json")
    assert connector.test_connection(connector.normalize_config(
        {"name": "c", "type": "json",
         "path": str(tmp_path / "missing.json")}))["available"] is False
    ok = connector.test_connection(connector.normalize_config(
        {"name": "c", "type": "json",
         "path": str(tmp_path / "missing.json")}))
    assert ok["error"]


# --------------------------------------------------------------------------- #
# Read-only guarantee + CLI/UI description
# --------------------------------------------------------------------------- #


def test_inspection_never_modifies_the_file(records_file):
    before = records_file.read_bytes()
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(records_file)})
    connector.get_metadata(source)
    connector.preview(source)
    connector.extract(source)
    assert records_file.read_bytes() == before


def test_describe_for_display_has_no_secret_and_enough_detail(records_file):
    connector = get_source_connector("json")
    source = {"name": "c", "type": "json", "path": str(records_file),
              "lines": False, "encoding": "utf-8"}
    display = connector.describe_for_display(source)
    assert display["file_name"] == "customers.json"
    assert display["structure"] == "records"
    assert display["encoding"] == "utf-8"


def test_cli_lines_describe_the_source(records_file):
    connector = get_source_connector("json")
    source = connector.normalize_config(
        {"name": "c", "type": "json", "path": str(records_file),
         "lines": True})
    lines = connector.cli_lines(source, mask_dsn=lambda d: d)
    assert any("customers.json" in line and "json-lines" in line
               for line in lines)
