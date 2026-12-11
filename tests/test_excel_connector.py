"""Contract tests of the Excel source connector (Phase 3.2).

Covered: sheet selection by name / index / first-sheet default, the sheet
metadata the Data Sources page shows, configurable header row, empty sheets,
missing files, invalid workbooks, unsupported extensions, and the guarantee
that the original workbook is never modified.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402  (import after the sys.path tweak above)
from connectors import get_source_connector  # noqa: E402
from connectors.base import ExtractError, SourceMetadata  # noqa: E402
from connectors.excel_source import load_excel_sheet  # noqa: E402


@pytest.fixture
def workbook(tmp_path: Path) -> Path:
    """A workbook with three sheets: two with data, one empty."""
    path = tmp_path / "employees.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame({"id": [1, 2, 3],
                      "nom": ["Ali", "Sarah", "Marc"],
                      "email": ["ali@mail.com", "sarah@mail.com",
                                "marc@mail.com"]}).to_excel(
            writer, sheet_name="Employees", index=False)
        pd.DataFrame({"city": ["Paris", "Lyon"]}).to_excel(
            writer, sheet_name="Cities", index=False)
        pd.DataFrame().to_excel(writer, sheet_name="EmptySheet", index=False)
    return path


def _connector_source(path, **options):
    connector = get_source_connector("excel")
    source = {"name": "w", "type": "excel", "path": str(path)}
    source.update(options)
    return connector, connector.normalize_config(source)


# --------------------------------------------------------------------------- #
# Extraction and sheet selection
# --------------------------------------------------------------------------- #


def test_first_sheet_is_the_default(workbook):
    frame, selected, names = load_excel_sheet(workbook)
    assert selected == "Employees"
    assert names == ["Employees", "Cities", "EmptySheet"]
    assert len(frame) == 3


def test_sheet_selection_by_name(workbook):
    connector, source = _connector_source(workbook, sheet_name="Cities")
    frame = connector.extract(source).frame
    assert frame["city"].tolist() == ["Paris", "Lyon"]


def test_sheet_selection_by_index(workbook):
    connector, source = _connector_source(workbook, sheet_index=1)
    assert connector.extract(source).frame["city"].tolist() == ["Paris", "Lyon"]


def test_extract_result_structure(workbook):
    connector, source = _connector_source(workbook, sheet_name="Employees")
    result = connector.extract(source)
    assert result.source_type == "excel"
    assert result.source_name == "w"
    assert result.record_count == 3
    assert result.duration_s >= 0.0


def test_configurable_header_row(tmp_path):
    path = tmp_path / "offset.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame([["report header"], [],
                      ["id", "nom"], [1, "Ali"], [2, "Sarah"]]).to_excel(
            writer, sheet_name="S", index=False, header=False)
    connector, source = _connector_source(path, sheet_name="S", header=2)
    frame = connector.extract(source).frame
    assert list(frame.columns) == ["id", "nom"]
    assert len(frame) == 2


# --------------------------------------------------------------------------- #
# Error handling
# --------------------------------------------------------------------------- #


def test_missing_file(tmp_path):
    with pytest.raises(ExtractError, match="Excel file not found"):
        load_excel_sheet(tmp_path / "missing.xlsx")


def test_unknown_sheet_name_lists_the_available_sheets(workbook):
    with pytest.raises(ExtractError,
                       match="Sheet 'Nope' not found.*Employees, Cities"):
        load_excel_sheet(workbook, sheet_name="Nope")


def test_sheet_index_out_of_range(workbook):
    with pytest.raises(ExtractError, match="out of range.*3 sheet"):
        load_excel_sheet(workbook, sheet_index=7)


def test_invalid_workbook(tmp_path):
    path = tmp_path / "bogus.xlsx"
    path.write_text("this is not a zip file", encoding="utf-8")
    with pytest.raises(ExtractError, match="valid .xlsx"):
        load_excel_sheet(path)


def test_unsupported_extension_is_rejected(tmp_path):
    path = tmp_path / "legacy.xls"
    path.write_text("old binary stuff", encoding="utf-8")
    with pytest.raises(ExtractError, match="Unsupported Excel file extension"):
        load_excel_sheet(path)


def test_empty_sheet_returns_an_empty_dataframe(workbook):
    frame, selected, _names = load_excel_sheet(workbook, sheet_name="EmptySheet")
    assert selected == "EmptySheet"
    assert len(frame) == 0


def test_metadata_of_an_empty_sheet_is_available_with_zero_records(workbook):
    connector, source = _connector_source(workbook, sheet_name="EmptySheet")
    metadata = connector.get_metadata(source)
    assert metadata.available is True
    assert metadata.record_count == 0


# --------------------------------------------------------------------------- #
# Configuration validation
# --------------------------------------------------------------------------- #


def test_connector_rejects_an_unsupported_extension_in_the_config():
    connector = get_source_connector("excel")
    errors = connector.validate_config(
        {"name": "w", "type": "excel", "path": "old.xls"})
    assert any("unsupported Excel file extension" in error for error in errors)


def test_connector_rejects_sheet_name_and_index_together():
    connector = get_source_connector("excel")
    errors = connector.validate_config(
        {"name": "w", "type": "excel", "path": "a.xlsx", "sheet_name": "S",
         "sheet_index": 0})
    assert any("not both" in error for error in errors)


def test_connector_rejects_a_bad_sheet_index():
    connector = get_source_connector("excel")
    errors = connector.validate_config(
        {"name": "w", "type": "excel", "path": "a.xlsx", "sheet_index": -1})
    assert any("'sheet_index' must be" in error for error in errors)
    errors = connector.validate_config(
        {"name": "w", "type": "excel", "path": "a.xlsx", "sheet_index": "0"})
    assert any("'sheet_index' must be" in error for error in errors)


def test_connector_rejects_a_bad_header_row():
    connector = get_source_connector("excel")
    errors = connector.validate_config(
        {"name": "w", "type": "excel", "path": "a.xlsx", "header": -2})
    assert any("'header' must be" in error for error in errors)


def test_connector_accepts_a_valid_configuration(workbook):
    connector = get_source_connector("excel")
    assert connector.validate_config(
        {"name": "w", "type": "excel", "path": str(workbook),
         "sheet_name": "Employees", "header": 0}) == []


def test_unknown_options_are_rejected_by_validate_config(tmp_path):
    config = {"pipeline": {"name": "p", "transforms": [],
                           "sources": [{"name": "w", "type": "excel",
                                        "path": "a.xlsx", "sheet": "S"}],
                           "target": {"type": "postgres", "dsn": "d",
                                      "table": "t"}}}
    with pytest.raises(etl.ConfigError, match="unknown option 'sheet'"):
        etl.validate_config(config, "config.yaml")


def test_normalize_config_resolves_the_path(tmp_path):
    connector = get_source_connector("excel")
    normalized = connector.normalize_config(
        {"name": "w", "type": "excel", "path": "a.xlsx"}, base_dir=tmp_path)
    assert normalized["path"] == str(tmp_path / "a.xlsx")
    assert normalized["header"] == 0


# --------------------------------------------------------------------------- #
# Metadata / preview / read-only guarantee
# --------------------------------------------------------------------------- #


def test_metadata_reports_sheets_and_the_selected_sheet(workbook):
    connector, source = _connector_source(workbook, sheet_name="Cities")
    metadata = connector.get_metadata(source)
    assert isinstance(metadata, SourceMetadata)
    assert metadata.available is True
    assert metadata.columns == ["city"]
    assert metadata.record_count == 2
    assert metadata.extra["sheet_names"] == ["Employees", "Cities",
                                             "EmptySheet"]
    assert metadata.extra["selected_sheet"] == "Cities"
    assert metadata.extra["sheet_selection"] == "name 'Cities'"


def test_metadata_selection_labels_for_index_and_default(workbook):
    connector, source = _connector_source(workbook, sheet_index=0)
    assert connector.get_metadata(source).extra["sheet_selection"] == \
        "index 0"
    connector, source = _connector_source(workbook)
    assert connector.get_metadata(source).extra["sheet_selection"] == \
        "first sheet (default)"


def test_metadata_reports_a_missing_file_without_raising(tmp_path):
    connector, source = _connector_source(tmp_path / "gone.xlsx")
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert "not found" in metadata.error


def test_metadata_reports_an_invalid_workbook_without_raising(tmp_path):
    path = tmp_path / "bogus.xlsx"
    path.write_text("not excel", encoding="utf-8")
    connector, source = _connector_source(path)
    metadata = connector.get_metadata(source)
    assert metadata.available is False
    assert metadata.error


def test_preview_limits_the_records(workbook):
    connector, source = _connector_source(workbook, sheet_name="Employees")
    assert len(connector.preview(source, limit=2)) == 2


def test_the_original_workbook_is_never_modified(workbook):
    before = workbook.read_bytes()
    stat_before = workbook.stat().st_mtime
    connector, source = _connector_source(workbook, sheet_name="Employees")
    connector.get_metadata(source)
    connector.preview(source)
    connector.extract(source)
    time.sleep(0.02)
    assert workbook.read_bytes() == before
    assert workbook.stat().st_mtime == stat_before


def test_describe_for_display_and_cli_lines(workbook):
    connector, source = _connector_source(workbook, sheet_name="Cities")
    display = connector.describe_for_display(source)
    assert display["file_name"] == "employees.xlsx"
    assert display["sheet_name"] == "Cities"
    lines = connector.cli_lines(source, mask_dsn=lambda d: d)
    assert any("employees.xlsx" in line and "sheet_name='Cities'" in line
               for line in lines)
