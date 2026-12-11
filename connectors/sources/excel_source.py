"""Excel source connector (Phase 3.2) - .xlsx / .xlsm via openpyxl.

The connector reads one sheet of a workbook with pandas + openpyxl:

- the FIRST sheet is used when the configuration names none,
- ``sheet_name`` selects a sheet by name, ``sheet_index`` by position
  (0-based) - giving both is rejected instead of guessed,
- ``header`` selects the header row of the sheet (default 0, the first row).

Only ``.xlsx`` and ``.xlsm`` workbooks are supported (openpyxl does not read
the legacy ``.xls`` format and adding that dependency was deliberately not
justified). The workbook is only ever opened for reading - openpyxl never
writes back, so the original file cannot be modified.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata, apply_string_columns,
                             normalize_string_columns, resolve_config_path,
                             validate_string_columns)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

SUPPORTED_EXTENSIONS = frozenset({".xlsx", ".xlsm"})


def _check_extension(path: Path) -> None:
    """Reject files whose extension no supported Excel engine can read."""
    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
        supported = ", ".join(sorted(SUPPORTED_EXTENSIONS))
        raise ExtractError(
            f"Unsupported Excel file extension: {path.name}. The Excel "
            f"connector reads {supported} workbooks (legacy .xls is not "
            f"supported - re-save the file as .xlsx)."
        )


def load_excel_sheet(path: str | Path,
                     sheet_name: str | None = None,
                     sheet_index: int | None = None,
                     header: int = 0,
                     string_columns: Any = None,
                     label: str = "?") -> tuple[pd.DataFrame, str, list[str]]:
    """Read one sheet of an Excel workbook.

    Returns ``(frame, selected_sheet_name, all_sheet_names)`` so callers can
    show which sheet was selected and which sheets exist. Raises an
    :class:`ExtractError` with a clear message for a missing file, an
    invalid workbook, an unknown sheet or an out-of-range sheet index.

    ``string_columns`` (Phase A) names the columns converted to their text
    form during the extraction (preserving nulls). Documented limitation:
    an Excel cell stored NUMERICALLY as 1 and only visually formatted as
    001 arrives here as the number 1 - the original textual intent cannot
    reliably be reconstructed from a numeric cell, so the string value is
    "1". Store identifiers as TEXT cells in the workbook for exact
    preservation.
    """
    excel_path = Path(path)
    _check_extension(excel_path)
    if not excel_path.is_file():
        raise ExtractError(
            f"Excel file not found: {excel_path}. Relative paths are "
            f"resolved against the directory of the configuration file."
        )

    try:
        book = pd.ExcelFile(excel_path, engine="openpyxl")
    except Exception as exc:                 # BadZipFile, ValueError, OSError...
        raise ExtractError(
            f"Could not open Excel workbook {excel_path.name}: {exc}. "
            f"Is it a valid .xlsx or .xlsm file?"
        ) from exc

    sheet_names = list(book.sheet_names)
    if sheet_name is not None:
        if str(sheet_name) not in sheet_names:
            raise ExtractError(
                f"Sheet '{sheet_name}' not found in {excel_path.name}. "
                f"Available sheets: {', '.join(sheet_names)}."
            )
        selected = str(sheet_name)
    elif sheet_index is not None:
        if not 0 <= int(sheet_index) < len(sheet_names):
            raise ExtractError(
                f"Sheet index {sheet_index} is out of range for "
                f"{excel_path.name}: the workbook has "
                f"{len(sheet_names)} sheet(s) (indices 0.."
                f"{len(sheet_names) - 1})."
            )
        selected = sheet_names[int(sheet_index)]
    else:
        selected = sheet_names[0]            # the first sheet, as documented

    try:
        frame = pd.read_excel(book, sheet_name=selected, header=int(header))
    except ValueError as exc:
        raise ExtractError(
            f"Could not read sheet '{selected}' of {excel_path.name} with "
            f"header row {header}: {exc}"
        ) from exc
    except OSError as exc:
        raise ExtractError(
            f"Could not read Excel workbook {excel_path.name}: {exc}"
        ) from exc

    frame = apply_string_columns(
        frame, string_columns, label=label,
        location=f"sheet '{selected}' of {excel_path.name}")
    log.info("Extracted %d record(s) from Excel file %s (sheet '%s')",
             len(frame), excel_path, selected)
    return frame, selected, sheet_names


class ExcelSourceConnector(SourceConnector):
    """Reads .xlsx / .xlsm workbooks configured with ``path``.

    The file is opened read-only on every call and never written back, so
    the original workbook is never modified. Metadata reports the available
    sheet names and which sheet is selected for the ETL.
    """

    type_name = "excel"
    display_name = "Excel"
    description = ("Read the records of one sheet from an Excel workbook "
                   "(.xlsx / .xlsm), selected by name, by index or the "
                   "first sheet by default.")
    explorer_kind = "file"
    explorer_title = "Excel workbooks"
    required_options = frozenset({"path"})
    # 'string_columns' (Phase A): business-key columns kept as text.
    optional_options = frozenset(
        {"sheet_name", "sheet_index", "header", "string_columns"})
    supports_batching = True
    batch_limitation = ("workbooks stream through openpyxl read-only mode; "
                        "duplicated column names in the header row are "
                        "rejected instead of being renamed")
    config_form = (
        {"key": "path", "label": "Workbook path", "kind": "path",
         "help": "Excel workbook (.xlsx / .xlsm); relative paths resolve "
                 "against the config file."},
        {"key": "sheet_name", "label": "Sheet name", "kind": "text",
         "help": "Name of the sheet to read (leave empty together with the "
                 "index below to use the first sheet)."},
        {"key": "sheet_index", "label": "Sheet index", "kind": "int",
         "help": "Zero-based index of the sheet to read (used when no sheet "
                 "name is given)."},
        {"key": "header", "label": "Header row", "kind": "int",
         "help": "Zero-based row index that holds the column names "
                 "(default: 0 = first row)."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated columns to keep AS TEXT (business "
                 "identifiers such as matricule). Store them as TEXT cells: "
                 "a cell stored numerically as 1 cannot be read back as "
                 "'001'. No surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        """Extension, sheet selection and header row checks."""
        errors: list[str] = []
        label = str(source.get("name", "?"))

        suffix = Path(str(source.get("path", ""))).suffix.lower()
        if suffix and suffix not in SUPPORTED_EXTENSIONS:
            supported = ", ".join(sorted(SUPPORTED_EXTENSIONS))
            errors.append(
                f"Source '{label}': unsupported Excel file extension "
                f"{suffix!r}. Supported: {supported} (legacy .xls is not "
                f"supported)."
            )

        sheet_name = source.get("sheet_name")
        sheet_index = source.get("sheet_index")
        if sheet_name is not None and sheet_index is not None:
            errors.append(
                f"Source '{label}': provide either 'sheet_name' or "
                f"'sheet_index', not both."
            )
        if sheet_name is not None and \
                (not isinstance(sheet_name, str) or not sheet_name.strip()):
            errors.append(
                f"Source '{label}': 'sheet_name' must be a non-empty string."
            )
        if sheet_index is not None and (
                isinstance(sheet_index, bool)
                or not isinstance(sheet_index, int)
                or sheet_index < 0):
            errors.append(
                f"Source '{label}': 'sheet_index' must be a whole number "
                f">= 0 (0-based position of the sheet)."
            )

        header = source.get("header")
        if header is not None and (
                isinstance(header, bool) or not isinstance(header, int)
                or header < 0):
            errors.append(
                f"Source '{label}': 'header' must be a whole number >= 0 "
                f"(the row containing the column names)."
            )
        errors.extend(validate_string_columns(source))
        return errors

    def normalize_config(self, source, base_dir=None, expand=None):
        """Resolve the file path and fill in the header default."""
        normalized = dict(source)
        normalized["path"] = resolve_config_path(normalized.get("path"),
                                                 base_dir)
        normalized["header"] = normalized.get("header", 0)
        return normalized

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        frame, _selected, _names = load_excel_sheet(
            source["path"],
            sheet_name=source.get("sheet_name"),
            sheet_index=source.get("sheet_index"),
            header=int(source.get("header", 0)),
            string_columns=source.get("string_columns"),
            label=str(source.get("name", "?")),
        )
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def _selected_sheet_name(self, book, excel_path: Path) -> str:
        """Resolve the configured sheet exactly like load_excel_sheet does."""
        sheet_names = list(book.sheetnames)
        sheet_name = self._batch_sheet_name
        sheet_index = self._batch_sheet_index
        if sheet_name is not None:
            if str(sheet_name) not in sheet_names:
                raise ExtractError(
                    f"Sheet '{sheet_name}' not found in {excel_path.name}. "
                    f"Available sheets: {', '.join(sheet_names)}."
                )
            return str(sheet_name)
        if sheet_index is not None:
            if not 0 <= int(sheet_index) < len(sheet_names):
                raise ExtractError(
                    f"Sheet index {sheet_index} is out of range for "
                    f"{excel_path.name}: the workbook has "
                    f"{len(sheet_names)} sheet(s) (indices 0.."
                    f"{len(sheet_names) - 1})."
                )
            return sheet_names[int(sheet_index)]
        return sheet_names[0]                    # the first sheet, as documented

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        """Stream one sheet in bounded batches via openpyxl READ-ONLY mode.

        ``read_only=True`` walks the sheet's rows lazily, so a workbook is
        never loaded into memory as a whole (this is the most appropriate
        streaming method available for .xlsx - documented in the README).
        The sheet selection and the header row behave exactly like the full
        extraction; the one documented difference: pandas renames duplicate
        header cells (``x``, ``x.1``) - the batch reader refuses them with a
        clear error instead, because silently renamed columns would change
        the transformation semantics.
        """
        self._batch_sheet_name = source.get("sheet_name")
        self._batch_sheet_index = source.get("sheet_index")
        header_row = int(source.get("header", 0))
        excel_path = Path(source["path"])
        _check_extension(excel_path)
        if not excel_path.is_file():
            raise ExtractError(
                f"Excel file not found: {excel_path}. Relative paths are "
                f"resolved against the directory of the configuration file."
            )
        try:
            from openpyxl import load_workbook
        except ImportError as exc:               # pragma: no cover - dep guard
            raise ExtractError(
                "The openpyxl package is not installed (required by the "
                "Excel connector).") from exc
        try:
            book = load_workbook(str(excel_path), read_only=True,
                                 data_only=True)
        except Exception as exc:                 # BadZipFile, ValueError, ...
            raise ExtractError(
                f"Could not open Excel workbook {excel_path.name}: {exc}. "
                f"Is it a valid .xlsx or .xlsm file?") from exc
        try:
            selected = self._selected_sheet_name(book, excel_path)
            sheet = book[selected]
            columns: list | None = None
            header_seen = -1
            rows: list[tuple] = []
            for row in sheet.iter_rows(values_only=True):
                header_seen += 1
                if header_seen < header_row:
                    continue                     # rows above the header row
                if header_seen == header_row:
                    columns = list(row)
                    duplicates = sorted({str(name) for name in columns
                                         if columns.count(name) > 1
                                         and name is not None})
                    if duplicates:
                        raise ExtractError(
                            f"The header row {header_row} of sheet "
                            f"'{selected}' in {excel_path.name} has "
                            f"duplicate column name(s): {', '.join(duplicates)}. "
                            f"Batch extraction refuses duplicated names "
                            f"(the full reader would rename them) - rename "
                            f"them in the workbook.")
                    # Same string-column check as the full extraction, run
                    # once against the header: batches stay identical to
                    # the non-batched result.
                    configured = normalize_string_columns(
                        source.get("string_columns"))
                    missing = [name for name in configured
                               if name not in {str(c) for c in columns}]
                    if missing:
                        raise ExtractError(
                            f"Source '{str(source.get('name', '?'))}': "
                            f"'string_columns' names column(s) that do not "
                            f"exist in sheet '{selected}' of "
                            f"{excel_path.name}: {', '.join(missing)}. "
                            f"Available columns: "
                            f"{', '.join(str(c) for c in columns) or '(none)'}"
                            f". Column names are case-sensitive - check the "
                            f"'string_columns' configuration.")
                    continue
                if all(value is None for value in row):
                    continue                     # fully empty spreadsheet row
                rows.append(row)
                if len(rows) >= batch_size:
                    yield apply_string_columns(
                        pd.DataFrame(rows, columns=columns),
                        source.get("string_columns"),
                        label=str(source.get("name", "?")),
                        location=f"sheet '{selected}' of {excel_path.name}")
                    rows = []
            if rows:
                yield apply_string_columns(
                    pd.DataFrame(rows, columns=columns),
                    source.get("string_columns"),
                    label=str(source.get("name", "?")),
                    location=f"sheet '{selected}' of {excel_path.name}")
            elif columns is not None:
                # Header but no data rows: one empty batch, exactly like the
                # full extraction returns an empty DataFrame with columns.
                yield apply_string_columns(
                    pd.DataFrame(rows, columns=columns),
                    source.get("string_columns"),
                    label=str(source.get("name", "?")),
                    location=f"sheet '{selected}' of {excel_path.name}")
        except OSError as exc:
            raise ExtractError(
                f"Could not read Excel workbook {excel_path.name}: {exc}") from exc
        finally:
            book.close()

    def get_metadata(self, source: dict) -> SourceMetadata:
        """Availability, sheet list, selected sheet and schema (never raises).

        The workbook is opened read-only; nothing is ever written back.
        """
        excel_path = Path(str(source.get("path", "")))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=False,
            extra={"file_name": excel_path.name, "location": str(excel_path),
                   "header_row": int(source.get("header", 0))},
        )
        if not excel_path.is_file():
            metadata.error = (
                f"File not found: {excel_path.name}. Relative paths "
                f"are resolved against the config.yaml directory."
            )
            return metadata
        try:
            frame, selected, sheet_names = load_excel_sheet(
                excel_path,
                sheet_name=source.get("sheet_name"),
                sheet_index=source.get("sheet_index"),
                header=int(source.get("header", 0)),
                string_columns=source.get("string_columns"),
                label=str(source.get("name", "?")),
            )
        except ExtractError as exc:
            metadata.error = str(exc)
            return metadata
        except OSError as exc:               # defensive: never raise here
            metadata.error = f"Could not read {excel_path.name}: {exc}"
            return metadata

        metadata.available = True
        metadata.columns = [str(column) for column in frame.columns]
        metadata.dtypes = [str(dtype) for dtype in frame.dtypes]
        metadata.record_count = len(frame)
        metadata.extra["column_count"] = len(frame.columns)
        metadata.extra["sheet_names"] = sheet_names
        metadata.extra["selected_sheet"] = selected
        if source.get("sheet_name") is not None:
            metadata.extra["sheet_selection"] = f"name '{source['sheet_name']}'"
        elif source.get("sheet_index") is not None:
            metadata.extra["sheet_selection"] = f"index {source['sheet_index']}"
        else:
            metadata.extra["sheet_selection"] = "first sheet (default)"
        return metadata

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """First records of the selected sheet (read-only).

        The SAME string-column rules as the real extraction apply, so the
        preview and the ETL never disagree about identifier types.
        """
        frame, _selected, _names = load_excel_sheet(
            source["path"],
            sheet_name=source.get("sheet_name"),
            sheet_index=source.get("sheet_index"),
            header=int(source.get("header", 0)),
            string_columns=source.get("string_columns"),
            label=str(source.get("name", "?")),
        )
        return frame.head(limit)

    def test_connection(self, source: dict) -> dict:
        """A file source is 'connected' when the file exists and is readable."""
        metadata = self.get_metadata(source)
        return {"available": metadata.available, "error": metadata.error}

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw Excel source (no secrets)."""
        display = {
            "file_name": Path(str(source.get("path", ""))).name,
            "path": str(source.get("path", "")),
        }
        if source.get("sheet_name") is not None:
            display["sheet_name"] = str(source["sheet_name"])
        if source.get("sheet_index") is not None:
            display["sheet_index"] = int(source["sheet_index"])
        if source.get("header") is not None:
            display["header"] = int(source["header"])
        if source.get("string_columns") is not None:
            display["string_columns"] = normalize_string_columns(
                source.get("string_columns"))
        return display

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """One line describing the Excel source for ``validate-config``."""
        if source.get("sheet_name") is not None:
            sheet = f"sheet_name={source['sheet_name']!r}"
        elif source.get("sheet_index") is not None:
            sheet = f"sheet_index={source['sheet_index']}"
        else:
            sheet = "first sheet"
        return [f"  - {source.get('name')} (excel): {source.get('path')} "
                f"[{sheet}, header={source.get('header', 0)}]"]
