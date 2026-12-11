"""CSV file source connector (Phase 3.1).

The extraction code is the working Phase 1 implementation, moved unchanged
from ``etl.py``: same pandas call, same error messages, same logging. What
is new is only the surrounding contract (metadata, preview, availability),
which the engine and the interface obtain through the registry instead of
hardcoded type checks.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd

from connectors.base import (ExtractionResult, ExtractError,
                            SourceConnector, SourceMetadata,
                            normalize_string_columns, validate_string_columns)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")


def _csv_string_dtype(csv_path: Path, separator: str,
                      string_columns: Any, label: str) -> dict[str, str] | None:
    """pandas ``dtype`` map reading the configured columns as strings.

    The header is read first (nrows=0) so a configured column that the file
    does not have is reported with a clear, source-specific error BEFORE any
    data is parsed - instead of letting pandas fail (or worse, ignore the
    unknown column) mid-extraction. Column presence is checked against the
    real header, so connector-specific discovery comes free.
    """
    columns = normalize_string_columns(string_columns)
    if not columns:
        return None
    try:
        header = pd.read_csv(csv_path, sep=separator, nrows=0)
    except (pd.errors.EmptyDataError, pd.errors.ParserError, ValueError,
            OSError):
        # Raised again with the SAME messages by the real read below; the
        # dtype check never replaces or hides the extraction error.
        return None
    missing = [name for name in columns if name not in header.columns]
    if missing:
        available = ", ".join(str(column) for column in header.columns) \
            or "(none)"
        raise ExtractError(
            f"Source '{label}': 'string_columns' names column(s) that do "
            f"not exist in the CSV file {csv_path.name}: "
            f"{', '.join(missing)}. Available columns: {available}. "
            f"Column names are case-sensitive - check the "
            f"'string_columns' configuration."
        )
    # dtype at READ time: pandas never gets the chance to infer '001' as 1.
    return {name: str for name in columns}


def _source_extract_csv(source: dict, path: str | Path,
                        separator: str) -> pd.DataFrame:
    """extract_csv with the Phase A option only when it is configured.

    Without 'string_columns' the call is the historical two-argument one
    (default behaviour and every existing caller unchanged); with the
    option the columns are read as strings at file-read time.
    """
    string_columns = source.get("string_columns")
    if normalize_string_columns(string_columns):
        return extract_csv(path, separator, string_columns=string_columns,
                           label=str(source.get("name", "?")))
    return extract_csv(path, separator)


def extract_csv(path: str | Path, separator: str = ",",
                string_columns: Any = None,
                label: str = "?") -> pd.DataFrame:
    """Read a CSV file and return it as a DataFrame.

    ``separator`` comes from the configuration (';' in the sample file).
    Values are parsed by pandas: numbers stay numbers, empty cells become NaN
    (a real missing value, not the string "nan").

    ``string_columns`` (Phase A) names the columns that must be read AS
    STRINGS at file-read time: business identifiers such as 'INF001' or
    '001' keep their leading zeros instead of being inferred as integers.
    Columns NOT listed keep the default inference behaviour, and real
    missing values stay missing (never the string "nan").
    """
    csv_path = Path(path)
    if not csv_path.is_file():
        raise ExtractError(
            f"CSV file not found: {csv_path}. Relative paths are resolved against "
            f"the directory of the configuration file."
        )

    dtype = _csv_string_dtype(csv_path, separator, string_columns, label)
    try:
        frame = pd.read_csv(csv_path, sep=separator, dtype=dtype)
    except pd.errors.EmptyDataError as exc:
        raise ExtractError(f"CSV file is empty: {csv_path}") from exc
    except (pd.errors.ParserError, ValueError) as exc:
        raise ExtractError(
            f"Could not parse CSV file {csv_path} (separator {separator!r}): {exc}"
        ) from exc
    except OSError as exc:
        raise ExtractError(f"Could not read CSV file {csv_path}: {exc}") from exc

    log.info("Extracted %d record(s) from CSV file %s", len(frame), csv_path)
    return frame


class CsvSourceConnector(SourceConnector):
    """Reads local CSV files configured with ``path`` and ``separator``."""

    type_name = "csv"
    display_name = "CSV"
    description = ("Read structured records from a CSV file using the "
                   "configured separator.")
    explorer_kind = "file"
    explorer_title = "CSV files"
    required_options = frozenset({"path"})
    optional_options = frozenset({"separator", "string_columns"})
    supports_batching = True
    config_form = (
        {"key": "path", "label": "File path", "kind": "path",
         "help": "CSV file (relative paths resolve against the config file)."},
        {"key": "separator", "label": "Separator", "kind": "text",
         "default": ",",
         "help": "Column separator, e.g. ',' or ';'."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated columns to read AS TEXT (business "
                 "identifiers such as matricule, code_module). Preserves "
                 "leading zeros like '001'. These are business keys - no "
                 "surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        """Check the Phase A 'string_columns' option (a list of non-empty
        column names; absent or empty keeps the default behaviour)."""
        return validate_string_columns(source)

    def normalize_config(self, source, base_dir=None, expand=None):
        """Resolve the file path against the config directory, default ','.

        Relative CSV paths behave like the relative paths of the pipeline:
        they are resolved against the directory of the configuration file,
        not against the current working directory.
        """
        normalized = dict(source)
        csv_path = Path(str(normalized.get("path", "")))
        if base_dir is not None and not csv_path.is_absolute():
            csv_path = base_dir / csv_path
        normalized["path"] = str(csv_path)
        normalized["separator"] = normalized.get("separator", ",")
        return normalized

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        frame = _source_extract_csv(source, source["path"],
                                    source.get("separator", ","))
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        """Stream the file in bounded chunks (pandas ``chunksize``).

        ``watermark`` is accepted for the shared engine contract and ignored:
        file connectors do not support incremental extraction.

        Only ``batch_size * chunk_size`` bytes of rows are ever held in
        memory. The error behaviour mirrors :func:`extract_csv` exactly: a
        missing file, an empty file or a parse error raises the SAME
        :class:`ExtractError` messages as the full extraction. A file with a
        header but no data rows yields one empty chunk (with the columns),
        exactly like the full extraction returns an empty DataFrame.
        """
        csv_path = Path(source["path"])
        separator = str(source.get("separator", ","))
        if not csv_path.is_file():
            raise ExtractError(
                f"CSV file not found: {csv_path}. Relative paths are resolved "
                f"against the directory of the configuration file."
            )
        # Same dtype map as the full extraction: batched and non-batched
        # results carry IDENTICAL identifier values and types.
        dtype = _csv_string_dtype(csv_path, separator,
                                  source.get("string_columns"),
                                  str(source.get("name", "?")))
        try:
            reader = pd.read_csv(csv_path, sep=separator, dtype=dtype,
                                 chunksize=batch_size)
            with reader:
                for chunk in reader:
                    yield chunk
        except pd.errors.EmptyDataError as exc:
            raise ExtractError(f"CSV file is empty: {csv_path}") from exc
        except (pd.errors.ParserError, ValueError) as exc:
            raise ExtractError(
                f"Could not parse CSV file {csv_path} (separator {separator!r}): {exc}"
            ) from exc
        except OSError as exc:
            raise ExtractError(f"Could not read CSV file {csv_path}: {exc}") from exc

    def get_metadata(self, source: dict) -> SourceMetadata:
        """Availability, schema and counts of the file (never raises).

        Never modifies the file: it is only opened for reading.
        """
        csv_path = Path(str(source.get("path", "")))
        separator = str(source.get("separator", ","))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=False,
            extra={"file_name": csv_path.name, "location": str(csv_path),
                   "separator": separator},
        )
        if not csv_path.is_file():
            metadata.error = (
                f"File not found: {csv_path.name}. Relative paths "
                f"are resolved against the config.yaml directory."
            )
            return metadata
        try:
            frame = _source_extract_csv(source, csv_path, separator)
        except ExtractError as exc:      # extract_csv's own clear messages
            metadata.error = str(exc)
            return metadata
        except (pd.errors.ParserError, pd.errors.EmptyDataError, ValueError,
                OSError) as exc:
            metadata.error = f"Could not read {csv_path.name}: {exc}"
            return metadata
        metadata.available = True
        metadata.columns = [str(column) for column in frame.columns]
        metadata.dtypes = [str(dtype) for dtype in frame.dtypes]
        metadata.record_count = len(frame)
        metadata.extra["column_count"] = len(frame.columns)
        return metadata

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """First records of the file (the file is only ever read).

        The SAME string-column rules as the real extraction apply, so the
        preview never shows '001' while the ETL extracts 1 (or vice versa).
        """
        frame = _source_extract_csv(source, source["path"],
                                    source.get("separator", ","))
        return frame.head(limit)

    def test_connection(self, source: dict) -> dict:
        """A file source is 'connected' when the file exists and is readable."""
        metadata = self.get_metadata(source)
        return {"available": metadata.available,
                "error": metadata.error}

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw CSV source (no secrets)."""
        return {
            "file_name": Path(str(source.get("path", ""))).name,
            "path": str(source.get("path", "")),
            "separator": str(source.get("separator", ",")),
            "string_columns": normalize_string_columns(
                source.get("string_columns")),
        }

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """One line describing the CSV source for ``validate-config``."""
        return [f"  - {source.get('name')} (csv): {source.get('path')} "
                f"[separator={source.get('separator')!r}, "
                f"string_columns="
                f"{normalize_string_columns(source.get('string_columns'))}]"]
