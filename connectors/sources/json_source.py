"""JSON and JSON Lines source connector (Phase 3.2).

Supported input structures (documented in the README, enforced here):

- a top-level JSON **array of flat objects** (``orientation: records``)::

      [{"id": 1, "name": "Alice", "city": "Paris"},
       {"id": 2, "name": "Bob", "city": "Lyon"}]

- **JSON Lines / NDJSON** (``lines: true``)::

      {"id": 1, "name": "Alice", "city": "Paris"}
      {"id": 2, "name": "Bob", "city": "Lyon"}

Every record must be an object whose values are scalars (string, number,
boolean or null). Nested objects or arrays are NOT silently flattened into
arbitrary columns - the connector reports them with a clear error instead,
so a silently wrong dataset can never enter the pipeline. Records may have
different keys: missing values become real missing values (NaN), exactly
like the CSV connector.

The file is only ever opened for reading; the connector never modifies it.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata, apply_string_columns,
                             normalize_string_columns, resolve_config_path,
                             validate_string_columns, valid_encoding)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

SCALAR_TYPES = (str, int, float, bool)  # JSON scalars accepted per record value


def _load_json_documents(content: str, path: Path,
                         lines_mode: bool) -> list[dict]:
    """Parse the file content into a list of flat record dictionaries."""
    if lines_mode:
        records: list[dict] = []
        for line_number, line in enumerate(content.splitlines(), start=1):
            if not line.strip():
                continue                      # skip blank separator lines
            try:
                document = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ExtractError(
                    f"Invalid JSON on line {line_number} of {path.name}: "
                    f"{exc.msg} (position {exc.pos})."
                ) from exc
            if not isinstance(document, dict):
                raise ExtractError(
                    f"Line {line_number} of {path.name} is not a JSON object: "
                    f"JSON Lines sources need one flat object per line."
                )
            records.append(document)
        return records

    try:
        document = json.loads(content)
    except json.JSONDecodeError as exc:
        raise ExtractError(
            f"Invalid JSON in {path.name}: {exc.msg} (line {exc.lineno}, "
            f"position {exc.pos})."
        ) from exc
    if isinstance(document, dict):
        raise ExtractError(
            f"{path.name} contains a single JSON object. The JSON connector "
            f"reads a top-level JSON ARRAY of objects (orientation: records); "
            f"for one-object-per-line files set 'lines: true' (JSON Lines)."
        )
    if not isinstance(document, list):
        raise ExtractError(
            f"{path.name} does not contain a supported JSON structure. "
            f"Supported: a top-level JSON array of objects (orientation: "
            f"records) or JSON Lines (lines: true)."
        )
    for index, item in enumerate(document):
        if not isinstance(item, dict):
            raise ExtractError(
                f"Entry {index} of {path.name} is not a JSON object "
                f"(got {type(item).__name__}). Every record must be an object."
            )
    return document


def _reject_nested_values(records: list[dict], path: Path) -> None:
    """Refuse nested objects/arrays instead of silently flattening them."""
    nested: dict[str, str] = {}
    for record in records:
        for key, value in record.items():
            if isinstance(value, (dict, list)):
                nested.setdefault(str(key), type(value).__name__)
    if nested:
        details = ", ".join(f"'{key}' ({kind})" for key, kind in nested.items())
        raise ExtractError(
            f"{path.name} contains nested JSON structures, which the JSON "
            f"connector does not flatten silently: {details}. Flatten the "
            f"JSON upstream (e.g. export only scalar fields) - see the "
            f"'Known limitations' section of the README."
        )


def extract_json(path: str | Path, lines: bool = False,
                 encoding: str = "utf-8",
                 string_columns: Any = None,
                 label: str = "?") -> pd.DataFrame:
    """Read a JSON / JSON Lines file and return the records as a DataFrame.

    Numbers stay numbers, booleans stay booleans, missing keys become NaN.
    The engine is a plain file read: no connection, nothing written.

    ``string_columns`` (Phase A) applies the configured explicit conversion
    AFTER the parse: JSON string values such as "001" are already native
    strings and are untouched, numeric values in the configured columns
    become their text form, and real nulls stay null. Columns not listed
    keep their native JSON types.
    """
    json_path = Path(path)
    if not json_path.is_file():
        raise ExtractError(
            f"JSON file not found: {json_path}. Relative paths are resolved "
            f"against the directory of the configuration file."
        )
    try:
        content = json_path.read_text(encoding=encoding)
    except UnicodeDecodeError as exc:
        raise ExtractError(
            f"Could not decode {json_path.name} with encoding {encoding!r}: "
            f"{exc.reason}. Set the 'encoding' option to the file's real "
            f"encoding."
        ) from exc
    except OSError as exc:
        raise ExtractError(f"Could not read JSON file {json_path}: {exc}") from exc

    if not content.strip():
        raise ExtractError(f"JSON file is empty: {json_path}")

    records = _load_json_documents(content, json_path, lines)
    _reject_nested_values(records, json_path)
    frame = pd.DataFrame(records)
    frame = apply_string_columns(frame, string_columns, label=label,
                                 location=f"the JSON file {json_path.name}")
    log.info("Extracted %d record(s) from JSON file %s", len(frame), json_path)
    return frame


class JsonSourceConnector(SourceConnector):
    """Reads JSON / JSON Lines files configured with ``path``.

    Options: ``orientation`` (only "records" is supported), ``lines`` (JSON
    Lines mode) and ``encoding`` (UTF-8 by default). ``orientation`` and
    ``lines`` are mutually exclusive - that combination is rejected by
    validate-config instead of guessing.

    Phase 3.4 batch support: JSON Lines files stream LINE BY LINE in bounded
    batches. A standard JSON file must be parsed completely before any
    record is known (a top-level array can only be walked after loading the
    document), so batch extraction is DECLARED unsupported for it - the
    engine refuses batch mode with that explanation instead of pretending
    to stream.
    """

    type_name = "json"
    display_name = "JSON"
    description = ("Read flat records from a JSON file (top-level array of "
                   "objects) or from a JSON Lines (.jsonl) file.")
    explorer_kind = "file"
    explorer_title = "JSON files"
    required_options = frozenset({"path"})
    # 'string_columns' (Phase A): explicit business-key conversion.
    optional_options = frozenset(
        {"orientation", "lines", "encoding", "string_columns"})
    incremental_limitation = ("a file source cannot report which records "
                              "changed since the last run")
    # C7: the STATIC batching capability, read by the registry metadata.
    # Batching is CONFIGURATION-DEPENDENT at run time: only JSON Lines
    # streams (see supports_batching / supports_batching_for - the engine
    # consults them per source). The registry metadata must NOT depend on
    # whichever configuration was inspected last, so the static claim is
    # what this connector CAN do under a suitable configuration: batch.
    # The conditionality travels with the metadata as the static
    # limitation text below.
    static_supports_batching = True
    static_batch_limitation = ("only JSON Lines files ('lines: true') "
                               "stream in batches; a standard JSON file "
                               "(top-level array) is parsed completely")
    config_form = (
        {"key": "path", "label": "File path", "kind": "path",
         "help": "JSON file (.json) or JSON Lines file (.jsonl); relative "
                 "paths resolve against the config file."},
        {"key": "lines", "label": "JSON Lines mode", "kind": "bool",
         "default": False,
         "help": "Read the file as JSON Lines / NDJSON (one object per line)."},
        {"key": "encoding", "label": "Encoding", "kind": "text",
         "default": "utf-8",
         "help": "Text encoding of the file (default: utf-8)."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated columns to convert to text (business "
                 "identifiers). Native JSON strings like \"001\" are kept "
                 "anyway; nulls stay null. No surrogate keys are generated."},
    )

    @property
    def supports_batching(self) -> bool:            # type: ignore[override]
        """Only JSON Lines can stream; standard JSON needs a full parse.

        Run-time, configuration-dependent truth (the engine consults this
        per source). The STATIC capability the registry metadata advertises
        is :attr:`static_supports_batching` - see the comment there (C7).
        """
        return bool(self._current_lines_mode)

    def supports_batching_for(self, source: dict) -> bool:
        """JSON Lines streams; a standard JSON array needs a full parse."""
        self._prepare_batches(source)
        return bool(self._current_lines_mode)

    @property
    def batch_limitation(self) -> str | None:       # type: ignore[override]
        if self._current_lines_mode:
            return None
        return ("a standard JSON file (top-level array) must be parsed "
                "completely before records are known - use 'lines: true' "
                "(JSON Lines) for batch extraction")

    def __init__(self) -> None:
        # The batching capability depends on the CONFIGURED structure
        # ('lines: true' or not). The source configuration is attached by
        # the engine before iter_batches is called (see _prepare_batches).
        self._current_lines_mode = False

    def _prepare_batches(self, source: dict) -> None:
        """Remember which structure was configured (lines vs records)."""
        self._current_lines_mode = bool(source.get("lines"))

    def validate_config(self, source: dict) -> list[str]:
        """Option checks: structure selection, encoding, exclusivity."""
        errors: list[str] = []
        label = str(source.get("name", "?"))

        orientation = source.get("orientation", "records")
        if orientation != "records":
            errors.append(
                f"Source '{label}': unsupported orientation {orientation!r}. "
                f"The JSON connector reads 'records' (a top-level array of "
                f"flat objects); other structures are documented as "
                f"unsupported."
            )

        lines = source.get("lines")
        if lines is not None and not isinstance(lines, bool):
            errors.append(
                f"Source '{label}': 'lines' must be a boolean (true for "
                f"JSON Lines / NDJSON files)."
            )

        if source.get("orientation") is not None and lines is not None:
            errors.append(
                f"Source '{label}': provide either 'orientation' or 'lines', "
                f"not both (they select the same thing in two ways)."
            )

        encoding = source.get("encoding")
        if encoding is not None and not valid_encoding(encoding):
            errors.append(
                f"Source '{label}': 'encoding' must be a Python codec name "
                f"(e.g. 'utf-8'), got {encoding!r}."
            )
        errors.extend(validate_string_columns(source))
        return errors

    def normalize_config(self, source, base_dir=None, expand=None):
        """Resolve the file path and fill in the structure/encoding defaults."""
        normalized = dict(source)
        normalized["path"] = resolve_config_path(normalized.get("path"),
                                                 base_dir)
        lines = normalized.get("lines")
        if lines is None:
            # A 'orientation: records' file and the default are the same mode.
            normalized["lines"] = False
            normalized["orientation"] = normalized.get("orientation", "records")
        normalized["encoding"] = normalized.get("encoding", "utf-8")
        return normalized

    def _structure(self, source: dict) -> str:
        """Human-readable structure label of the configured file."""
        return "json-lines" if source.get("lines") else "records"

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        frame = extract_json(source["path"], lines=bool(source.get("lines")),
                             encoding=str(source.get("encoding", "utf-8")),
                             string_columns=source.get("string_columns"),
                             label=str(source.get("name", "?")))
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        """Stream a JSON Lines file in bounded batches of records.

        Lines are read one by one and parsed with the SAME error messages as
        the full extraction (line numbers included); nested values are
        rejected per batch. Records may have different keys across lines -
        the full extraction builds ONE DataFrame from all records, which
        unions those keys, so the batch reader first scans the file for the
        UNION of keys (only key names are kept, never the values) and
        reindexes every batch to that union: the batched result is
        identical to the full extraction while memory stays bounded by the
        number of DISTINCT keys. A file with no records yields one empty
        batch. Only standard JSON (top-level array) is declared unsupported
        for batching.
        """
        self._prepare_batches(source)
        if not self._current_lines_mode:
            raise ExtractError(
                f"The JSON source '{source.get('name', '?')}' cannot stream "
                f"in batches: {self.batch_limitation}.")
        json_path = Path(source["path"])
        encoding = str(source.get("encoding", "utf-8"))
        if not json_path.is_file():
            raise ExtractError(
                f"JSON file not found: {json_path}. Relative paths are resolved "
                f"against the directory of the configuration file.")
        if json_path.stat().st_size == 0:
            raise ExtractError(f"JSON file is empty: {json_path}")

        # First pass: the union of the record keys (names only, values are
        # discarded immediately) - the column set the full extraction would
        # produce for the whole file.
        union: list[str] = []
        saw_content = False
        try:
            with json_path.open("r", encoding=encoding) as scan:
                for line_number, line in enumerate(scan, start=1):
                    if not line.strip():
                        continue
                    saw_content = True
                    try:
                        document = json.loads(line)
                    except json.JSONDecodeError as exc:
                        raise ExtractError(
                            f"Invalid JSON on line {line_number} of "
                            f"{json_path.name}: {exc.msg} (position {exc.pos})."
                        ) from exc
                    if not isinstance(document, dict):
                        raise ExtractError(
                            f"Line {line_number} of {json_path.name} is not a "
                            f"JSON object: JSON Lines sources need one flat "
                            f"object per line.")
                    for key in document:
                        if key not in union:
                            union.append(key)
        except UnicodeDecodeError as exc:
            raise ExtractError(
                f"Could not decode {json_path.name} with encoding {encoding!r}: "
                f"{exc.reason}. Set the 'encoding' option to the file's real "
                f"encoding.") from exc
        except OSError as exc:
            raise ExtractError(f"Could not read JSON file {json_path}: {exc}") from exc
        if not saw_content:
            # A non-empty file without any JSON line: same result as the
            # full extraction (an empty DataFrame).
            yield pd.DataFrame()
            return

        records: list[dict] = []
        with json_path.open("r", encoding=encoding) as stream:
            for line_number, line in enumerate(stream, start=1):
                if not line.strip():
                    continue                  # skip blank separator lines
                try:
                    document = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ExtractError(
                        f"Invalid JSON on line {line_number} of "
                        f"{json_path.name}: {exc.msg} (position {exc.pos})."
                    ) from exc
                records.append(document)
                if len(records) >= batch_size:
                    _reject_nested_values(records, json_path)
                    yield apply_string_columns(
                        pd.DataFrame(records, columns=union),
                        source.get("string_columns"),
                        label=str(source.get("name", "?")),
                        location=f"the JSON Lines file {json_path.name}")
                    records = []
        if records:
            _reject_nested_values(records, json_path)
            yield apply_string_columns(
                pd.DataFrame(records, columns=union),
                source.get("string_columns"),
                label=str(source.get("name", "?")),
                location=f"the JSON Lines file {json_path.name}")

    def get_metadata(self, source: dict) -> SourceMetadata:
        """Availability, schema and counts of the file (never raises).

        Never modifies the file: it is only opened for reading.
        """
        json_path = Path(str(source.get("path", "")))
        encoding = str(source.get("encoding", "utf-8"))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=False,
            extra={"file_name": json_path.name, "location": str(json_path),
                   "structure": self._structure(source),
                   "encoding": encoding},
        )
        if not json_path.is_file():
            metadata.error = (
                f"File not found: {json_path.name}. Relative paths "
                f"are resolved against the config.yaml directory."
            )
            return metadata
        try:
            frame = extract_json(json_path, lines=bool(source.get("lines")),
                                 encoding=encoding,
                                 string_columns=source.get("string_columns"),
                                 label=str(source.get("name", "?")))
        except ExtractError as exc:
            metadata.error = str(exc)
            return metadata
        except OSError as exc:               # defensive: never raise here
            metadata.error = f"Could not read {json_path.name}: {exc}"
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
        preview and the ETL never disagree about identifier types.
        """
        frame = extract_json(source["path"], lines=bool(source.get("lines")),
                             encoding=str(source.get("encoding", "utf-8")),
                             string_columns=source.get("string_columns"),
                             label=str(source.get("name", "?")))
        return frame.head(limit)

    def test_connection(self, source: dict) -> dict:
        """A file source is 'connected' when the file exists and is readable."""
        metadata = self.get_metadata(source)
        return {"available": metadata.available, "error": metadata.error}

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw JSON source (no secrets)."""
        display = {
            "file_name": Path(str(source.get("path", ""))).name,
            "path": str(source.get("path", "")),
            "structure": "json-lines" if source.get("lines") else "records",
        }
        if source.get("encoding"):
            display["encoding"] = str(source["encoding"])
        if source.get("orientation"):
            display["orientation"] = str(source["orientation"])
        if source.get("lines") is not None:
            display["lines"] = bool(source["lines"])
        return display

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """One line describing the JSON source for ``validate-config``."""
        return [f"  - {source.get('name')} (json): {source.get('path')} "
                f"[structure={self._structure(source)}, "
                f"encoding={source.get('encoding', 'utf-8')!r}]"]
