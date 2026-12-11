"""Parquet source connector (Phase 3.2) - PyArrow engine.

Parquet is a typed columnar format: every column carries a stored (Arrow)
data type. ``pandas.read_parquet`` maps that stored schema to pandas dtypes
and the mapping is deliberately NOT "everything becomes a string":

    stored (Arrow)                pandas DataFrame dtype (typical result)
    int64                         int64
    double                        float64
    timestamp[ns] (or ms/s)       datetime64[ns]
    bool                          bool
    string / large_string         string or object
    decimal128                    object (Python Decimal values)

So the DataFrame keeps the real data types wherever the two type systems
have an equivalent. Types without an exact pandas equivalent (decimals,
nested types, 96-bit timestamps) surface in the documented mapping above -
never as silently coerced strings. The metadata reports BOTH views: the
stored Parquet schema (``parquet_schema``) and the resulting pandas dtypes
(``dtypes``), so the difference is always visible instead of hidden.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata, apply_string_columns,
                             normalize_string_columns, resolve_config_path,
                             validate_string_columns)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

SUPPORTED_EXTENSIONS = frozenset({".parquet"})


def _check_extension(path: Path) -> None:
    """Reject files whose extension is not the documented Parquet one."""
    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
        raise ExtractError(
            f"Unsupported Parquet file extension: {path.name}. The Parquet "
            f"connector reads .parquet files (see the README)."
        )


def extract_parquet(path: str | Path,
                    string_columns: Any = None,
                    label: str = "?") -> pd.DataFrame:
    """Read a Parquet file with the PyArrow engine into a DataFrame.

    The data types are preserved as far as the Arrow/pandas mapping allows
    (see the module docstring); nothing is coerced to strings.

    ``string_columns`` (Phase A) applies the configured EXPLICIT conversion
    after the read (Parquet is typed, so nothing is inferred): values of the
    configured columns become their text form and real nulls stay null.
    Columns not listed keep their stored Arrow/pandas types.
    """
    parquet_path = Path(path)
    _check_extension(parquet_path)
    if not parquet_path.is_file():
        raise ExtractError(
            f"Parquet file not found: {parquet_path}. Relative paths are "
            f"resolved against the directory of the configuration file."
        )
    try:
        frame = pd.read_parquet(parquet_path, engine="pyarrow")
    except (pa.ArrowInvalid, pa.ArrowIOError, OSError, ValueError) as exc:
        raise ExtractError(
            f"Could not read Parquet file {parquet_path}: {exc}"
        ) from exc

    frame = apply_string_columns(frame, string_columns, label=label,
                                 location=f"the Parquet file {parquet_path.name}")
    log.info("Extracted %d record(s) from Parquet file %s",
             len(frame), parquet_path)
    return frame


def parquet_schema_info(path: str | Path) -> dict:
    """Stored Parquet schema and row count, read from the file metadata.

    Uses the PyArrow footer only - no data is loaded - which is why the row
    count and the stored schema are available even for large files. Raises
    :class:`ExtractError` for a missing or invalid file.
    """
    parquet_path = Path(path)
    _check_extension(parquet_path)
    if not parquet_path.is_file():
        raise ExtractError(f"Parquet file not found: {parquet_path}")
    try:
        parquet_file = pq.ParquetFile(parquet_path)
        schema = parquet_file.schema_arrow
        return {
            "num_rows": int(parquet_file.metadata.num_rows),
            "format_version": parquet_file.metadata.format_version,
            "parquet_schema": [{"column": name,
                                "arrow_type": str(schema.field(name).type)}
                               for name in schema.names],
        }
    except (pa.ArrowInvalid, pa.ArrowIOError, OSError, ValueError) as exc:
        raise ExtractError(
            f"Could not read the Parquet schema of {parquet_path}: {exc}"
        ) from exc


class ParquetSourceConnector(SourceConnector):
    """Reads .parquet files configured with ``path``.

    The PyArrow engine is used (fixed, not configurable): it preserves the
    stored data types as far as the pandas mapping allows and gives access
    to the stored schema and row count without loading the data.
    """

    type_name = "parquet"
    display_name = "Parquet"
    description = ("Read a Parquet (.parquet) columnar file with the PyArrow "
                   "engine, preserving the stored data types.")
    explorer_kind = "file"
    explorer_title = "Parquet files"
    required_options = frozenset({"path"})
    # 'string_columns' (Phase A): explicit business-key conversion.
    optional_options: frozenset[str] = frozenset({"string_columns"})
    supports_batching = True
    incremental_limitation = ("a file source cannot report which records "
                              "changed since the last run")
    config_form = (
        {"key": "path", "label": "File path", "kind": "path",
         "help": "Parquet file (.parquet); relative paths resolve against "
                 "the config file."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated columns to convert to text (business "
                 "identifiers). Parquet keeps its stored types otherwise; "
                 "nulls stay null. No surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        """Extension check and the Phase A 'string_columns' option checks."""
        errors: list[str] = []
        suffix = Path(str(source.get("path", ""))).suffix.lower()
        if suffix and suffix not in SUPPORTED_EXTENSIONS:
            errors.append(
                f"Source '{str(source.get('name', '?'))}': unsupported "
                f"Parquet file extension {suffix!r}. Supported: .parquet."
            )
        errors.extend(validate_string_columns(source))
        return errors

    def normalize_config(self, source, base_dir=None, expand=None):
        """Resolve the file path against the config directory."""
        normalized = dict(source)
        normalized["path"] = resolve_config_path(normalized.get("path"),
                                                 base_dir)
        return normalized

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        frame = extract_parquet(source["path"],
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
        """Stream the file in bounded record batches (PyArrow row groups).

        ``ParquetFile.iter_batches`` walks the file's record batches lazily -
        only one batch of rows is in memory at a time, whatever the file's
        row-group sizes are. A file with zero rows yields no batch; the
        engine then reproduces the full extraction's empty (but typed)
        DataFrame from the stored schema.
        """
        import pyarrow.parquet as pq    # explicit reader import (module dep)

        parquet_path = Path(source["path"])
        _check_extension(parquet_path)
        if not parquet_path.is_file():
            raise ExtractError(
                f"Parquet file not found: {parquet_path}. Relative paths are "
                f"resolved against the directory of the configuration file.")
        try:
            parquet = pq.ParquetFile(parquet_path)
            try:
                for record_batch in parquet.iter_batches(batch_size=batch_size):
                    # Same conversion as the full extraction, applied per
                    # batch: batched and non-batched results agree.
                    yield apply_string_columns(
                        record_batch.to_pandas(),
                        source.get("string_columns"),
                        label=str(source.get("name", "?")),
                        location=f"the Parquet file {parquet_path.name}")
            finally:
                parquet.close()
        except (pa.ArrowInvalid, pa.ArrowIOError, OSError, ValueError) as exc:
            raise ExtractError(
                f"Could not read Parquet file {parquet_path}: {exc}") from exc

    def get_metadata(self, source: dict) -> SourceMetadata:
        """Stored schema, row count and the resulting pandas dtypes.

        Both views are reported on purpose: Parquet stores its own (Arrow)
        schema, and the DataFrame the pipeline receives is pandas' mapping
        of it - the two can differ slightly (e.g. ``timestamp[ms]`` becomes
        ``datetime64[ns]``). Hiding either side would hide real information.
        """
        parquet_path = Path(str(source.get("path", "")))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=False,
            extra={"file_name": parquet_path.name, "location": str(parquet_path)},
        )
        if not parquet_path.is_file():
            metadata.error = (
                f"File not found: {parquet_path.name}. Relative paths "
                f"are resolved against the config.yaml directory."
            )
            return metadata
        try:
            schema_info = parquet_schema_info(parquet_path)
            frame = extract_parquet(parquet_path,
                                    string_columns=source.get("string_columns"),
                                    label=str(source.get("name", "?")))
        except ExtractError as exc:
            metadata.error = str(exc)
            return metadata
        except OSError as exc:               # defensive: never raise here
            metadata.error = f"Could not read {parquet_path.name}: {exc}"
            return metadata

        metadata.available = True
        metadata.columns = [str(column) for column in frame.columns]
        metadata.dtypes = [str(dtype) for dtype in frame.dtypes]
        metadata.record_count = len(frame)
        metadata.extra["column_count"] = len(frame.columns)
        metadata.extra["num_rows"] = schema_info["num_rows"]
        metadata.extra["format_version"] = schema_info["format_version"]
        metadata.extra["parquet_schema"] = schema_info["parquet_schema"]
        return metadata

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """First records of the file (the file is only ever read).

        The SAME string-column rules as the real extraction apply, so the
        preview and the ETL never disagree about identifier types.
        """
        frame = extract_parquet(source["path"],
                                string_columns=source.get("string_columns"),
                                label=str(source.get("name", "?")))
        return frame.head(limit)

    def test_connection(self, source: dict) -> dict:
        """A file source is 'connected' when the file exists and is readable."""
        metadata = self.get_metadata(source)
        return {"available": metadata.available, "error": metadata.error}

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw Parquet source (no secrets)."""
        return {
            "file_name": Path(str(source.get("path", ""))).name,
            "path": str(source.get("path", "")),
            "string_columns": normalize_string_columns(
                source.get("string_columns")),
        }

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """One line describing the Parquet source for ``validate-config``."""
        return [f"  - {source.get('name')} (parquet): {source.get('path')} "
                f"[engine=pyarrow]"]
