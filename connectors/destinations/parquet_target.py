"""Parquet destination connector (Phase 3.3) - file output, overwrite only.

Parquet is a FILE, not a database: there are no transactions, no tables and
no append-with-history. The connector is honest about that:

- the only supported mode is ``overwrite`` (declared in
  ``supported_load_modes`` and enforced by the engine before anything runs);
- writing is ATOMIC: the DataFrame is written to a temporary file in the
  SAME directory, the temporary file is closed, and only then does
  ``os.replace`` atomically put it in place of the destination file. If
  anything fails (full disk, bad frame, ...), the temporary file is removed
  and the PREVIOUS output file stays intact - but this is atomic file
  replacement, not a database transaction, and it is documented as such;
- the previous file is never deleted before the new data is complete;
- the parent directory of the output path is created if needed (a new
  output file is the connector's purpose; documented).

Inspection and preview use PyArrow metadata (row count, row groups, Arrow
schema, file size) and a row-group-wise read-back, so a preview never loads
more than ``limit`` rows even for a huge file.
"""

from __future__ import annotations

import logging
import os
import tempfile
import time
from pathlib import Path

import pandas as pd

from connectors.base import (ConfigError, DestinationConnector, LoadError,
                             LoadResult)
from connectors.base import resolve_config_path

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

SUPPORTED_SUFFIXES = (".parquet",)


def _parquet_file(path: Path):
    """Open a ParquetFile with PyArrow (raises nothing here - caller wraps)."""
    import pyarrow.parquet as pq   # local import: pyarrow is an extra dep

    return pq.ParquetFile(path)


class ParquetDestinationConnector(DestinationConnector):
    """Writes the transformed records to one Parquet file (overwrite mode).

    Limitations (documented in the README as well):

    - no append, no refresh, no transactions - every load is a full,
      atomic replacement of the output file;
    - the CLI requires ``--confirm-overwrite`` for every overwrite run,
      exactly like ``--confirm-refresh`` protects a table refresh;
    - ``mode: overwrite`` is the declared default mode of this connector.
    """

    type_name = "parquet"
    display_name = "Parquet"
    description = ("Write the transformed records to one Parquet file "
                   "(full overwrite with an atomic file replacement).")
    required_options = frozenset({"path"})
    optional_options = frozenset({"mode"})
    supported_load_modes = frozenset({"overwrite"})
    supports_batch_loading = True   # streamed ParquetWriter + atomic replace
    default_load_mode = "overwrite"
    config_form = (
        {"key": "path", "label": "Output file path", "kind": "path",
         "help": "Output Parquet file (.parquet). Relative paths are "
                 "resolved against the configuration file's directory; the "
                 "parent directory is created when needed."},
        {"key": "mode", "label": "Loading mode", "kind": "mode",
         "help": "Parquet supports overwrite only: every load replaces the "
                 "whole output file (atomic replacement, previous file kept "
                 "when the write fails)."},
    )

    def validate_config(self, target: dict) -> list[str]:
        """Mode and file-extension checks."""
        errors: list[str] = []

        mode = target.get("mode", self.default_load_mode)
        if mode not in self.supported_load_modes:
            errors.append(
                f"'target.mode': unsupported value {mode!r}. Parquet "
                f"supports overwrite only (every load replaces the whole "
                f"file).")

        path_value = str(target.get("path", ""))
        suffix = Path(path_value).suffix.lower()
        if suffix and suffix not in SUPPORTED_SUFFIXES:
            errors.append(
                f"'target.path': Parquet file extension {suffix!r}. "
                f"Supported: .parquet.")
        if path_value and Path(path_value).is_dir():
            errors.append(f"'target.path': {path_value!r} is a directory, "
                          f"not a Parquet file.")
        return errors

    def normalize_config(self, target, base_dir=None, expand=None):
        """Resolve the output path against the config directory; fill mode."""
        normalized = dict(target)
        normalized["path"] = resolve_config_path(normalized.get("path"),
                                                 base_dir)
        normalized["mode"] = normalized.get("mode", self.default_load_mode)
        return normalized

    # ---- the destination contract ------------------------------------------- #

    def load(self, dataframe: pd.DataFrame, target: dict,
             mode: str) -> LoadResult:
        """Atomically replace the output file with the DataFrame."""
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")

        path = Path(str(target.get("path", "")))
        parent = path.parent
        started = time.perf_counter()
        try:
            parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise LoadError(
                f"Could not create the output directory '{parent}': {exc}"
            ) from exc

        # The temporary file lives in the SAME directory as the destination,
        # so os.replace() is an atomic operation on the same filesystem.
        temporary: str | None = None
        try:
            handle, temporary = tempfile.mkstemp(
                dir=parent, prefix=f".{path.name}.", suffix=".tmp.parquet")
            os.close(handle)
            dataframe.to_parquet(temporary, index=False, engine="pyarrow")
            os.replace(temporary, path)     # atomic on the same filesystem
            temporary = None
        except Exception as exc:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass
            raise LoadError(
                f"Could not write the Parquet output '{path}'. The previous "
                f"output file was left unchanged.\n"
                f"Original error: {exc}"
            ) from exc

        size_bytes = path.stat().st_size
        duration = time.perf_counter() - started
        log.info("Wrote %d record(s) to Parquet file '%s' (%d bytes) in "
                 "%.3f s", len(dataframe), path, size_bytes, duration)
        return LoadResult(
            destination_type=self.type_name,
            table=str(path.name),
            records_written=len(dataframe),
            load_mode=mode,
            records_removed=None,       # a file has no deletable history
            committed=None,             # atomic file replacement, no SQL txn
            duration_s=duration,
            details={"file": str(path), "size_bytes": size_bytes,
                     "rows": len(dataframe),
                     "atomic": "temp-file write + os.replace"},
        )

    def load_batches(self, batches, target: dict, mode: str) -> LoadResult:
        """Stream batches into the output file with an atomic replacement.

        Batches are written INCREMENTALLY with a PyArrow ParquetWriter into
        a temporary file in the SAME directory (only one batch of rows in
        memory, not the whole dataset). The writer is closed, and only then
        does ``os.replace`` atomically put the file in place - the previous
        output is never deleted before the new data is complete, and a
        failure removes the temporary file and keeps the previous output
        intact (same atomicity as the single-frame write). A batch whose
        schema does not match the first batch (for example drifting CSV
        dtypes) stops the write with a clear error.
        """
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")

        import pyarrow as pa
        import pyarrow.parquet as pq

        path = Path(str(target.get("path", "")))
        parent = path.parent
        started = time.perf_counter()
        try:
            parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise LoadError(
                f"Could not create the output directory '{parent}': {exc}"
            ) from exc

        temporary: str | None = None
        writer = None
        rows = 0
        try:
            handle, temporary = tempfile.mkstemp(
                dir=parent, prefix=f".{path.name}.", suffix=".tmp.parquet")
            os.close(handle)
            for batch in batches:
                table = pa.Table.from_pandas(batch, preserve_index=False)
                if writer is None:
                    writer = pq.ParquetWriter(temporary, table.schema)
                elif not writer.schema.equals(table.schema):
                    raise LoadError(
                        f"The streamed batches of the Parquet output "
                        f"'{path}' do not share one schema: the first batch "
                        f"established {writer.schema.to_string(show_field_metadata=False)} "
                        f"but a later batch carries "
                        f"{table.schema.to_string(show_field_metadata=False)}. "
                        f"Mixed dtypes across batches (e.g. drifting CSV "
                        f"inference) are refused instead of writing a wrong "
                        f"file. Nothing was written; the previous output "
                        f"file is intact.")
                writer.write_table(table)
                rows += table.num_rows
            if writer is None:
                raise LoadError(
                    f"The Parquet output '{path}' received no data batches. "
                    f"Nothing was written; the previous output file is "
                    f"intact.")
        except Exception as exc:
            if temporary is not None:
                try:
                    os.unlink(temporary)
                except OSError:
                    pass
            if isinstance(exc, LoadError):
                raise
            raise LoadError(
                f"Could not write the Parquet output '{path}'. The previous "
                f"output file was left unchanged.\n"
                f"Original error: {exc}"
            ) from exc
        finally:
            if writer is not None:
                writer.close()
        os.replace(temporary, path)         # atomic on the same filesystem
        temporary = None

        size_bytes = path.stat().st_size
        duration = time.perf_counter() - started
        log.info("Wrote %d record(s) to Parquet file '%s' (%d bytes, "
                 "streamed) in %.3f s", rows, path, size_bytes, duration)
        return LoadResult(
            destination_type=self.type_name,
            table=str(path.name),
            records_written=rows,
            load_mode=mode,
            records_removed=None,       # a file has no deletable history
            committed=None,             # atomic file replacement, no SQL txn
            duration_s=duration,
            details={"file": str(path), "size_bytes": size_bytes,
                     "rows": rows,
                     "atomic": "streamed temp-file write + os.replace"},
        )

    def describe_target(self, target: dict) -> dict:
        """Generic identity of the output: the file, no schema, no table."""
        return {"type": self.type_name,
                "display_name": self.display_name,
                "kind": "file",
                "schema": None,
                "table": None,
                "file": str(target.get("path", ""))}

    def test_connection(self, target: dict) -> dict:
        """Availability of the output location - never writes anything.

        Reports whether the parent directory is writable and whether the
        output file already exists and is a readable Parquet file.
        """
        path = Path(str(target.get("path", "")))
        if path.is_dir():
            return {"available": False,
                    "error": f"'{path}' is a directory, not a Parquet file."}
        parent = path.parent
        if not parent.is_dir():
            return {"available": True, "error": None,
                    "detail": f"directory '{parent}' does not exist yet - "
                              f"it is created by the first load"}
        if not os.access(parent, os.W_OK):
            return {"available": False,
                    "error": f"directory '{parent}' is not writable."}
        if path.is_file():
            try:
                metadata = _parquet_file(path).metadata
                return {"available": True, "error": None,
                        "detail": f"existing output file with "
                                  f"{metadata.num_rows} record(s) - it will "
                                  f"be replaced on the next load"}
            except Exception as exc:
                return {"available": False,
                        "error": f"'{path}' exists but is not a readable "
                                 f"Parquet file: {exc}"}
        return {"available": True, "error": None,
                "detail": "output location is writable - the file is "
                          "created by the first load"}

    def inspect_destination(self, target: dict) -> dict:
        """Read-only metadata of the output file (never raises)."""
        path = Path(str(target.get("path", "")))
        result: dict = {"type": self.type_name, "file": str(path),
                        "exists": path.is_file(),
                        "mode": str(target.get("mode", self.default_load_mode))}
        if not path.is_file():
            result.update({"available": True, "error": None,
                           "detail": "the file is created by the first load",
                           "size_bytes": None, "rows": None,
                           "num_row_groups": None, "schema": None})
            return result
        try:
            parquet = _parquet_file(path)
            result.update({
                "available": True, "error": None,
                "size_bytes": path.stat().st_size,
                "rows": int(parquet.metadata.num_rows),
                "num_row_groups": int(parquet.metadata.num_row_groups),
                "schema": str(parquet.schema_arrow),
            })
        except Exception as exc:
            result.update({"available": False,
                           "error": f"'{path}' is not a readable Parquet "
                                    f"file: {exc}",
                           "size_bytes": None, "rows": None,
                           "num_row_groups": None, "schema": None})
        return result

    def preview_destination(self, target: dict,
                            limit: int = 10) -> pd.DataFrame | None:
        """Read back at most ``limit`` records from the output file.

        Row groups are read one by one until ``limit`` rows are collected,
        so the preview of a large file stays cheap. Returns ``None`` when
        the file does not exist yet.
        """
        path = Path(str(target.get("path", "")))
        if not path.is_file():
            return None
        parquet = _parquet_file(path)
        if parquet.metadata.num_rows == 0:
            return parquet.read().to_pandas().head(limit)
        collected: list[pd.DataFrame] = []
        rows = 0
        for group in range(parquet.metadata.num_row_groups):
            if rows >= limit:
                break
            table = parquet.read_row_group(group)
            needed = limit - rows
            collected.append(table.slice(0, needed).to_pandas())
            rows += table.slice(0, needed).num_rows
        if not collected:
            return None
        return pd.concat(collected, ignore_index=True).head(limit)
