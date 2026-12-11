"""Phase 3.4: persistent watermark state store (``state/watermarks.json``).

A watermark is the last successfully processed position of ONE source of ONE
pipeline (an integer id, a date, a timestamp - a scalar). The store keeps
those values in a small JSON file so the next execution can extract only the
records newer than the last successful run.

Design rules (implemented, tested):

- the file is written ATOMICALLY (temporary file in the same directory +
  ``os.replace``), so a crash can never leave a half-written state file
  behind;
- the state is keyed by pipeline name and source name - two pipelines can
  never overwrite each other's watermarks;
- a MALFORMED or corrupted state file is a clear error with repair
  instructions, NEVER a silent reset (silently starting from
  ``initial_value`` again would re-extract everything or miss records);
- the stored values are scalars only; datetimes are stored with an explicit
  type tag and parsed back on read;
- no credential ever enters the state file - only pipeline/source names,
  the scalar watermark and an ISO timestamp;
- the store knows nothing about databases, YAML or the engine.

The state is updated only AFTER the destination load committed successfully
(see etl.py): a crash between the destination commit and the state update
replays a bounded window of records on the next run - safe with Upsert,
documented as a limitation for Append.
"""

from __future__ import annotations

import json
import os
import tempfile
from datetime import date, datetime
from pathlib import Path
from typing import Any

from connectors.base import ETLError

# Type tags for values JSON cannot represent natively. Native JSON types
# (int, float, str, bool) are stored as-is without a tag.
_TYPE_DATETIME = "datetime"
_TYPE_DATE = "date"


class StateStoreError(ETLError):
    """The watermark state file is unreadable, corrupted or unwritable."""


def encode_watermark(value: Any) -> dict:
    """JSON-serializable form of one scalar watermark value."""
    if isinstance(value, bool) or value is None:
        return {"last_watermark": value}
    if isinstance(value, datetime):
        return {"last_watermark": value.isoformat(),
                "watermark_type": _TYPE_DATETIME}
    if isinstance(value, date):
        return {"last_watermark": value.isoformat(),
                "watermark_type": _TYPE_DATE}
    if isinstance(value, (int, float, str)):
        return {"last_watermark": value}
    raise StateStoreError(
        f"Unsupported watermark value {value!r}: watermarks are scalars "
        f"(integer, number, string, date or timestamp).")


def decode_watermark(entry: Any, label: str) -> Any:
    """Restore the scalar watermark value from one stored entry."""
    if not isinstance(entry, dict) or "last_watermark" not in entry:
        raise StateStoreError(
            f"The watermark entry for {label} is malformed (expected an "
            f"object with a 'last_watermark' key, got "
            f"{json.dumps(entry)[:120]}). Fix or remove the entry in the "
            f"state file - it is never reset silently.")
    value = entry["last_watermark"]
    kind = entry.get("watermark_type")
    if kind is None:
        if isinstance(value, (int, float, str, bool)) or value is None:
            return value
        raise StateStoreError(
            f"The watermark value for {label} has an unsupported JSON type "
            f"({type(value).__name__}). Fix or remove the entry - it is "
            f"never reset silently.")
    if not isinstance(value, str):
        raise StateStoreError(
            f"The watermark value for {label} is stored with type tag "
            f"'{kind}' but is not a string. Fix or remove the entry - it is "
            f"never reset silently.")
    try:
        if kind == _TYPE_DATETIME:
            return datetime.fromisoformat(value)
        if kind == _TYPE_DATE:
            return date.fromisoformat(value)
    except ValueError as exc:
        raise StateStoreError(
            f"The stored watermark for {label} cannot be parsed as a "
            f"{kind}: {value!r} ({exc}). Fix or remove the entry - it is "
            f"never reset silently.") from exc
    raise StateStoreError(
        f"The watermark entry for {label} has an unknown type tag "
        f"{kind!r}. Fix or remove the entry - it is never reset silently.")


class WatermarkStore:
    """Small JSON file keyed by ``{pipeline: {source: {last_watermark...}}}``."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(str(path))
        self._data: dict[str, Any] | None = None

    # ---- reading ------------------------------------------------------------ #

    def _load(self) -> dict[str, Any]:
        """Read and validate the state file (cached in the instance)."""
        if self._data is not None:
            return self._data
        if not self.path.is_file():
            self._data = {}
            return self._data
        try:
            content = self.path.read_text(encoding="utf-8")
        except OSError as exc:
            raise StateStoreError(
                f"Could not read the watermark state file "
                f"'{self.path}': {exc}") from exc
        if not content.strip():
            # An entirely empty file is treated as "no state yet" - it holds
            # no information, so there is nothing to corrupt.
            self._data = {}
            return self._data
        try:
            data = json.loads(content)
        except json.JSONDecodeError as exc:
            raise StateStoreError(
                f"The watermark state file '{self.path}' is not valid JSON "
                f"({exc.msg}, line {exc.lineno}, column {exc.colno}). Fix the "
                f"file manually (or delete it to start collecting the state "
                f"again - the next run will re-extract from the configured "
                f"initial_value). The state is never reset silently.") from exc
        if not isinstance(data, dict):
            raise StateStoreError(
                f"The watermark state file '{self.path}' must contain a JSON "
                f"object at the top level, got "
                f"{type(data).__name__}. Fix the file - the state is never "
                f"reset silently.")
        self._data = data
        return self._data

    def read(self, pipeline: str, source: str) -> Any:
        """Saved watermark of one source, or ``None`` when there is none."""
        data = self._load()
        entry = (data.get(str(pipeline)) or {}).get(str(source))
        if entry is None:
            return None
        label = f"pipeline '{pipeline}', source '{source}'"
        return decode_watermark(entry, label)

    def read_entry(self, pipeline: str, source: str) -> dict | None:
        """Raw stored entry (value + timestamp), for the interface."""
        data = self._load()
        entry = (data.get(str(pipeline)) or {}).get(str(source))
        return dict(entry) if isinstance(entry, dict) else None

    # ---- writing ------------------------------------------------------------ #

    def update(self, pipeline: str, source: str, watermark: Any) -> dict:
        """Store the watermark of one source (atomic; returns the entry).

        The parent directory is created when missing - the state file belongs
        to the pipeline like its output files do.
        """
        if not str(pipeline).strip() or not str(source).strip():
            raise StateStoreError(
                "A watermark needs a non-empty pipeline and source name.")
        entry = encode_watermark(watermark)
        entry["updated_at"] = datetime.now().isoformat(timespec="seconds")
        data = dict(self._load())
        pipelines = dict(data.get(str(pipeline)) or {})
        pipelines[str(source)] = entry
        data[str(pipeline)] = pipelines
        self._write(data)
        self._data = data
        return dict(entry)

    def _write(self, data: dict[str, Any]) -> None:
        """Atomically replace the state file with ``data``."""
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise StateStoreError(
                f"Could not create the directory '{self.path.parent}' of "
                f"the watermark state file: {exc}") from exc
        payload = json.dumps(data, indent=2, ensure_ascii=False)
        try:
            handle, temporary = tempfile.mkstemp(
                dir=self.path.parent, prefix=f".{self.path.name}.",
                suffix=".tmp")
        except OSError as exc:
            raise StateStoreError(
                f"Could not write the watermark state file "
                f"'{self.path}': {exc}") from exc
        try:
            with os.fdopen(handle, "w", encoding="utf-8") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)   # atomic on the same filesystem
        except Exception as exc:
            try:
                os.unlink(temporary)
            except OSError:
                pass
            raise StateStoreError(
                f"Could not write the watermark state file "
                f"'{self.path}': {exc}") from exc
