"""Configurable transformations: the built-in implementations and the
``register_transform`` registry.

Every transform declares the options it accepts; ``apply_transforms``
validates each configured step against its registered contract before
applying it, so an invalid option can never reach the data. Adding a
transformation means: implement it, register it here, add tests - the
engine, the CLI and the interface discover it through the registry.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
import tempfile
from datetime import datetime
from typing import Any, Callable, Iterable
import pandas as pd
# Phase 3.1: the connector architecture. The source and destination
# implementations (and the generic SQLAlchemy helpers) moved into the
# connectors/ package; this engine resolves them through the registries.
# The public function names are re-exported below so every existing
# caller (tests, app.py) keeps working unchanged.
from connectors import get_destination_connector, get_source_connector
from connectors.base import TransformError
from connectors.database import sanitize_error_text

from core.engine.events import (  # noqa: F401
    ProgressCallback,
    _emit,
)

from core.engine.logging_setup import (  # noqa: F401
    log,
)

# Phase 3 (extensibility): the structured DESCRIPTION layer for the
# registry. TransformParam/TransformMetadata are plain dataclasses; the
# metadata lives in its own module so the execution side and the
# description side stay cleanly separated.
from transformations.metadata import (  # noqa: F401
    TransformMetadata,
    TransformParam,
    synthesize_metadata,
)
from dataclasses import replace as _dataclass_replace

# Transformations that are safe to apply to a batch INDEPENDENTLY (row-wise
# or column-wise, no cross-row state). 'deduplicate' is handled with a
# cross-batch key store instead (see _SeenKeyStore).
BATCH_SAFE_TRANSFORMS = frozenset({"select_columns", "rename", "trim",
                                   "lower", "filter", "add_column"})

# Registry: transformation name -> (function, allowed option names, validator).
# YAML steps select a function by name, so adding a transformation is a matter
# of decorating a new function with @register_transform(...). The validator
# checks the step's parameters (presence and types) at configuration time, so
# a malformed step is rejected by `validate-config` BEFORE the pipeline runs.
TRANSFORMS: dict[str, tuple[Callable[..., pd.DataFrame], set[str],
                            Callable[[dict], list[str]]]] = {}

# Phase 3: the structured metadata of every registered transformation,
# keyed by the SAME names as TRANSFORMS. This is not a second registry: it
# is the description half of the ONE registry (TRANSFORMS executes,
# TRANSFORM_METADATA describes), always kept in sync by
# register_transform. ``apply_transforms`` and the validators keep reading
# TRANSFORMS exactly as before.
TRANSFORM_METADATA: dict[str, TransformMetadata] = {}

def _no_param_errors(parameters: dict) -> list[str]:
    """Default validator for transformations with optional free-form options."""
    return []

def register_transform(*allowed_options: str,
                       validate: Callable[[dict], list[str]] | None = None,
                       metadata: TransformMetadata | None = None,
                       ) -> Callable:
    """Decorator: store the function, its options and its validator in TRANSFORMS.

    Existing call style is unchanged::

        @register_transform("columns", validate=_check_columns_option)
        def select_columns(frame, columns=None): ...

    Phase 3 adds the optional ``metadata=`` keyword: a hand-written
    :class:`TransformMetadata` describing the transformation (display name,
    category, parameter descriptors, ...). Without it the registry
    synthesizes a minimal entry from the docstring and the allowed options,
    so EVERY registered transformation is discoverable through the
    metadata APIs.

    The ``batch_safe`` flag is NOT taken from the hand-written descriptor:
    the registry DERIVES it from the authoritative ``BATCH_SAFE_TRANSFORMS``
    set (C4), so the metadata can never advertise batch-safety the batch
    executor does not actually rely on.
    """

    def decorator(func: Callable[..., pd.DataFrame]) -> Callable[..., pd.DataFrame]:
        TRANSFORMS[func.__name__] = (func, set(allowed_options), validate or _no_param_errors)
        described = metadata or synthesize_metadata(
            func.__name__, func, set(allowed_options))
        # C4: batch_safe is derived from the authoritative execution-side
        # declaration, overriding whatever the descriptor claimed.
        TRANSFORM_METADATA[func.__name__] = _dataclass_replace(
            described,
            batch_safe=func.__name__ in BATCH_SAFE_TRANSFORMS)
        return func

    return decorator


def get_transform_metadata(name: str) -> TransformMetadata:
    """The structured metadata of ONE registered transformation.

    Raises a :class:`TransformError` naming the available transformations
    when ``name`` is unknown - the same clear-error convention the engine
    uses for unknown steps.
    """
    entry = TRANSFORM_METADATA.get(str(name))
    if entry is None:
        available = ", ".join(sorted(TRANSFORM_METADATA))
        raise TransformError(
            f"Unknown transformation '{name}'. Available transformations: "
            f"{available}.")
    return entry


def list_transform_metadata() -> tuple[TransformMetadata, ...]:
    """The metadata of EVERY registered transformation, name-sorted.

    The future interface renders the transformation picker and the per-step
    parameter forms from this list - the registry is the only source, no
    hardcoded transformation list anywhere.
    """
    return tuple(TRANSFORM_METADATA[name] for name in sorted(TRANSFORM_METADATA))

def _check_columns_option(parameters: dict) -> list[str]:
    """'columns' must be a non-empty list of non-empty strings."""
    columns = parameters.get("columns")
    if not isinstance(columns, list) or not columns:
        return ["'columns' is required and must be a non-empty list of column names."]
    if not all(isinstance(column, str) and column.strip() for column in columns):
        return ["'columns' must contain only non-empty strings."]
    return []

def _check_rename_params(parameters: dict) -> list[str]:
    """'mapping' must be a non-empty dict with string keys and string values."""
    mapping = parameters.get("mapping")
    if not isinstance(mapping, dict) or not mapping:
        return ["'mapping' is required and must be a non-empty mapping of "
                "{old_name: new_name}."]
    if not all(isinstance(key, str) and isinstance(value, str)
               for key, value in mapping.items()):
        return ["'mapping' keys and values must be strings."]
    return []

def _check_deduplicate_params(parameters: dict) -> list[str]:
    """'subset' is optional, but when given it must be a list of column names."""
    subset = parameters.get("subset")
    if subset is None:
        return []
    if not isinstance(subset, list) or not subset:
        return ["'subset' must be a non-empty list of column names when provided."]
    if not all(isinstance(column, str) and column.strip() for column in subset):
        return ["'subset' must contain only non-empty strings."]
    return []

def _check_filter_params(parameters: dict) -> list[str]:
    """'column' is a string; exactly one of 'equals' or 'in' must be given."""
    errors: list[str] = []

    column = parameters.get("column")
    if not isinstance(column, str) or not column.strip():
        errors.append("'column' is required and must be a non-empty string.")

    has_equals = "equals" in parameters
    has_in = "in" in parameters
    if has_equals and has_in:
        errors.append("provide either 'equals' or 'in', not both.")
    elif not has_equals and not has_in:
        errors.append("requires 'equals' (one value) or 'in' (a list of values).")
    elif has_in and not isinstance(parameters["in"], list):
        errors.append("'in' must be a list of values.")

    return errors

def _check_add_column_params(parameters: dict) -> list[str]:
    """'name' must be a non-empty string; 'value' is free-form."""
    name = parameters.get("name")
    if not isinstance(name, str) or not name.strip():
        return ["'name' is required and must be a non-empty string."]
    return []

def _require_columns(frame: pd.DataFrame, columns: Iterable[Any],
                     transform: str) -> None:
    """Raise a readable error when a configured column does not exist."""
    missing = [str(column) for column in columns if column not in frame.columns]
    if missing:
        available = ", ".join(str(column) for column in frame.columns)
        raise TransformError(
            f"'{transform}': column(s) not found: {', '.join(missing)}. "
            f"Available columns: {available or '(none)'}"
        )

def _map_strings(series: pd.Series, function: Callable[[str], str]) -> pd.Series:
    """Apply a string function to the text values of a column only.

    Numbers, None and NaN are returned unchanged, which is why this helper is
    used instead of ``series.str.strip()``: the latter can turn a missing value
    into the literal string "nan" on some dtypes.
    """
    return series.map(lambda value: function(value) if isinstance(value, str) else value)

def _as_column_list(value: Any, transform: str, option: str) -> list[str]:
    if value is None:
        raise TransformError(f"'{transform}' requires the option '{option}'.")
    if isinstance(value, str):
        return [value]
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return value
    raise TransformError(
        f"'{transform}': option '{option}' must be a column name or a list of "
        f"column names, got {value!r}."
    )

# ---- Phase 3: hand-written metadata of the built-in transformations ----- #
# Every descriptor below states what the implementation ACTUALLY does; the
# future interface renders its parameter forms from these definitions.

_SELECT_COLUMNS_METADATA = TransformMetadata(
    name="select_columns",
    display_name="Select columns",
    description="Keep only the configured columns, in the configured order.",
    category="columns",
    parameters=(
        TransformParam(
            name="columns", label="Columns", type="string_list",
            required=True,
            constraint="A non-empty list of existing column names.",
            description="The columns to keep, in the configured order."),
    ),
    deterministic=True,
    modifies_data=True,          # drops every column that is not kept
    creates_columns=False,
    input_requirements=(
        "The configured columns must exist in the incoming DataFrame."),
)

_RENAME_METADATA = TransformMetadata(
    name="rename",
    display_name="Rename columns",
    description="Rename columns using a {old_name: new_name} mapping.",
    category="columns",
    parameters=(
        TransformParam(
            name="mapping", label="Mapping", type="mapping",
            required=True,
            constraint="A non-empty {old_name: new_name} mapping of strings.",
            description="Renames each listed column; names not listed stay "
                        "unchanged."),
    ),
    deterministic=True,
    modifies_data=True,
    creates_columns=False,
    input_requirements=(
        "The mapping KEYS must be existing columns of the incoming "
        "DataFrame."),
)

_TRIM_METADATA = TransformMetadata(
    name="trim",
    display_name="Trim text",
    description=("Remove leading/trailing spaces from the text values of "
                 "the given columns."),
    category="text",
    parameters=(
        TransformParam(
            name="columns", label="Columns", type="string_list",
            required=True,
            constraint="A non-empty list of existing column names.",
            description="Only STRING values are trimmed; numbers and nulls "
                        "are untouched."),
    ),
    deterministic=True,
    modifies_data=True,
    creates_columns=False,
    input_requirements=(
        "The configured columns must exist in the incoming DataFrame."),
)

_LOWER_METADATA = TransformMetadata(
    name="lower",
    display_name="Lowercase text",
    description=("Convert the text values of the given columns to "
                 "lowercase."),
    category="text",
    parameters=(
        TransformParam(
            name="columns", label="Columns", type="string_list",
            required=True,
            constraint="A non-empty list of existing column names.",
            description="Only STRING values are lowercased; numbers and "
                        "nulls are untouched."),
    ),
    deterministic=True,
    modifies_data=True,
    creates_columns=False,
    input_requirements=(
        "The configured columns must exist in the incoming DataFrame."),
)

_DEDUPLICATE_METADATA = TransformMetadata(
    name="deduplicate",
    display_name="Deduplicate rows",
    description=("Drop duplicated rows (by the configured subset of "
                 "columns, or whole rows when no subset is given)."),
    category="rows",
    parameters=(
        TransformParam(
            name="subset", label="Subset", type="string_list",
            required=False,
            constraint="When given, a non-empty list of existing column "
                       "names.",
            description="Two rows are duplicates when these columns are "
                        "equal; without it the whole row is compared. The "
                        "first occurrence is kept."),
    ),
    deterministic=True,
    modifies_data=True,          # removes duplicate rows
    creates_columns=False,
    input_requirements=(
        "The subset columns (when configured) must exist in the incoming "
        "DataFrame."),
)

_FILTER_METADATA = TransformMetadata(
    name="filter",
    display_name="Filter rows",
    description=("Keep only the rows where a column matches a value or "
                 "belongs to a list."),
    category="rows",
    parameters=(
        TransformParam(
            name="column", label="Column", type="string",
            required=True,
            constraint="A non-empty string naming an existing column.",
            description="The column the condition is applied to."),
        TransformParam(
            name="equals", label="Equals", type="value",
            required=False,
            constraint="Exactly ONE of 'equals' or 'in' must be given.",
            description="Keep the rows where the column equals this value."),
        TransformParam(
            name="in", label="In", type="value",
            required=False,
            constraint="A list of values; exactly ONE of 'equals' or 'in' "
                       "must be given.",
            description="Keep the rows where the column is one of these "
                        "values."),
    ),
    deterministic=True,
    modifies_data=True,          # removes the non-matching rows
    creates_columns=False,
    input_requirements=(
        "The configured column must exist in the incoming DataFrame."),
)

_ADD_COLUMN_METADATA = TransformMetadata(
    name="add_column",
    display_name="Add column",
    description=("Add a column filled with a constant value (e.g. a source "
                 "tag or a date)."),
    category="columns",
    parameters=(
        TransformParam(
            name="name", label="Column name", type="string",
            required=True,
            constraint="A non-empty string.",
            description="The name of the new column."),
        TransformParam(
            name="value", label="Value", type="value",
            required=False,
            constraint="Any scalar value (string, number, boolean, null).",
            description="The constant every row receives; omitted means an "
                        "empty column."),
    ),
    deterministic=True,
    modifies_data=False,         # existing data is never changed
    creates_columns=True,        # it ADDS a derived column
    input_requirements="",
)

@register_transform("columns", validate=_check_columns_option,
                   metadata=_SELECT_COLUMNS_METADATA)
def select_columns(frame: pd.DataFrame, columns: Any = None) -> pd.DataFrame:
    """Keep only the configured columns, in the configured order."""
    wanted = _as_column_list(columns, "select_columns", "columns")
    _require_columns(frame, wanted, "select_columns")
    return frame.loc[:, wanted].copy()

@register_transform("mapping", validate=_check_rename_params,
                   metadata=_RENAME_METADATA)
def rename(frame: pd.DataFrame, mapping: Any = None) -> pd.DataFrame:
    """Rename columns using a {old_name: new_name} mapping."""
    if not isinstance(mapping, dict) or not mapping:
        raise TransformError(
            "'rename' requires a non-empty 'mapping' of {old_name: new_name}."
        )
    _require_columns(frame, mapping.keys(), "rename")
    return frame.rename(columns=mapping)

@register_transform("columns", validate=_check_columns_option,
                   metadata=_TRIM_METADATA)
def trim(frame: pd.DataFrame, columns: Any = None) -> pd.DataFrame:
    """Remove leading/trailing spaces from the text values of the given columns."""
    wanted = _as_column_list(columns, "trim", "columns")
    _require_columns(frame, wanted, "trim")

    result = frame.copy()
    for column in wanted:
        result[column] = _map_strings(result[column], str.strip)
    return result

@register_transform("columns", validate=_check_columns_option,
                   metadata=_LOWER_METADATA)
def lower(frame: pd.DataFrame, columns: Any = None) -> pd.DataFrame:
    """Convert the text values of the given columns to lowercase."""
    wanted = _as_column_list(columns, "lower", "columns")
    _require_columns(frame, wanted, "lower")

    result = frame.copy()
    for column in wanted:
        result[column] = _map_strings(result[column], str.lower)
    return result

@register_transform("subset", validate=_check_deduplicate_params,
                   metadata=_DEDUPLICATE_METADATA)
def deduplicate(frame: pd.DataFrame, subset: Any = None,
                _tracker: "Any | None" = None) -> pd.DataFrame:
    """Drop duplicated rows.

    With ``subset`` (e.g. ["id"]) two rows are duplicates when those columns
    are equal. Without ``subset`` the whole row is compared.

    Phase 3.4 batch mode: the engine passes a ``_tracker`` (a disk-backed
    store of already-seen keys). Duplicates can occur ACROSS batches, never
    only inside one batch - the tracker keeps the first occurrence over the
    WHOLE stream, so the semantics are exactly those of the full-DataFrame
    deduplication above (see _SeenKeyStore).
    """
    subset_columns = None
    if subset is not None:
        subset_columns = _as_column_list(subset, "deduplicate", "subset")
        _require_columns(frame, subset_columns, "deduplicate")

    if _tracker is None:
        result = frame.drop_duplicates(subset=subset_columns, keep="first")
        return result.reset_index(drop=True)

    # Batch mode: cross-batch 'keep first' through the bounded key store.
    key_columns = (list(frame.columns) if subset_columns is None
                   else list(subset_columns))
    keep_mask = []
    for row in frame[key_columns].itertuples(index=False, name=None):
        keep_mask.append(_tracker.mark(_dedup_digest(row)))
    return frame.loc[keep_mask].reset_index(drop=True)

def _canonical_value(value: Any) -> bytes:
    """Type-tagged, stable bytes for one dedup key value.

    Mirrors pandas equality semantics closely enough for deduplication:
    missing values (None / NaN / NaT) share one marker, numbers compare by
    value (1 == 1.0, as in Python), strings/datetimes compare exactly. The
    type tag prevents '1' (string) and 1 (number) from colliding.
    """
    if value is None or value is pd.NaT or \
            (isinstance(value, float) and pd.isna(value)) or \
            (not isinstance(value, (str, bytes, bool, int, float,
                                    datetime, pd.Timestamp))
             and pd.isna(value)):
        return b"N\x00"
    if isinstance(value, (bool,)):
        return b"b\x00" + (b"1" if value else b"0")
    if isinstance(value, (int, float)):
        return b"n\x00" + repr(float(value)).encode("ascii")
    if isinstance(value, str):
        return b"s\x00" + value.encode("utf-8", errors="surrogatepass")
    if isinstance(value, bytes):
        return b"x\x00" + value.hex().encode("ascii")
    if hasattr(value, "isoformat"):        # datetime / pd.Timestamp / Date
        return b"d\x00" + value.isoformat().encode("ascii")
    return b"o\x00" + repr(value).encode("utf-8", errors="replace")

def _dedup_digest(values: tuple) -> bytes:
    """Fixed-size digest of one dedup key (16 bytes per row, disk-backed)."""
    hasher = hashlib.blake2b(digest_size=16)
    for value in values:
        hasher.update(_canonical_value(value))
        hasher.update(b"\x01")            # field separator
    return hasher.digest()

class _SeenKeyStore:
    """Disk-backed store of already-seen deduplication keys.

    Cross-batch deduplication cannot use a per-batch check: duplicates can
    occur across batches AND across sources. Holding every distinct key in
    RAM would grow with the dataset, so the keys (fixed 16-byte digests)
    live in a temporary SQLite database on disk - the engine's memory stays
    bounded by the batch size whatever the dataset's size, and the "keep
    first" semantics of the full-DataFrame deduplication are preserved
    exactly (records are seen in the same order in both modes). The store is
    recreated per load attempt (a retried load re-reads the whole stream
    after its rollback) and removed when the run ends.
    """

    def __init__(self) -> None:
        self._directory = tempfile.mkdtemp(prefix="smartetl_dedup_")
        self._connection = sqlite3.connect(
            os.path.join(self._directory, "keys.db"))
        self._connection.execute(
            "CREATE TABLE seen (digest BLOB PRIMARY KEY) WITHOUT ROWID")

    def mark(self, digest: bytes) -> bool:
        """Record a key; True when it was NEW (its first occurrence)."""
        cursor = self._connection.execute(
            "INSERT OR IGNORE INTO seen (digest) VALUES (?)", (digest,))
        return cursor.rowcount == 1

    def close(self) -> None:
        try:
            self._connection.close()
        finally:
            shutil.rmtree(self._directory, ignore_errors=True)

@register_transform("column", "equals", "in", validate=_check_filter_params,
                   metadata=_FILTER_METADATA)
def filter(frame: pd.DataFrame, **options: Any) -> pd.DataFrame:
    """Keep only the rows where a column matches a value or belongs to a list."""
    column = options.get("column")
    if not isinstance(column, str):
        raise TransformError("'filter' requires the option 'column'.")
    _require_columns(frame, [column], "filter")

    if "in" in options:
        values = options["in"]
        if not isinstance(values, list):
            raise TransformError("'filter': option 'in' must be a list of values.")
        mask = frame[column].isin(values)
    elif "equals" in options:
        mask = frame[column] == options["equals"]
    else:
        raise TransformError(
            "'filter' requires either 'equals' (one value) or 'in' (a list of values)."
        )
    return frame.loc[mask].reset_index(drop=True)

@register_transform("name", "value", validate=_check_add_column_params,
                   metadata=_ADD_COLUMN_METADATA)
def add_column(frame: pd.DataFrame, name: Any = None, value: Any = None) -> pd.DataFrame:
    """Add a column filled with a constant value (e.g. a source tag or a date)."""
    if not isinstance(name, str) or not name:
        raise TransformError("'add_column' requires a non-empty 'name'.")
    result = frame.copy()
    result[name] = value
    return result

def apply_transforms(frame: pd.DataFrame, steps: list[dict],
                     progress: ProgressCallback | None = None,
                     _batch_tracker: "Any | None" = None) -> pd.DataFrame:
    """Apply every configured step, in order, and return a new DataFrame.

    The input DataFrame is never modified: the caller can still use it (for
    example to log row counts before and after the transformations).

    With ``progress``, one event is emitted before every step ('running') and
    after it ('success' with the record count, or 'failed' with the error), so
    a caller can follow the transformations while they actually run.

    Phase 3.4 batch mode: ``_batch_tracker`` (a cross-batch deduplication key
    store) is forwarded to the 'deduplicate' step, which then keeps the first
    occurrence over the WHOLE stream instead of only inside the current
    batch - the semantics stay identical to the full-DataFrame mode.
    """
    result = frame.copy()

    for index, step in enumerate(steps, start=1):
        if not isinstance(step, dict) or not step.get("step"):
            raise TransformError(
                f"Transform step {index} must be a mapping with a 'step' name, "
                f"got {step!r}."
            )

        name = step["step"]
        if name not in TRANSFORMS:
            available = ", ".join(sorted(TRANSFORMS))
            raise TransformError(
                f"Unknown transformation '{name}' at step {index}. "
                f"Available transformations: {available}."
            )

        function, allowed, _validator = TRANSFORMS[name]
        unknown_options = sorted(set(step) - {"step"} - allowed)
        if unknown_options:
            raise TransformError(
                f"Transformation '{name}' (step {index}) has unsupported "
                f"option(s): {', '.join(unknown_options)}. Allowed: "
                f"{', '.join(sorted(allowed)) or 'none'}."
            )

        parameters = {key: value for key, value in step.items() if key != "step"}
        _emit(progress, {"stage": "transform", "index": index, "name": name,
                         "status": "running"})
        try:
            if name == "deduplicate" and _batch_tracker is not None:
                result = function(result, _tracker=_batch_tracker, **parameters)
            else:
                result = function(result, **parameters)
        except TransformError as exc:
            _emit(progress, {"stage": "transform", "index": index, "name": name,
                             "status": "failed", "error": str(exc)})
            raise
        except Exception as exc:  # unexpected pandas error -> readable message
            # A raw exception representation can embed record values (pandas
            # echoes the offending value in its messages). The shared error
            # normalizer keeps the class name and the description without the
            # data. The failure stays a failure: nothing is swallowed here.
            _emit(progress, {"stage": "transform", "index": index, "name": name,
                             "status": "failed",
                             "error": sanitize_error_text(str(exc))})
            raise TransformError(
                f"Transformation '{name}' failed at step {index}: "
                f"{sanitize_error_text(exc)}"
            ) from exc

        log.info("Step %d/%d '%s' applied -> %d record(s)",
                 index, len(steps), name, len(result))
        _emit(progress, {"stage": "transform", "index": index, "name": name,
                         "status": "success", "records": len(result)})

    return result
