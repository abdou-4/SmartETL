"""Connector contracts and shared result structures (Phase 3.1).

SmartETL talks to the outside world through two small families of connectors:

- :class:`SourceConnector` reads data (CSV files, MySQL databases, ...).
- :class:`DestinationConnector` writes the transformed records
  (PostgreSQL today, other local destinations later).

Every connector implements the same small contract, so the ETL engine, the
profiling engine and the Streamlit pages can work with any connector without
knowing its internals:

    SourceConnector                     DestinationConnector
    - validate_config(config)           - validate_config(config)
    - normalize_config(config, ...)     - normalize_config(config, ...)
    - test_connection(config)           - test_connection(config)
    - get_metadata(config)              - inspect_destination(config)
    - preview(config, limit)            - load(frame, config, mode)
    - extract(config)                   - preview_destination(config, limit)
    - cleanup()                         - cleanup()

The classes here contain NO vendor-specific code: the implementations live in
their own modules (``csv_source.py``, ``mysql_source.py``,
``postgres_target.py``) and are registered in ``registry.py``. Nothing in this
package imports ``etl`` - the dependency arrow always points from the engine
towards the connectors, never back.

Result structures
-----------------

Connectors return the plain dataclasses defined here, so callers always see
the same fields regardless of the underlying technology:

- :class:`SourceMetadata` - what a source can tell about itself.
- :class:`ExtractionResult` - the DataFrame plus who produced it and how long
  it took.
- :class:`LoadResult` - what a load really wrote, removed and committed.

Errors
------

The error hierarchy of the whole project (``ETLError`` and friends) also
lives here, because connectors raise the same errors the engine raised
before Phase 3.1. ``etl.py`` re-exports them, so every existing
``except etl.ConfigError`` keeps working unchanged.
"""

from __future__ import annotations

import codecs
import os
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import pandas as pd

# Default loading mode of a destination (used when the YAML omits 'mode').
# Every connector can map it to its own implementation detail.
DEFAULT_LOAD_MODE = "append"

# Phase 3.3: the widget kinds the Pipeline Configuration page knows how to
# render for the connectors' declared ``config_form`` fields:
# - text      a free text input (identifiers, sheet names, queries, ...)
# - path      a file path (relative paths resolve against the config file)
# - env_var   the NAME of an environment variable, stored as ${NAME}
# - bool      a checkbox
# - int       a numeric input
# - mode      the loading mode, rendered from the connector's declared modes
# - mapping   a column mapping written as "source:target, other:other_target"
# - columns   a list of column names written as "col1, col2" (Phase 3.4:
#             upsert key columns)
# - json      a JSON object parsed into a mapping (MongoDB filters/projections)
FORM_FIELD_KINDS = frozenset({"text", "path", "env_var", "bool", "int",
                              "mode", "mapping", "columns", "json"})

# Phase 3.4: policies for duplicate keys INSIDE an upsert dataset.
DUPLICATE_KEY_POLICIES = frozenset({"reject", "last"})


def resolve_config_path(value: Any, base_dir: Path | None = None) -> str:
    """Resolve a configured file path against the configuration directory.

    Relative paths of every file-based connector (CSV, JSON, Excel, Parquet,
    SQLite) behave the same way: they are resolved against the directory of
    the configuration file, never against the current working directory.
    Absolute paths are kept unchanged.
    """
    path = Path(str(value or ""))
    if base_dir is not None and not path.is_absolute():
        path = base_dir / path
    return str(path)


def parent_chain_problem(path: Path) -> str | None:
    """Why a new file at ``path`` cannot be created, or ``None`` when it can.

    Read-only helper for the connection tests of file destinations: it must
    NEVER create anything, but a missing destination file with
    ``create_if_missing: true`` may only be reported as available when the
    missing parent directories can reasonably be created - i.e. when the
    nearest existing ancestor of the parent chain is a writable directory.
    A read-only or otherwise unwritable ancestor (or a regular file sitting
    inside the parent chain) is reported as an error string instead.
    """
    parent = path.parent
    if parent.is_dir():
        if os.access(parent, os.W_OK):
            return None
        return f"the directory '{parent}' is not writable"
    # Walk up the missing part of the chain to the nearest existing ancestor.
    current = parent
    while not current.exists():
        next_up = current.parent
        if next_up == current:            # reached the filesystem root
            break
        current = next_up
    if not current.is_dir():
        return (f"the parent directory '{parent}' cannot be created: "
                f"'{current}' exists but is not a directory")
    if not os.access(current, os.W_OK):
        return (f"the parent directory '{parent}' cannot be created: "
                f"'{current}' is not writable")
    return None


def valid_encoding(value: Any) -> bool:
    """True when ``value`` is a Python codec name the codecs module knows."""
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        codecs.lookup(value)
    except (LookupError, TypeError):
        return False
    return True


# --------------------------------------------------------------------------- #
# Phase A: explicit business-key preservation ('string_columns') ------------ #
#
# Business identifiers such as 'INF001', 'BD01' or '001' must survive the
# pipeline EXACTLY as the source stores them. Left to itself, pandas infers
# '001' as the integer 1 and the identifier is corrupted before any
# transformation runs. The per-source 'string_columns' option lets the user
# name the columns that must be read/kept as strings; nothing is ever
# inferred from column names and no surrogate key (etudiant_key, ...) is
# generated here - surrogate keys belong to the warehouse dimension tables.
# --------------------------------------------------------------------------- #

# The documented optional per-source option (every source connector accepts
# it and declares it in ``optional_options``).
STRING_COLUMNS_OPTION = "string_columns"


def normalize_string_columns(value: Any) -> list[str]:
    """The configured ``string_columns`` value as a plain list of names.

    ``None`` / missing become ``[]`` (the option is absent - default
    behaviour is unchanged); a list/tuple of names becomes a de-duplicated
    list preserving the configured order. Malformed values are rejected by
    :func:`validate_string_columns` at configuration time; this helper
    simply ignores anything it cannot use, so extraction never crashes on a
    value validate-config would have refused anyway.
    """
    if isinstance(value, (list, tuple)):
        columns: list[str] = []
        for item in value:
            name = str(item).strip() if isinstance(item, str) else ""
            if name and name not in columns:
                columns.append(name)
        return columns
    return []


def validate_string_columns(source: dict) -> list[str]:
    """Configuration checks for the per-source ``string_columns`` option.

    Returns human-readable error messages (same contract as
    ``SourceConnector.validate_config``): the option must be a list of
    non-empty column names. An absent or empty option is valid and keeps
    the default behaviour.
    """
    errors: list[str] = []
    label = str(source.get("name", "?"))
    value = source.get(STRING_COLUMNS_OPTION)
    if value is None:
        return errors
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        errors.append(
            f"Source '{label}': '{STRING_COLUMNS_OPTION}' must be a list of "
            f"column names, e.g. [matricule, code_departement], got "
            f"{value!r}."
        )
        return errors
    for item in value:
        if not isinstance(item, str) or not item.strip():
            errors.append(
                f"Source '{label}': '{STRING_COLUMNS_OPTION}' entries must "
                f"be non-empty column names, got {item!r}."
            )
    return errors


def _identifier_string(value: Any) -> Any:
    """String form of one scalar value; missing values stay missing.

    Real missing values (NaN / None / NaT) are returned untouched - a null
    never becomes the literal string "nan", "None" or "<NA>". Integral
    floats (7.0, the pandas representation of 7 next to NaN values) become
    "7", never "7.0", so an identifier column that contains nulls keeps the
    same textual representation as a fully populated one.
    """
    if value is None:
        return None
    if isinstance(value, float):
        if pd.isna(value):
            return value
        return str(int(value)) if value.is_integer() else str(value)
    try:
        if pd.isna(value):
            return value
    except (TypeError, ValueError):
        pass                                 # non-scalar: handled by callers
    return str(value)


def apply_string_columns(frame: pd.DataFrame,
                         columns: Any,
                         *,
                         label: str,
                         location: str) -> pd.DataFrame:
    """Convert the configured columns of ``frame`` to string values.

    Used by every source connector AFTER (or during) the read, so preview,
    metadata, profiling and the real extraction see the SAME types. Real
    missing values stay missing; other values become their textual
    representation (leading zeros can only be preserved when the source
    itself stores text - the Excel numeric-cell limitation is documented in
    the README).

    A configured column that the source does not have raises an
    :class:`ExtractError` naming the source, the missing column(s) and the
    columns that DO exist - a typo must never pass silently.

    ``columns`` is the raw configured value; it is normalized here so the
    function is safe to call with whatever the configuration carried.
    """
    names = normalize_string_columns(columns)
    if not names:
        return frame
    if len(frame) == 0 and len(frame.columns) == 0:
        # A completely empty dataset (no header at all): nothing to convert,
        # nothing to check - the connectors report it like any empty source.
        return frame
    missing = [name for name in names if name not in frame.columns]
    if missing:
        available = ", ".join(str(column) for column in frame.columns) or "(none)"
        raise ExtractError(
            f"Source '{label}': '{STRING_COLUMNS_OPTION}' names column(s) "
            f"that do not exist in {location}: {', '.join(missing)}. "
            f"Available columns: {available}. Column names are "
            f"case-sensitive - check the '{STRING_COLUMNS_OPTION}' "
            f"configuration."
        )
    frame = frame.copy()
    for name in names:
        frame[name] = frame[name].map(_identifier_string)
    return frame


# --------------------------------------------------------------------------- #
# Errors (moved from etl.py in Phase 3.1 - etl.py re-exports the same names)
# --------------------------------------------------------------------------- #


class ETLError(Exception):
    """Base class for every error raised by this program."""


class ConfigError(ETLError):
    """The YAML configuration is missing, malformed or incomplete."""


class ExtractError(ETLError):
    """A source (CSV file or MySQL database) could not be read."""


class TransformError(ETLError):
    """A transformation step is unknown or cannot be applied."""


class LoadError(ETLError):
    """Data could not be written to the destination."""


# --------------------------------------------------------------------------- #
# Result structures
# --------------------------------------------------------------------------- #


@dataclass
class SourceMetadata:
    """What a source connector can report about one configured source.

    A connector only fills the fields its underlying technology can supply:
    a CSV file knows its columns and dtypes, a MySQL source knows the tables
    of its database. ``None`` means "not available for this source", and
    connector-specific details live in ``extra`` - metadata is never faked.
    """

    source_name: str
    source_type: str
    available: bool
    error: str | None = None
    columns: list[str] | None = None
    dtypes: list[str] | None = None
    record_count: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        """Plain dictionary form (used by tests and the interface)."""
        return {
            "source_name": self.source_name,
            "source_type": self.source_type,
            "available": self.available,
            "error": self.error,
            "columns": self.columns,
            "dtypes": self.dtypes,
            "record_count": self.record_count,
            "extra": dict(self.extra),
        }


@dataclass
class ExtractionResult:
    """The result of one extraction: data plus provenance and duration."""

    frame: pd.DataFrame
    source_name: str
    source_type: str
    duration_s: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def record_count(self) -> int:
        """Number of extracted records (rows of the DataFrame)."""
        return len(self.frame)


@dataclass
class LoadResult:
    """The result of one load: what was really written and removed.

    ``records_removed`` is ``None`` for append-style loads (nothing is ever
    deleted) and filled by replacement-style loads such as a refresh.
    ``committed`` is ``None`` when the load has no explicit transaction.
    ``details`` carries connector-specific numbers (for example the
    before/deleted/inserted/final_count of a PostgreSQL refresh).

    Phase 3.4: ``records_inserted`` / ``records_updated`` carry the real
    split of an Upsert load (``None`` for the modes that do not update
    existing rows). ``records_written`` stays the TOTAL number of rows the
    load processed, so existing callers keep their meaning.
    """

    destination_type: str
    table: str
    records_written: int
    load_mode: str
    records_removed: int | None = None
    committed: bool | None = None
    duration_s: float = 0.0
    details: dict[str, Any] = field(default_factory=dict)
    records_inserted: int | None = None
    records_updated: int | None = None


# --------------------------------------------------------------------------- #
# Source connector contract
# --------------------------------------------------------------------------- #


class SourceConnector(ABC):
    """Contract for reading one configured data source.

    Implementations are stateless: every call receives the (already
    validated and normalized) source configuration from the YAML file and
    manages its own resources per call - engines are created and disposed
    inside the operation, never parked in a global variable. Connectors that
    genuinely keep a resource open must override :meth:`cleanup` and release
    it there.
    """

    # ---- connector identity (used by registries and the interface) -------- #
    type_name: str = ""            # value of 'type:' in the YAML, e.g. "csv"
    display_name: str = ""         # human-readable name, e.g. "CSV"
    description: str = ""          # one sentence for the interface cards
    # Phase 3 (extensibility): the connector's own semantic version, exposed
    # in the registry metadata so the future interface can display it and
    # detect connector changes. It describes the CONNECTOR contract, not the
    # application version.
    version: str = "1.0.0"
    # Phase 3: options whose VALUE is (or contains) a credential - DSNs and
    # connection URIs. The registry metadata marks the matching config fields
    # as sensitive so the future interface masks them; the values themselves
    # stay in the environment (.env) and are never part of the metadata.
    sensitive_options: frozenset[str] = frozenset()
    # How the Data Sources page presents this connector ("database" explorer
    # with table listing, "file" explorer, or None = no explorer yet).
    explorer_kind: str | None = None
    explorer_title: str = ""       # heading of the explorer section
    # True when the underlying database organizes tables in schemas the
    # explorer can list and switch between (PostgreSQL). Databases that tie
    # the tables to one database/file (MySQL DSN, SQLite file) leave it False.
    supports_schemas: bool = False

    # ---- configuration contract (used by validate-config) ----------------- #
    required_options: frozenset[str] = frozenset()
    optional_options: frozenset[str] = frozenset()
    # Declarative configuration fields for the Pipeline Configuration page
    # (Phase 3.3) - same format as the destination connectors declare.
    config_form: tuple[dict, ...] = ()

    def form_fields(self) -> tuple[dict, ...]:
        """Declarative fields the Pipeline Configuration page renders."""
        return tuple(self.config_form)

    # ---- Phase 3: structured metadata (see connectors/metadata.py) ------- #

    def capabilities(self) -> frozenset[str]:
        """The capabilities this source REALLY implements.

        Derived from the declarations above (never hand-written), so the
        advertised set can only grow when the connector's implementation
        actually grows. Part of the registry metadata.
        """
        from connectors.metadata import source_capabilities_of
        return source_capabilities_of(self)

    def config_schema(self) -> tuple:
        """The configuration fields as structured ConfigField metadata."""
        from connectors.metadata import build_config_fields
        return build_config_fields(self)

    def metadata(self):
        """The full structured ConnectorMetadata of this connector."""
        from connectors.metadata import build_connector_metadata
        return build_connector_metadata(self, "source")

    def validate_config(self, source: dict) -> list[str]:
        """Connector-specific checks; return human-readable error messages.

        Returning an empty list means "this connector accepts the source".
        Raising is reserved for programming errors - configuration problems
        are messages, so ``validate-config`` can report ALL problems at once.
        """
        return []

    def normalize_config(self,
                         source: dict,
                         base_dir: Path | None = None,
                         expand: Callable[[Any, str], Any] | None = None
                         ) -> dict:
        """Return a copy with defaults filled in and values resolved.

        ``expand`` is the engine's ``${VAR}`` environment-placeholder
        expander (injected to keep this package free of engine imports);
        ``base_dir`` is the directory of the configuration file for relative
        paths. The input dictionary is never mutated.
        """
        return dict(source)

    @abstractmethod
    def extract(self, source: dict) -> ExtractionResult:
        """Read the full dataset and return it as an :class:`ExtractionResult`.

        Raises an :class:`ExtractError` subclass with a clear message when
        the source cannot be read (missing file, unreachable database, ...).
        """

    # ---- Phase 3.4: batch (streaming) extraction -------------------------- #
    # ``supports_batching`` declares that the connector can extract records
    # INCREMENTALLY in bounded chunks (``iter_batches``) instead of reading
    # the whole dataset into one DataFrame. Connectors that cannot stream
    # (e.g. a standard JSON file that must be parsed completely) keep the
    # default False and explain why in ``batch_limitation`` - the engine
    # refuses batch mode with that explanation instead of silently loading
    # everything into memory.
    supports_batching: bool = False
    batch_limitation: str | None = None

    def supports_batching_for(self, source: dict) -> bool:
        """Batch capability for ONE configured source.

        Most connectors have a static capability; connectors whose capability
        depends on the configured structure (JSON: only JSON Lines streams)
        override this. The engine checks this BEFORE calling iter_batches, so
        the configured structure is known at decision time.
        """
        return self.supports_batching

    def iter_batches(self, source: dict, batch_size: int,
                     watermark: Any = None) -> Iterable[pd.DataFrame]:
        """Yield the dataset as DataFrames of at most ``batch_size`` rows.

        Only called when ``supports_batching`` is True and the configuration
        was already validated and normalized (paths resolved, DSNs expanded).
        ``watermark`` is only passed by connectors that also support
        incremental extraction (batch + incremental at once). Raises an
        :class:`ExtractError` subclass when the source cannot be read -
        exactly like :meth:`extract`.
        """
        raise ExtractError(
            f"The {self.display_name} source connector does not support "
            f"batch extraction."
            + (f" {self.batch_limitation}" if self.batch_limitation else "")
        )

    # ---- Phase 3.4: incremental extraction -------------------------------- #
    # ``supports_incremental`` declares that the connector can extract only
    # the records NEWER than a watermark through a parameterized, safe query
    # (never string concatenation). File connectors declare False: a file's
    # modification time says nothing about which RECORDS changed.
    supports_incremental: bool = False
    incremental_limitation: str | None = None

    def extract_incremental(self, source: dict,
                            watermark: Any) -> ExtractionResult:
        """Extract only the records with ``watermark_column > watermark``.

        Only called when ``supports_incremental`` is True. ``watermark`` is
        the previously saved scalar value (or the configured
        ``initial_value``); it is bound as a named SQL parameter - never
        interpolated into the query text.
        """
        raise ExtractError(
            f"The {self.display_name} source connector does not support "
            f"incremental extraction."
            + (f" {self.incremental_limitation}"
               if self.incremental_limitation else "")
        )

    @abstractmethod
    def get_metadata(self, source: dict) -> SourceMetadata:
        """Report what this source can tell about itself (never raises).

        An unavailable source is reported with ``available=False`` and an
        ``error`` message - one offline source must never break a whole page
        or report.
        """

    @abstractmethod
    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """Return at most ``limit`` records of the source (read-only).

        Raises an :class:`ExtractError` subclass when the source cannot be
        read; callers on interactive pages catch it.
        """

    def test_connection(self, source: dict) -> dict:
        """Check availability without extracting data.

        Returns ``{"available": bool, "error": str | None}`` and never
        raises for an unreachable source. The default implementation asks
        :meth:`get_metadata`; connectors with a cheaper check override it.
        """
        metadata = self.get_metadata(source)
        return {"available": metadata.available, "error": metadata.error}

    def describe_for_display(self, source: dict) -> dict[str, Any]:
        """Connector-specific keys for the interface's raw-config display.

        Works on the RAW (unexpanded) configuration, so the interface can
        render without any environment variable being set. DSNs must never
        appear in the returned dictionary.
        """
        return {}

    # ---- Data Sources explorer contract (optional) ----------------------- #

    def explorer_resource(self,
                          source: dict,
                          base_dir: Path | None = None,
                          expand: Callable[[Any, str], Any] | None = None
                          ) -> str | None:
        """Connection resource the Data Sources page inspects, or ``None``.

        For a database connector this is the expanded DSN (``None`` when the
        ``${VAR}`` placeholder cannot be expanded); for a file-backed one it
        is the resolved file path. The returned value is only used for the
        read-only inspection calls and is NEVER displayed, logged or stored.
        ``base_dir`` and ``expand`` mean the same as in
        :meth:`normalize_config`.
        """
        return None

    def explorer_etl_tables(self, source: dict) -> list[str]:
        """Tables this source reads (ETL-source tags in the explorer).

        Query-based sources return the tables of their FROM/JOIN clauses;
        table-based sources return the configured table. Used to mark which
        of the discovered tables the pipeline actually reads.
        """
        return []

    def cleanup(self) -> None:
        """Release persistent resources, if the connector holds any.

        The default implementation is a no-op for stateless connectors.
        """

    def cli_lines(self, source: dict, mask_dsn: Callable[[str], str]) -> list[str]:
        """Description lines for the CLI ``validate-config`` output."""
        return []


# --------------------------------------------------------------------------- #
# Destination connector contract
# --------------------------------------------------------------------------- #


class DestinationConnector(ABC):
    """Contract for loading the transformed records into one destination.

    Every connector explicitly declares the loading modes it really supports
    in ``supported_load_modes`` - the engine validates the requested mode
    against this declaration BEFORE touching the destination, so a connector
    never has to improvise a mode it was not built and tested for.

    Phase 3.3 additions:

    - ``default_load_mode`` - the mode used when the YAML omits 'mode'
      (``append`` for the tabular databases, ``overwrite`` for Parquet);
    - :meth:`describe_target` - a generic, secret-free description of the
      output identity (schema / table and/or file), so the engine, the CLI
      and the interface never assume that every destination is a table;
    - ``config_form`` / :meth:`form_fields` - the declarative field list the
      Pipeline Configuration page renders for this connector. The page builds
      its forms from these declarations, never from hardcoded widgets.
    """

    type_name: str = ""            # value of 'type:' in the YAML, e.g. "postgres"
    display_name: str = ""         # human-readable name, e.g. "PostgreSQL"
    description: str = ""          # one sentence for the interface cards
    # Phase 3: connector semantic version + credential-valued options
    # (masked by the interface; see SourceConnector.sensitive_options).
    version: str = "1.0.0"
    sensitive_options: frozenset[str] = frozenset()
    required_options: frozenset[str] = frozenset()
    optional_options: frozenset[str] = frozenset()
    # Loading modes this connector really implements and tests, e.g.
    # frozenset({"append", "refresh"}).
    supported_load_modes: frozenset[str] = frozenset()
    # Mode used when the YAML omits 'mode' (Phase 3.3). Defaults to 'append'
    # so every Phase 1..3.2 configuration keeps its meaning.
    default_load_mode: str = DEFAULT_LOAD_MODE
    # Declarative configuration fields for the Pipeline Configuration page.
    # Each entry: {"key", "label", "kind", "help"[, "default"]} with kind in
    # FORM_FIELD_KINDS. Connectors without a declaration simply get no form
    # (the page falls back to showing the raw keys).
    config_form: tuple[dict, ...] = ()

    def validate_config(self, target: dict) -> list[str]:
        """Connector-specific checks; return human-readable error messages."""
        return []

    def normalize_config(self,
                         target: dict,
                         expand: Callable[[Any, str], Any] | None = None
                         ) -> dict:
        """Return a copy with defaults filled in (the input is not mutated)."""
        return dict(target)

    @abstractmethod
    def test_connection(self, target: dict) -> dict:
        """Check availability; returns ``{"available": ..., "error": ...}``."""

    @abstractmethod
    def inspect_destination(self, target: dict) -> dict:
        """Read-only destination metadata (tables, columns, ... never raises)."""

    @abstractmethod
    def load(self, dataframe: pd.DataFrame, target: dict, mode: str) -> LoadResult:
        """Load the DataFrame with the requested mode and return a LoadResult.

        Raises a :class:`LoadError` subclass when the load fails; a
        replacement-style load must leave the previous content intact in that
        case (transactional behaviour).
        """

    # ---- Phase 3.4: batch (streaming) loading ------------------------------ #
    # ``supports_batch_loading`` declares that the connector can consume an
    # ITERABLE of DataFrames inside ONE destination-side transaction (or one
    # atomic file write), so the engine never needs the complete dataset in
    # memory when batch mode is enabled.
    supports_batch_loading: bool = False
    # Phase 3: True when a failed load ROLLS BACK and leaves the previous
    # destination content intact (database destinations). A file destination
    # that replaces its output atomically is atomic but NOT transactional -
    # it declares False so the capability metadata stays honest.
    transactional_loads: bool = False

    def load_batches(self, batches: Iterable[pd.DataFrame], target: dict,
                     mode: str) -> LoadResult:
        """Consume ``batches`` (DataFrames of the same schema) incrementally.

        Only called when ``supports_batch_loading`` is True. The connector
        owns the transaction scope: it commits once at the end and rolls
        EVERYTHING back when any batch fails, so a failed batched load
        leaves the previous destination content intact - exactly like the
        single-frame :meth:`load`.
        """
        raise ConfigError(
            f"The destination '{self.type_name}' does not support batch "
            f"loading - disable 'pipeline.execution.batch' or choose a "
            f"destination that streams."
        )

    def describe_target(self, target: dict) -> dict:
        """Generic, secret-free description of the output identity.

        The engine and the interface use it instead of assuming that every
        destination has a database table. ``kind`` is ``"database"`` or
        ``"file"``; ``schema``/``table`` describe tabular outputs and
        ``file`` the output file of file-based destinations. The DSN (or its
        variable name) is deliberately NOT part of the result.
        """
        return {"type": self.type_name, "display_name": self.display_name,
                "kind": None, "schema": None, "table": None, "file": None}

    def form_fields(self) -> tuple[dict, ...]:
        """Declarative fields the Pipeline Configuration page renders."""
        return tuple(self.config_form)

    # ---- Phase 3: structured metadata (see connectors/metadata.py) ------- #

    def capabilities(self) -> frozenset[str]:
        """The capabilities this destination REALLY implements.

        Derived from ``supported_load_modes``, ``supports_batch_loading``
        and ``transactional_loads`` (never hand-written).
        """
        from connectors.metadata import destination_capabilities_of
        return destination_capabilities_of(self)

    def config_schema(self) -> tuple:
        """The configuration fields as structured ConfigField metadata."""
        from connectors.metadata import build_config_fields
        return build_config_fields(self)

    def metadata(self):
        """The full structured ConnectorMetadata of this connector."""
        from connectors.metadata import build_connector_metadata
        return build_connector_metadata(self, "destination")

    def preview_destination(self, target: dict,
                            limit: int = 10) -> pd.DataFrame | None:
        """Read back a few records, or ``None`` when the destination cannot.

        The engine falls back to showing the transformed dataset when the
        destination offers no read-back. May raise an :class:`ETLError` when
        a supported read-back fails; the engine catches it.
        """
        return None

    def cleanup(self) -> None:
        """Release persistent resources, if the connector holds any."""
