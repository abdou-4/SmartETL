"""DuckDB destination connector (Phase 3.3) - local analytical database file.

DuckDB is a single-file analytical database; SmartETL treats the file as an
OUTPUT owned by the pipeline. The connector uses the NATIVE ``duckdb``
Python API (not a SQLAlchemy dialect): DuckDB supports transactions and
schemas out of the box, and the native API keeps the connector independent
of the duckdb/SQLAlchemy dialect version matrix.

Behaviour (tested):

- ``append``      - the records are inserted; a missing table is created
  from the DataFrame types (this is an owned output file), an existing
  table is never altered;
- columns are matched BY NAME, never by position: the insert names every
  destination column explicitly and projects the incoming data by column
  name, so a DataFrame whose columns arrive in a different order cannot
  put values into the wrong destination columns. Missing, unexpected or
  duplicate columns are rejected BEFORE any record is written or deleted
  (Phase 3.3.1);
- ``refresh``     - replaces ONLY the content of the configured table inside
  ONE transaction (count, DELETE, INSERT, COMMIT - or ROLLBACK leaving the
  previous content intact). The column validation runs BEFORE the DELETE,
  so an invalid dataset never removes the previous records. Other schemas
  and other tables of the file are never touched, the file is never
  replaced as a whole, and the table is never dropped or recreated, so its
  columns and constraints survive;
- ``upsert`` (Phase 3.4) - inserts the records whose key is new and updates
  the records whose key already exists (DuckDB native ``ON CONFLICT (keys)
  DO UPDATE``). The key columns must match a PRIMARY KEY or UNIQUE
  constraint of the destination table - the connector verifies that via
  ``information_schema`` before anything is written;
- a missing SCHEMA inside the file is created automatically (documented
  difference to the protected PostgreSQL server, where schemas are only
  created when ``create_schema: true`` is explicitly configured);
- a missing database FILE is only created when ``create_if_missing: true``
  is explicitly configured - including the parent directories it needs
  (Phase 3.3.1); ``test_connection`` never creates anything;
- identifiers (table, schema) must be plain identifiers (validated at
  configuration time) and are always double-quoted in SQL, so no identifier
  is ever built by unsafe interpolation;
- parameterized queries are used for every value, and the connection is
  always closed - also when a load fails.

Schemas: ``main`` is the default schema of a DuckDB file; several schemas
can coexist (``main.customers``, ``analytics.monthly_sales``,
``staging.raw_orders``).
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Iterable
from itertools import chain
from pathlib import Path
from typing import Any

import pandas as pd

from connectors.base import (ConfigError, DestinationConnector, LoadError,
                             LoadResult, DUPLICATE_KEY_POLICIES,
                             parent_chain_problem)
from connectors.base import resolve_config_path
from connectors.database import sanitize_connection_error
from connectors.upsert import dedupe_by_policy, frame_key_tuples

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

SUPPORTED_SUFFIXES = (".duckdb",)
DEFAULT_SCHEMA = "main"

_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SYSTEM_SCHEMAS = frozenset({"information_schema", "pg_catalog", "temp"})

# Safety valve for the per-batch existing-key queries of the upsert (the
# parameters are bound, never interpolated).
_KEY_CHUNK = 300


def is_plain_identifier(value: object) -> bool:
    """True for a plain, unambiguous SQL identifier (defense in depth)."""
    return isinstance(value, str) and bool(_IDENTIFIER_PATTERN.match(value))


def _quote(identifier: str) -> str:
    """Double-quote a validated plain identifier for SQL."""
    if not is_plain_identifier(identifier):
        raise LoadError(
            f"DuckDB identifier {identifier!r} is not a plain identifier "
            f"(letters, digits, underscores).")
    return f'"{identifier}"'


def _quote_column(name: str) -> str:
    """Double-quote any column name safely (embedded quotes escaped).

    Column names are data-driven (they come from information_schema and
    from the incoming DataFrame), so unlike table/schema identifiers they
    are not restricted to plain identifiers - but they are ALWAYS passed
    through this quoting, never interpolated raw into SQL.
    """
    return '"' + str(name).replace('"', '""') + '"'


def _qualified(schema: str | None, table: str) -> str:
    """Quoted schema.table reference (or the quoted table alone)."""
    table_sql = _quote(table)
    return f"{_quote(schema)}.{table_sql}" if schema else table_sql


def _import_duckdb():
    """Import the duckdb module with a clear error when it is missing."""
    try:
        import duckdb
    except ImportError as exc:      # pragma: no cover - dependency guard
        raise LoadError(
            "The duckdb package is not installed. Add it with "
            "'uv add duckdb' (see the README) and retry."
        ) from exc
    return duckdb


class DuckDbDestinationConnector(DestinationConnector):
    """Loads the transformed records into a DuckDB database file."""

    type_name = "duckdb"
    display_name = "DuckDB"
    description = ("Load the transformed records into a local DuckDB "
                   "analytical database file, with schema support (append, "
                   "transactional refresh, or upsert).")
    required_options = frozenset({"path", "table"})
    optional_options = frozenset({"mode", "schema", "create_if_missing",
                                  "allow_empty_refresh", "key_columns",
                                  "duplicate_keys_policy"})
    supported_load_modes = frozenset({"append", "refresh", "upsert"})
    default_load_mode = "append"
    supports_batch_loading = True
    # Phase 3 metadata: loads run in transactions (rollback on failure).
    transactional_loads = True
    config_form = (
        {"key": "path", "label": "Database file path", "kind": "path",
         "help": "Output file (.duckdb). Relative paths are resolved "
                 "against the configuration file's directory."},
        {"key": "schema", "label": "Schema", "kind": "text",
         "default": DEFAULT_SCHEMA,
         "help": "Target schema inside the file (default: main). A missing "
                 "schema is created automatically - the file belongs to the "
                 "pipeline."},
        {"key": "table", "label": "Table", "kind": "text",
         "help": "Destination table; a missing table is created from the "
                 "DataFrame types, an existing one is never altered."},
        {"key": "mode", "label": "Loading mode", "kind": "mode"},
        {"key": "create_if_missing", "label": "Create the file if missing",
         "kind": "bool", "default": False,
         "help": "Allow the pipeline to create the database file on the "
                 "first load (including its parent directories). Without "
                 "it, a missing file stops the run."},
        # Advanced settings (Phase 3.3.1): the safety switch lives in the
        # Advanced Settings section of the Pipeline Configuration page.
        {"key": "allow_empty_refresh", "label": "Allow empty refresh",
         "kind": "bool", "default": False, "advanced": True,
         "help": "Allow a refresh whose transformed dataset is EMPTY (it "
                 "would erase the whole table). Off by default: an empty "
                 "refresh is refused and nothing is deleted."},
        # Phase 3.4 Upsert settings: only used when the mode is 'upsert'.
        {"key": "key_columns", "label": "Upsert key columns", "kind": "columns",
         "help": "Required for Upsert: the destination column(s) that "
                 "identify a record, comma separated. The table needs a "
                 "PRIMARY KEY or UNIQUE constraint on exactly those "
                 "columns."},
        {"key": "duplicate_keys_policy", "label": "Duplicate keys policy",
         "kind": "text", "default": "", "advanced": True,
         "help": "What to do with duplicate keys INSIDE the incoming data "
                 "in Upsert mode: leave empty for the default 'reject' "
                 "(refuse with an actionable error) or set 'last' (keep "
                 "the last occurrence deterministically)."},
    )

    # ---- configuration ------------------------------------------------------ #

    def validate_config(self, target: dict) -> list[str]:
        """Mode, identifier, boolean and file-extension checks."""
        errors: list[str] = []

        mode = target.get("mode", self.default_load_mode)
        if mode not in self.supported_load_modes:
            errors.append(
                f"'target.mode': unsupported value {mode!r}. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")

        table = target.get("table")
        if table is not None and not is_plain_identifier(table):
            errors.append(
                f"'target.table' must be a plain identifier (letters, digits, "
                f"underscores), got {table!r}.")

        schema = target.get("schema")
        if schema is not None and not is_plain_identifier(schema):
            errors.append(
                f"'target.schema' must be a plain identifier, got {schema!r}.")

        create_if_missing = target.get("create_if_missing", False)
        if not isinstance(create_if_missing, bool):
            errors.append("'target.create_if_missing' must be a boolean.")

        allow_empty_refresh = target.get("allow_empty_refresh", False)
        if not isinstance(allow_empty_refresh, bool):
            errors.append("'target.allow_empty_refresh' must be a boolean.")

        # Phase 3.4: Upsert settings (validated for every mode so a typo is
        # reported even before the mode switches to upsert).
        mode_value = target.get("mode", self.default_load_mode)
        key_columns = target.get("key_columns")
        if key_columns is not None:
            if isinstance(key_columns, str):
                key_columns = [key_columns]
            if not isinstance(key_columns, list) or not key_columns or \
                    not all(isinstance(column, str) and column.strip()
                            for column in key_columns):
                errors.append(
                    "'target.key_columns' must be a column name or a list "
                    "of column names (the upsert keys).")
            elif mode_value == "upsert":
                for column in key_columns:
                    if not is_plain_identifier(column):
                        errors.append(
                            f"'target.key_columns' entries must be plain "
                            f"identifiers, got {column!r}.")
            else:
                errors.append(
                    "'target.key_columns' only applies when 'target.mode' "
                    "is 'upsert'.")
        elif mode_value == "upsert":
            errors.append(
                "'target.key_columns' is required for Upsert mode: list "
                "the destination column(s) that identify a record (the "
                "table needs a primary key or unique constraint on them).")

        policy = target.get("duplicate_keys_policy")
        if policy is not None and policy not in DUPLICATE_KEY_POLICIES:
            errors.append(
                f"'target.duplicate_keys_policy' must be one of "
                f"{', '.join(sorted(DUPLICATE_KEY_POLICIES))} (how duplicate "
                f"keys INSIDE the upsert data are handled), got {policy!r}.")

        suffix = Path(str(target.get("path", ""))).suffix.lower()
        if suffix and suffix not in SUPPORTED_SUFFIXES:
            errors.append(
                f"'target.path': DuckDB file extension {suffix!r}. "
                f"Supported: {', '.join(SUPPORTED_SUFFIXES)}.")
        return errors

    def normalize_config(self, target, base_dir=None, expand=None):
        """Resolve the file path against the config directory; fill defaults."""
        normalized = dict(target)
        normalized["path"] = resolve_config_path(normalized.get("path"),
                                                 base_dir)
        normalized["mode"] = normalized.get("mode", self.default_load_mode)
        normalized["schema"] = normalized.get("schema", DEFAULT_SCHEMA)
        normalized["create_if_missing"] = bool(
            normalized.get("create_if_missing", False))
        normalized["allow_empty_refresh"] = bool(
            normalized.get("allow_empty_refresh", False))
        if normalized.get("duplicate_keys_policy") is None:
            normalized["duplicate_keys_policy"] = "reject"
        return normalized

    # ---- internals ---------------------------------------------------------- #

    def _connect(self, target: dict):
        """Open the destination file (creation only when permitted)."""
        duckdb = _import_duckdb()
        path = Path(str(target.get("path", "")))
        if not path.is_file() and not bool(target.get("create_if_missing",
                                                     False)):
            raise LoadError(
                f"DuckDB destination file '{path}' does not exist. Set "
                f"'target.create_if_missing: true' to let the pipeline "
                f"create it, or create it yourself first.")
        if not path.is_file():
            # create_if_missing: a nested output directory is created here
            # (the whole path is the pipeline's output - Phase 3.3.1).
            parent = path.parent
            if not parent.is_dir():
                try:
                    parent.mkdir(parents=True, exist_ok=True)
                except OSError as exc:
                    raise LoadError(
                        f"Could not create the parent directory '{parent}' "
                        f"of the DuckDB destination file: {exc}") from exc
        try:
            return duckdb.connect(str(path))
        except Exception as exc:
            raise LoadError(
                f"Could not open the DuckDB destination file '{path}'.\n"
                f"Original error: {sanitize_connection_error(str(exc))}"
            ) from exc

    def _table_exists(self, connection, schema: str, table: str) -> bool:
        """Parameterized information_schema lookup (no identifier SQL)."""
        row = connection.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema = ? AND table_name = ?",
            [schema, table]).fetchone()
        return bool(row and row[0])

    def _table_count(self, connection, schema: str, table: str) -> int:
        row = connection.execute(
            f"SELECT count(*) FROM {_qualified(schema, table)}").fetchone()
        return int(row[0]) if row else 0

    def _destination_columns(self, connection, schema: str,
                             table: str) -> list[str]:
        """Column names of the destination table, in physical order."""
        rows = connection.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position", [schema, table]).fetchall()
        return [str(row[0]) for row in rows]

    @staticmethod
    def _validate_frame_columns(frame: pd.DataFrame,
                                destination_columns: list[str] | None,
                                label: str) -> None:
        """Validate the incoming columns against the destination table.

        Runs BEFORE any record is written or deleted (a refresh calls this
        before its DELETE), so an invalid dataset never destroys data:

        - duplicate DataFrame columns are always an error (they cannot be
          mapped to destination columns unambiguously);
        - against an EXISTING table, columns are matched by name: a missing
          destination column or an unexpected extra column is an error.
        """
        frame_columns = [str(column) for column in frame.columns]
        duplicates = sorted({name for name in frame_columns
                             if frame_columns.count(name) > 1})
        if duplicates:
            raise LoadError(
                f"The incoming data for DuckDB table '{label}' has "
                f"duplicate column name(s): {', '.join(duplicates)}. "
                f"Column names must be unique; nothing was written.")
        if destination_columns is None:   # new table: created from the frame
            return
        missing = [name for name in destination_columns
                   if name not in frame_columns]
        unexpected = [name for name in frame_columns
                      if name not in destination_columns]
        if missing:
            raise LoadError(
                f"The incoming data for DuckDB table '{label}' is missing "
                f"the destination column(s): {', '.join(missing)}. "
                f"Expected columns: {', '.join(destination_columns)}. "
                f"Nothing was written or deleted.")
        if unexpected:
            raise LoadError(
                f"The incoming data for DuckDB table '{label}' has "
                f"column(s) the destination table does not have: "
                f"{', '.join(unexpected)}. Expected columns: "
                f"{', '.join(destination_columns)}. Nothing was written "
                f"or deleted.")

    def _insert_frame(self, connection, schema: str, table: str,
                      frame: pd.DataFrame, create_table: bool) -> None:
        """Insert the frame by NAME-matched columns (never positional order).

        A missing table is created from the DataFrame types; an existing
        table receives an explicit ``INSERT INTO ... (columns) SELECT
        columns`` where the destination column list comes from
        information_schema and the projection selects the registered view
        BY COLUMN NAME - so an incoming DataFrame with the same columns in
        a different order lands in the right destination columns. Missing,
        unexpected or duplicate columns raise a LoadError before anything
        is written; a failure inside the transaction is rolled back by the
        caller.
        """
        label = f"{schema}.{table}"
        if create_table:
            self._validate_frame_columns(frame, None, label)
            view = "_smartetl_frame"
            connection.register(view, frame)
            try:
                connection.execute(
                    f"CREATE TABLE {_qualified(schema, table)} AS "
                    f"SELECT * FROM {view}")
            finally:
                connection.unregister(view)
            return
        destination_columns = self._destination_columns(connection, schema,
                                                        table)
        self._validate_frame_columns(frame, destination_columns, label)
        projection = ", ".join(_quote_column(name)
                               for name in destination_columns)
        view = "_smartetl_frame"
        connection.register(view, frame)
        try:
            connection.execute(
                f"INSERT INTO {_qualified(schema, table)} ({projection}) "
                f"SELECT {projection} FROM {view}")
        finally:
            connection.unregister(view)

    # ---- upsert helpers (Phase 3.4) ------------------------------------------ #

    def _unique_key_sets(self, connection, schema: str,
                         table: str) -> list[frozenset[str]]:
        """Column sets protected by a PRIMARY KEY or UNIQUE constraint."""
        rows = connection.execute(
            "SELECT tc.constraint_name, tc.constraint_type, kcu.column_name "
            "FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu "
            "  ON tc.constraint_name = kcu.constraint_name "
            " AND tc.constraint_schema = kcu.constraint_schema "
            "WHERE tc.table_schema = ? AND tc.table_name = ? "
            "  AND tc.constraint_type IN ('PRIMARY KEY', 'UNIQUE')",
            [schema, table]).fetchall()
        key_sets: dict[str, set[str]] = {}
        for constraint_name, _kind, column_name in rows:
            key_sets.setdefault(str(constraint_name),
                                set()).add(str(column_name))
        return [frozenset(columns) for columns in key_sets.values()]

    def _require_unique_keys(self, connection, schema: str, table: str,
                             key_columns: list[str], label: str) -> None:
        """Refuse an upsert on columns no unique constraint protects.

        DuckDB's ``ON CONFLICT (cols) DO UPDATE`` only fires when a PRIMARY
        KEY or UNIQUE constraint covers exactly the given columns; the
        explicit check turns a driver error into an actionable message.
        """
        wanted = frozenset(str(column) for column in key_columns)
        available = self._unique_key_sets(connection, schema, table)
        for candidate in available:
            if candidate == wanted:
                return
        rendered = (", ".join("(".join(sorted(candidate)) or "(empty)"
                              for candidate in available)) or "none"
        raise LoadError(
            f"Upsert refused for DuckDB table '{label}': the key column(s) "
            f"({', '.join(key_columns)}) do not match any PRIMARY KEY or "
            f"UNIQUE constraint of the table. Constraints found: "
            f"{rendered}. Add a primary key or unique constraint on exactly "
            f"{', '.join(key_columns)} first - Upsert never assumes that "
            f"arbitrary non-unique columns are valid keys. Nothing was "
            f"written.")

    def _upsert_frame(self, connection, schema: str, table: str,
                      frame: pd.DataFrame, key_columns: list[str]) -> None:
        """Native DuckDB upsert of one frame (name-matched columns)."""
        label = f"{schema}.{table}"
        destination_columns = self._destination_columns(connection, schema,
                                                        table)
        self._validate_frame_columns(frame, destination_columns, label)
        projection = ", ".join(_quote_column(name)
                               for name in destination_columns)
        update_columns = [name for name in destination_columns
                          if name not in key_columns]
        set_clause = ", ".join(
            f"{_quote_column(name)} = excluded.{_quote_column(name)}"
            for name in update_columns)
        conflict = ", ".join(_quote_column(name) for name in key_columns)
        view = "_smartetl_upsert_frame"
        connection.register(view, frame)
        try:
            connection.execute(
                f"INSERT INTO {_qualified(schema, table)} ({projection}) "
                f"SELECT {projection} FROM {view} "
                f"ON CONFLICT ({conflict}) DO UPDATE SET {set_clause}")
        finally:
            connection.unregister(view)

    def _count_existing_keys(self, connection, schema: str, table: str,
                             key_columns: list[str],
                             keys: list[tuple]) -> int:
        """How many of the batch's keys already exist (bound parameters)."""
        wanted = [key for key in keys
                  if all(value is not None for value in key)]
        qualified = _qualified(schema, table)
        existing = 0
        single = len(key_columns) == 1
        for start in range(0, len(wanted), _KEY_CHUNK):
            chunk = wanted[start:start + _KEY_CHUNK]
            if single:
                column_sql = _quote_column(key_columns[0])
                placeholders = ", ".join("?" for _ in chunk)
                row = connection.execute(
                    f"SELECT count(*) FROM {qualified} "
                    f"WHERE {column_sql} IN ({placeholders})",
                    [key[0] for key in chunk]).fetchone()
            else:
                clauses = []
                params: list = []
                for key in chunk:
                    ands = []
                    for column, value in zip(key_columns, key):
                        ands.append(f"{_quote_column(column)} = ?")
                        params.append(value)
                    clauses.append("(" + " AND ".join(ands) + ")")
                row = connection.execute(
                    f"SELECT count(*) FROM {qualified} "
                    f"WHERE {' OR '.join(clauses)}", params).fetchone()
            existing += int(row[0]) if row else 0
        return existing

    # ---- the destination contract ------------------------------------------- #

    def load(self, dataframe: pd.DataFrame, target: dict,
             mode: str) -> LoadResult:
        """Append to, refresh or upsert the configured table of the file."""
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")

        if mode == "upsert":
            # Upsert is the batched loader run on ONE frame: the exact same
            # native ON CONFLICT code path, one transaction, rollback on
            # failure.
            return self.load_batches(iter([dataframe]), target, mode)

        schema = str(target.get("schema") or DEFAULT_SCHEMA)
        table = str(target.get("table", ""))
        label = f"{schema}.{table}"

        started = time.perf_counter()
        connection = self._connect(target)
        inserted = 0
        records_removed: int | None = None
        committed: bool | None = None
        details: dict[str, Any] = {}
        try:
            # A missing schema inside the tool-owned file is created
            # automatically (documented; PostgreSQL keeps a stricter rule).
            connection.execute(f"CREATE SCHEMA IF NOT EXISTS {_quote(schema)}")
            table_exists = self._table_exists(connection, schema, table)

            if mode == "refresh" and dataframe.empty and \
                    not bool(target.get("allow_empty_refresh", False)):
                raise LoadError(
                    f"Refresh refused: the transformed dataset is empty and "
                    f"would erase the entire content of table '{label}'. "
                    f"Nothing was deleted. If emptying the table is really "
                    f"intended, set 'target.allow_empty_refresh: true'.")

            if mode == "append" or not table_exists:
                self._insert_frame(connection, schema, table, dataframe,
                                   create_table=not table_exists)
                inserted = len(dataframe)
                details = {"inserted": inserted}
                if mode == "refresh":
                    details.update({"before": 0, "deleted": 0,
                                    "committed": True,
                                    "final_count": inserted})
                committed = True if mode == "refresh" else None
            else:
                # Column validation runs BEFORE the transaction: a refresh
                # with missing, unexpected or duplicate columns is refused
                # while the previous records stay untouched (Phase 3.3.1).
                self._validate_frame_columns(
                    dataframe,
                    self._destination_columns(connection, schema, table),
                    label)
                # Transactional refresh: count, DELETE, INSERT, COMMIT - or
                # a full ROLLBACK leaving the previous content intact.
                connection.execute("BEGIN TRANSACTION")
                try:
                    before = self._table_count(connection, schema, table)
                    connection.execute(
                        f"DELETE FROM {_qualified(schema, table)}")
                    self._insert_frame(connection, schema, table, dataframe,
                                       create_table=False)
                    connection.execute("COMMIT")
                except Exception:
                    connection.execute("ROLLBACK")
                    raise
                inserted = len(dataframe)
                records_removed = int(before)
                committed = True
                details = {"before": int(before), "deleted": int(before),
                           "inserted": inserted, "committed": True,
                           "final_count": inserted}
        except Exception as exc:
            if isinstance(exc, (ConfigError, LoadError)):
                raise
            log.error("Load into DuckDB table '%s' failed: %s", label,
                      sanitize_connection_error(exc))
            raise LoadError(
                f"Could not load data into DuckDB table '{label}'."
                + (" The transaction was rolled back and the previous table "
                   "content is intact." if mode == "refresh" else "")
                + f"\nOriginal error: {sanitize_connection_error(str(exc))}"
            ) from exc
        finally:
            connection.close()

        log.info("Loaded %d record(s) into DuckDB table '%s' [%s mode]",
                 inserted, label, mode)
        return LoadResult(
            destination_type=self.type_name,
            table=table,
            records_written=inserted,
            load_mode=mode,
            records_removed=records_removed,
            committed=committed,
            duration_s=time.perf_counter() - started,
            details=details,
        )

    def load_batches(self, batches: Iterable[pd.DataFrame], target: dict,
                     mode: str) -> LoadResult:
        """Consume batches inside ONE transaction (append/refresh/upsert).

        The connection stays inside one native DuckDB transaction: a refresh
        deletes once and then inserts batch by batch; append inserts batch
        by batch; an upsert runs the native ``ON CONFLICT`` statement per
        batch. The commit happens only after the LAST batch - any failure
        rolls the WHOLE operation back, so the previous content stays
        intact. Only the current batch is held in memory. The FIRST batch is
        validated BEFORE a refresh deletes anything (same guarantee as the
        single-frame refresh, Phase 3.3.1).
        """
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")

        schema = str(target.get("schema") or DEFAULT_SCHEMA)
        table = str(target.get("table", ""))
        label = f"{schema}.{table}"
        key_columns = None
        policy = str(target.get("duplicate_keys_policy", "reject"))
        if mode == "upsert":
            from connectors.upsert import normalize_key_columns
            key_columns = normalize_key_columns(target.get("key_columns"))
        allow_empty_refresh = bool(target.get("allow_empty_refresh", False))

        started = time.perf_counter()
        connection = self._connect(target)
        written = inserted = updated = 0
        records_removed: int | None = None
        details: dict[str, Any] = {}
        try:
            # A missing schema inside the tool-owned file is created
            # automatically (documented; PostgreSQL keeps a stricter rule).
            connection.execute(f"CREATE SCHEMA IF NOT EXISTS {_quote(schema)}")
            table_exists = self._table_exists(connection, schema, table)
            if mode == "upsert" and not table_exists:
                raise LoadError(
                    f"Upsert refused: DuckDB table '{label}' does not "
                    f"exist. Upsert never creates a table - create it first "
                    f"(with the primary key / unique constraint on the key "
                    f"column(s)). Nothing was written.")
            if mode == "upsert" and table_exists:
                self._require_unique_keys(connection, schema, table,
                                          key_columns, label)

            # FIRST batch: consumed and validated BEFORE any DELETE (the
            # refresh guarantee of Phase 3.3.1, kept for batch mode).
            stream = iter(batches)
            first_frame = next(stream, None)
            if first_frame is None:
                if mode == "refresh" and not allow_empty_refresh:
                    raise LoadError(
                        f"Refresh refused: the transformed dataset is empty "
                        f"and would erase the entire content of table "
                        f"'{label}'. Nothing was deleted. If emptying the "
                        f"table is really intended, set "
                        f"'target.allow_empty_refresh: true'.")
            else:
                destination_columns = self._destination_columns(
                    connection, schema, table) if table_exists else None
                self._validate_frame_columns(first_frame, destination_columns,
                                             label)

            connection.execute("BEGIN TRANSACTION")
            try:
                before = None
                if mode == "refresh" and table_exists:
                    before = self._table_count(connection, schema, table)
                    connection.execute(
                        f"DELETE FROM {_qualified(schema, table)}")
                    records_removed = int(before)
                batches_iter = (chain([first_frame], stream)
                                if first_frame is not None else ())
                for batch in batches_iter:
                    if table_exists:
                        destination_columns = self._destination_columns(
                            connection, schema, table)
                        self._validate_frame_columns(
                            batch, destination_columns, label)
                    if batch.empty:
                        continue
                    if mode == "upsert":
                        batch = dedupe_by_policy(batch, key_columns, policy,
                                                 label)
                        keys = frame_key_tuples(batch, key_columns)
                        existing = self._count_existing_keys(
                            connection, schema, table, key_columns, keys)
                        self._upsert_frame(connection, schema, table, batch,
                                           key_columns)
                        inserted += len(batch) - existing
                        updated += existing
                    elif table_exists:
                        self._insert_frame(connection, schema, table, batch,
                                           create_table=False)
                    else:
                        self._insert_frame(connection, schema, table, batch,
                                           create_table=True)
                        table_exists = True
                    written += len(batch)
                if mode == "refresh" and written == 0 and \
                        not allow_empty_refresh:
                    raise LoadError(
                        f"Refresh refused: the transformed dataset is empty "
                        f"and would erase the entire content of table "
                        f"'{label}'. Nothing was deleted. If emptying the "
                        f"table is really intended, set "
                        f"'target.allow_empty_refresh: true'.")
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            details = {"committed": True}
            if mode == "refresh":
                details.update({"before": int(before or 0),
                                "deleted": int(before or 0),
                                "inserted": written,
                                "final_count": written})
            if mode == "upsert":
                details.update({"inserted": inserted, "updated": updated})
        except Exception as exc:
            if isinstance(exc, (ConfigError, LoadError)):
                raise
            log.error("Batched load into DuckDB table '%s' failed and was "
                      "rolled back: %s", label, sanitize_connection_error(exc))
            raise LoadError(
                f"Could not load data into DuckDB table '{label}'. The "
                f"transaction was rolled back and the previous table "
                f"content is intact.\n"
                f"Original error: {sanitize_connection_error(str(exc))}"
            ) from exc
        finally:
            connection.close()

        log.info("Batched load of %d record(s) into DuckDB table '%s' "
                 "[%s mode] committed", written, label, mode)
        return LoadResult(
            destination_type=self.type_name,
            table=table,
            records_written=written,
            load_mode=mode,
            records_removed=records_removed if mode == "refresh" else None,
            committed=True,
            duration_s=time.perf_counter() - started,
            details=details,
            records_inserted=(inserted if mode == "upsert" else None),
            records_updated=(updated if mode == "upsert" else None),
        )

    def describe_target(self, target: dict) -> dict:
        """Generic identity of the output: file plus schema and table."""
        return {"type": self.type_name,
                "display_name": self.display_name,
                "kind": "database",
                "schema": str(target.get("schema") or DEFAULT_SCHEMA),
                "table": str(target.get("table", "")),
                "file": str(target.get("path", ""))}

    def test_connection(self, target: dict) -> dict:
        """Availability of the database file - never creates or writes.

        A missing file with ``create_if_missing`` is reported as available
        only when its parent directory can reasonably be created (read-only
        check, Phase 3.3.1); the check itself never creates anything. An
        existing file gets one read-only round-trip.
        """
        duckdb = _import_duckdb()
        path = Path(str(target.get("path", "")))
        if not path.is_file():
            if bool(target.get("create_if_missing", False)):
                problem = parent_chain_problem(path)
                if problem:
                    return {"available": False, "error":
                            f"The DuckDB destination file cannot be created: "
                            f"{problem}."}
                return {"available": True, "error": None,
                        "detail": "file does not exist yet - it will be "
                                  "created by the first load"}
            return {"available": False, "error":
                    f"DuckDB destination file does not exist: {path}"}
        connection = None
        try:
            connection = duckdb.connect(str(path), read_only=True)
            connection.execute("SELECT 1").fetchone()
            return {"available": True, "error": None}
        except Exception as exc:
            return {"available": False,
                    "error": sanitize_connection_error(str(exc))}
        finally:
            if connection is not None:
                connection.close()

    def inspect_destination(self, target: dict) -> dict:
        """Read-only metadata of the destination file (never raises)."""
        duckdb = _import_duckdb()
        path = Path(str(target.get("path", "")))
        schema = str(target.get("schema") or DEFAULT_SCHEMA)
        table = str(target.get("table", ""))
        result: dict = {"type": self.type_name, "file": str(path),
                        "exists": path.is_file(), "schema": schema,
                        "table": table,
                        "create_if_missing": bool(
                            target.get("create_if_missing", False))}
        if not path.is_file():
            result.update({"available": bool(
                target.get("create_if_missing", False)),
                "error": None if result["available"] else
                "The destination file does not exist yet.",
                "size_bytes": None, "schemas": [], "tables": [],
                "table_details": None})
            return result
        connection = None
        try:
            connection = duckdb.connect(str(path), read_only=True)
            # information_schema.schemata lists one row per catalog x schema
            # (main can appear several times) - dedupe, keep discovery order.
            schemas: list[str] = []
            for row in connection.execute(
                    "SELECT schema_name FROM information_schema.schemata"
            ).fetchall():
                name = row[0]
                if name in _SYSTEM_SCHEMAS or name in schemas:
                    continue
                schemas.append(name)
            tables = [
                row[0] for row in connection.execute(
                    "SELECT table_name FROM information_schema.tables "
                    "WHERE table_schema = ? ORDER BY table_name",
                    [schema]).fetchall()
            ]
            columns = [
                {"name": row[0], "type": row[1], "nullable": row[2] == "YES"}
                for row in connection.execute(
                    "SELECT column_name, data_type, is_nullable "
                    "FROM information_schema.columns "
                    "WHERE table_schema = ? AND table_name = ? "
                    "ORDER BY ordinal_position",
                    [schema, table]).fetchall()
            ]
            table_exists = bool(columns) or self._table_exists(connection,
                                                               schema, table)
            record_count = (self._table_count(connection, schema, table)
                            if table_exists else None)
            result.update({"available": True, "error": None,
                           "size_bytes": path.stat().st_size,
                           "schemas": sorted(schemas), "tables": tables,
                           "table_details": {
                               "columns": columns,
                               "record_count": record_count,
                               "found": table_exists,
                               "error": None,
                           } if table_exists else None})
            if not table_exists:
                result["table_error"] = (
                    f"Table '{table}' does not exist in this destination "
                    f"file yet - it is created by the first load.")
        except Exception as exc:
            result.update({"available": False,
                           "error": sanitize_connection_error(str(exc)),
                           "size_bytes": None, "schemas": [], "tables": [],
                           "table_details": None})
        finally:
            if connection is not None:
                connection.close()
        return result

    def preview_destination(self, target: dict,
                            limit: int = 10) -> pd.DataFrame | None:
        """Read back at most ``limit`` records of the destination table.

        The limit is pushed into DuckDB (``LIMIT n``). Returns ``None`` when
        the file or the table does not exist yet, so the engine falls back
        to the transformed dataset with a clear label.
        """
        duckdb = _import_duckdb()
        path = Path(str(target.get("path", "")))
        if not path.is_file():
            return None
        schema = str(target.get("schema") or DEFAULT_SCHEMA)
        table = str(target.get("table", ""))
        connection = None
        try:
            connection = duckdb.connect(str(path), read_only=True)
            if not self._table_exists(connection, schema, table):
                return None
            return connection.execute(
                f"SELECT * FROM {_qualified(schema, table)} "
                f"LIMIT {int(limit)}").df()
        except Exception as exc:
            raise LoadError(
                f"Could not read a preview from DuckDB table "
                f"'{schema}.{table}'.\n"
                f"Original error: {sanitize_connection_error(str(exc))}"
            ) from exc
        finally:
            if connection is not None:
                connection.close()
