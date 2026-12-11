"""Shared implementation for file-based SQL destinations (Phase 3.3).

SQLite and DuckDB are both single-file analytical databases that SmartETL
owns as OUTPUTS (unlike the protected PostgreSQL server): the pipeline
creates their files, their tables and their schemas when permitted, and
replaces table content for a refresh. This module implements that common
behaviour ONCE on top of SQLAlchemy, so the two connectors in
``sqlite_target.py`` and ``duckdb_target.py`` only declare what differs
(URL scheme, file extensions, schema support).

Safety model (tested):

- a missing database file is only created when ``create_if_missing: true``
  is explicitly configured - the connectors never create a file silently
  (and ``test_connection`` never creates anything at all); when the file
  may be created, its missing parent directories are created too
  (Phase 3.3.1), and a load into an inaccessible location reports a clear
  error;
- a missing table is created from the DataFrame types (this is the point of
  an owned output file); an EXISTING table is never dropped, recreated or
  altered - a refresh only replaces its content (count, DELETE, INSERT)
  inside ONE transaction with a full rollback on failure, so primary keys,
  indexes and constraints survive every refresh;
- a missing schema (DuckDB) is created automatically - unlike a PostgreSQL
  server, a DuckDB file is a tool-owned output, and this is documented;
- identifiers (table, schema) are plain identifiers validated at
  configuration time and resolved through SQLAlchemy reflection, never
  built by string interpolation;
- engines are created per call and always disposed.

A destination file must never overwrite the file of any configured source
(CSV, JSON, Excel, Parquet, SQLite): ``etl.validate_config`` rejects every
such combination explicitly before anything runs.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from pathlib import Path

import pandas as pd
from sqlalchemy import (MetaData, Table, create_engine, delete as sa_delete,
                        func, insert as sa_insert, inspect,
                        select as sa_select, text)
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import (ConfigError, DestinationConnector, LoadError,
                             LoadResult, DUPLICATE_KEY_POLICIES,
                             parent_chain_problem)
from connectors.base import resolve_config_path
from connectors.database import (describe_database_table,
                                 is_plain_identifier, native_rows,
                                 preview_table, sanitize_connection_error,
                                 validate_stream_columns)
from connectors.upsert import (count_existing_keys, dedupe_by_policy,
                               frame_key_tuples, normalize_key_columns,
                               require_unique_keys)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")


class SqlTableDestination(DestinationConnector):
    """Common contract implementation for SQLite and DuckDB outputs.

    Subclasses declare what differs (``url_prefix``, ``file_suffixes``,
    ``supports_schemas``, ``default_schema``, ``creates_schemas``) and the
    loading, inspection, preview and connection-testing behaviour comes from
    here. Not registered itself - only its concrete subclasses are.
    """

    # ---- what the subclasses declare -------------------------------------- #
    url_prefix: str = ""                    # e.g. "sqlite:///"
    file_suffixes: tuple[str, ...] = ()     # e.g. (".db", ".sqlite", ".sqlite3")
    supports_schemas: bool = False
    default_schema: str | None = None
    # True when a missing schema inside the tool-owned file may be created
    # (DuckDB). PostgreSQL keeps its own, stricter rule in postgres_target.py.
    creates_schemas: bool = False

    type_name = ""
    display_name = ""
    description = ""
    required_options = frozenset({"path", "table"})
    # 'key_columns' / 'duplicate_keys_policy' (Phase 3.4): Upsert settings.
    optional_options = frozenset({"mode", "create_if_missing",
                                  "allow_empty_refresh", "column_mapping",
                                  "key_columns", "duplicate_keys_policy"})
    supported_load_modes = frozenset({"append", "refresh", "upsert"})
    default_load_mode = "append"
    supports_batch_loading = True

    # ---- configuration ------------------------------------------------------ #

    def _options(self) -> frozenset[str]:
        """Optional options of the concrete connector (schema when supported)."""
        if self.supports_schemas:
            return self.optional_options | {"schema"}
        return self.optional_options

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

        if self.supports_schemas:
            schema = target.get("schema")
            if schema is not None and not is_plain_identifier(schema):
                errors.append(
                    f"'target.schema' must be a plain identifier, got "
                    f"{schema!r}.")

        create_if_missing = target.get("create_if_missing", False)
        if not isinstance(create_if_missing, bool):
            errors.append("'target.create_if_missing' must be a boolean.")

        allow_empty_refresh = target.get("allow_empty_refresh", False)
        if not isinstance(allow_empty_refresh, bool):
            errors.append("'target.allow_empty_refresh' must be a boolean.")

        mapping = target.get("column_mapping")
        if mapping is not None and not isinstance(mapping, dict):
            errors.append("'target.column_mapping' must be a mapping of "
                          "column names.")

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
                "the destination column(s) that identify a record (they "
                "must match a primary key or unique constraint).")

        policy = target.get("duplicate_keys_policy")
        if policy is not None and policy not in DUPLICATE_KEY_POLICIES:
            errors.append(
                f"'target.duplicate_keys_policy' must be one of "
                f"{', '.join(sorted(DUPLICATE_KEY_POLICIES))} (how duplicate "
                f"keys INSIDE the upsert data are handled), got {policy!r}.")

        suffix = Path(str(target.get("path", ""))).suffix.lower()
        if suffix and suffix not in self.file_suffixes:
            errors.append(
                f"'target.path': {self.display_name} file extension "
                f"{suffix!r}. Supported: {', '.join(self.file_suffixes)}.")
        return errors

    def normalize_config(self, target, base_dir=None, expand=None):
        """Resolve the file path against the config directory; fill defaults."""
        normalized = dict(target)
        normalized["path"] = resolve_config_path(normalized.get("path"),
                                                 base_dir)
        normalized["mode"] = normalized.get("mode", self.default_load_mode)
        normalized["create_if_missing"] = bool(
            normalized.get("create_if_missing", False))
        normalized["allow_empty_refresh"] = bool(
            normalized.get("allow_empty_refresh", False))
        if normalized.get("duplicate_keys_policy") is None:
            normalized["duplicate_keys_policy"] = "reject"
        if self.supports_schemas:
            normalized["schema"] = normalized.get("schema",
                                                  self.default_schema)
        return normalized

    # ---- internals ---------------------------------------------------------- #

    def _check_file_target(self, target: dict) -> Path:
        """Resolved path + create permission check for one load call."""
        path = Path(str(target.get("path", "")))
        if path.is_file():
            return path
        if not bool(target.get("create_if_missing")):
            raise LoadError(
                f"{self.display_name} destination file '{path}' does not "
                f"exist. Set 'target.create_if_missing: true' to let the "
                f"pipeline create it, or create it yourself first.")
        # create_if_missing: nested parent directories are created as part
        # of the permitted file creation (Phase 3.3.1). Without the flag, a
        # missing directory is never created as a side effect.
        parent = path.parent
        if not parent.is_dir():
            try:
                parent.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise LoadError(
                    f"Could not create the parent directory '{parent}' of "
                    f"the {self.display_name} destination file: {exc}"
                ) from exc
        return path

    def _engine(self, path: Path):
        """SQLAlchemy engine for the (already permitted) destination file."""
        absolute = path.resolve()
        return create_engine(f"{self.url_prefix}{absolute}")

    def _ensure_schema(self, engine, schema: str | None) -> None:
        """Create a missing schema when the connector owns the file."""
        if not schema:
            return
        inspector = inspect(engine)
        if schema in inspector.get_schema_names():
            return
        if not self.creates_schemas:
            raise LoadError(
                f"{self.display_name} schema '{schema}' does not exist in "
                f"this database file.")
        if not is_plain_identifier(schema):
            raise LoadError(
                f"{self.display_name} schema name {schema!r} is not a plain "
                f"identifier.")
        with engine.begin() as connection:
            connection.execute(text(f'CREATE SCHEMA "{schema}"'))
        log.info("Created %s schema '%s'", self.display_name, schema)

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
            # ON CONFLICT code path, one transaction, rollback on failure.
            return self.load_batches(iter([dataframe]), target, mode)

        path = self._check_file_target(target)
        table = str(target["table"])
        schema = target.get("schema") if self.supports_schemas else None
        label = (f"{schema}.{table}" if schema else table)

        mapping = target.get("column_mapping")
        if mapping:
            unknown = [str(col) for col in mapping
                       if col not in dataframe.columns]
            if unknown:
                raise LoadError(
                    f"'target.column_mapping' refers to unknown column(s): "
                    f"{', '.join(unknown)}.")
            dataframe = dataframe.rename(columns=mapping)

        started = time.perf_counter()
        engine = None
        try:
            engine = self._engine(path)
            self._ensure_schema(engine, schema)
            inspector = inspect(engine)
            table_exists = inspector.has_table(table, schema=schema)

            if mode == "refresh" and dataframe.empty and \
                    not bool(target.get("allow_empty_refresh", False)):
                raise LoadError(
                    f"Refresh refused: the transformed dataset is empty and "
                    f"would erase the entire content of table '{label}'. "
                    f"Nothing was deleted. If emptying the table is really "
                    f"intended, set 'target.allow_empty_refresh: true'.")

            if mode == "append" or not table_exists:
                # pandas creates the missing table from the DataFrame types
                # (an owned output file is allowed to grow a new table); an
                # existing table only receives new rows, never alterations.
                dataframe.to_sql(table, engine, schema=schema,
                                 if_exists="append", index=False)
                details: dict = {"inserted": len(dataframe)}
                if mode == "refresh":
                    details.update({"before": 0, "deleted": 0,
                                    "committed": True,
                                    "final_count": len(dataframe)})
                committed = True if mode == "refresh" else None
                records_removed = 0 if mode == "refresh" else None
                written = len(dataframe)
            else:
                # Transactional refresh: count, DELETE, INSERT, commit - or
                # a full rollback leaving the previous content intact. The
                # table object comes from SQLAlchemy reflection.
                metadata = MetaData()
                target_table = Table(table, metadata, schema=schema,
                                     autoload_with=engine)
                rows = native_rows(dataframe)
                with engine.begin() as connection:
                    before = connection.execute(
                        sa_select(func.count()).select_from(target_table)
                    ).scalar() or 0
                    connection.execute(sa_delete(target_table))
                    if rows:
                        connection.execute(sa_insert(target_table), rows)
                details = {"before": int(before), "deleted": int(before),
                           "inserted": len(rows), "committed": True,
                           "final_count": len(rows)}
                committed = True
                records_removed = int(before)
                written = len(rows)

        except SQLAlchemyError as exc:
            if mode == "refresh":
                log.error("Refresh of %s table '%s' failed and was rolled "
                          "back: %s", self.display_name, label,
                          sanitize_connection_error(str(exc)))
                raise LoadError(
                    f"Refresh of {self.display_name} table '{label}' failed: "
                    f"the transaction was rolled back and the previous table "
                    f"content is intact.\n"
                    f"Original error: {sanitize_connection_error(str(exc))}"
                ) from exc
            raise LoadError(
                f"Could not load data into {self.display_name} table "
                f"'{label}'.\n"
                f"Original error: {sanitize_connection_error(str(exc))}"
            ) from exc
        finally:
            if engine is not None:
                engine.dispose()

        log.info("Loaded %d record(s) into %s table '%s' [%s mode]",
                 written, self.display_name, label, mode)
        return LoadResult(
            destination_type=self.type_name,
            table=table,
            records_written=written,
            load_mode=mode,
            records_removed=records_removed,
            committed=committed,
            duration_s=time.perf_counter() - started,
            details=details,
        )

    def load_batches(self, batches: Iterable[pd.DataFrame], target: dict,
                     mode: str) -> LoadResult:
        """Consume batches inside ONE transaction (append/refresh/upsert).

        The connection stays inside a single transaction: a refresh deletes
        once and then inserts batch by batch; append inserts batch by batch;
        an upsert runs the SQLite ``ON CONFLICT`` statement per batch. The
        commit happens only after the LAST batch - any failure rolls the
        WHOLE operation back, so the previous file content stays intact.
        Only the current batch is held in memory.
        """
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")

        path = self._check_file_target(target)
        table = str(target["table"])
        schema = target.get("schema") if self.supports_schemas else None
        label = (f"{schema}.{table}" if schema else table)
        key_columns = (normalize_key_columns(target.get("key_columns"))
                       if mode == "upsert" else None)
        policy = str(target.get("duplicate_keys_policy", "reject"))
        allow_empty_refresh = bool(target.get("allow_empty_refresh", False))
        started = time.perf_counter()

        engine = None
        try:
            engine = self._engine(path)
            self._ensure_schema(engine, schema)
            inspector = inspect(engine)
            table_existed = inspector.has_table(table, schema=schema)
            target_table = None
            destination_columns: list[str] | None = None
            if table_existed:
                metadata = MetaData()
                target_table = Table(table, metadata, schema=schema,
                                     autoload_with=engine)
                destination_columns = [str(column.name)
                                       for column in target_table.columns]
            elif mode == "upsert":
                raise LoadError(
                    f"Upsert refused: {self.display_name} table '{label}' "
                    f"does not exist. Upsert never creates a table - create "
                    f"it first (with the primary key / unique constraint on "
                    f"the key column(s)). Nothing was written.")

            connection = engine.connect()
            transaction = connection.begin()
            try:
                if mode == "upsert":
                    require_unique_keys(target_table, connection,
                                        key_columns,
                                        f"{self.display_name} table "
                                        f"'{label}'")
                before = deleted = None
                if mode == "refresh" and table_existed:
                    before = int(connection.execute(
                        sa_select(func.count()).select_from(target_table)
                    ).scalar() or 0)
                    connection.execute(sa_delete(target_table))
                    deleted = before
                written = inserted = updated = 0
                for batch in batches:
                    frame = batch
                    mapping = target.get("column_mapping")
                    if mapping:
                        unknown = [str(col) for col in mapping
                                   if col not in frame.columns]
                        if unknown:
                            raise LoadError(
                                f"'target.column_mapping' refers to unknown "
                                f"column(s): {', '.join(unknown)}.")
                        frame = frame.rename(columns=mapping)
                    if destination_columns is not None:
                        frame_columns = validate_stream_columns(
                            frame, destination_columns, label)
                    else:
                        frame_columns = [str(column)
                                         for column in frame.columns]
                    if frame.empty:
                        continue
                    if target_table is None:
                        # The first batch of a NEW table: pandas creates the
                        # table from the batch types (owned output file) and
                        # ALREADY inserts this batch - nothing else to write.
                        frame.to_sql(table, connection, schema=schema,
                                     if_exists="append", index=False)
                        target_table = Table(table, MetaData(), schema=schema,
                                             autoload_with=connection)
                        destination_columns = [str(column.name)
                                               for column in
                                               target_table.columns]
                        written += len(frame)
                        continue
                    if mode == "upsert":
                        frame = dedupe_by_policy(frame, key_columns, policy,
                                                 label)
                        keys = frame_key_tuples(frame, key_columns)
                        existing = count_existing_keys(connection,
                                                       target_table,
                                                       key_columns, keys)
                        insert_stmt = sqlite_insert(target_table)
                        update_columns = [column for column in frame_columns
                                          if column not in key_columns]
                        statement = insert_stmt.on_conflict_do_update(
                            index_elements=list(key_columns),
                            set_={column: insert_stmt.excluded[column]
                                  for column in update_columns})
                        connection.execute(statement, native_rows(frame))
                        inserted += len(frame) - existing
                        updated += existing
                    else:
                        rows = native_rows(frame)
                        if rows:
                            connection.execute(sa_insert(target_table), rows)
                    written += len(frame)
                if mode == "refresh" and written == 0 and \
                        not allow_empty_refresh:
                    raise LoadError(
                        f"Refresh refused: the transformed dataset is empty "
                        f"and would erase the entire content of table "
                        f"'{label}'. Nothing was deleted. If emptying the "
                        f"table is really intended, set "
                        f"'target.allow_empty_refresh: true'.")
                transaction.commit()         # everything or nothing
            except BaseException:
                transaction.rollback()       # previous content stays intact
                raise
            finally:
                connection.close()

        except SQLAlchemyError as exc:
            if mode == "refresh":
                log.error("Refresh of %s table '%s' failed and was rolled "
                          "back: %s", self.display_name, label,
                          sanitize_connection_error(str(exc)))
                raise LoadError(
                    f"Refresh of {self.display_name} table '{label}' failed: "
                    f"the transaction was rolled back and the previous table "
                    f"content is intact.\n"
                    f"Original error: {sanitize_connection_error(str(exc))}"
                ) from exc
            raise LoadError(
                f"Could not load data into {self.display_name} table "
                f"'{label}'. The transaction was rolled back and the "
                f"previous table content is intact.\n"
                f"Original error: {sanitize_connection_error(str(exc))}"
            ) from exc
        finally:
            if engine is not None:
                engine.dispose()

        log.info("Batched load of %d record(s) into %s table '%s' "
                 "[%s mode] committed", written, self.display_name, label,
                 mode)
        details: dict = {"committed": True}
        if mode == "refresh":
            details.update({"before": before, "deleted": deleted,
                            "inserted": written,
                            "final_count": written})
        if mode == "upsert":
            details.update({"inserted": inserted, "updated": updated})
        return LoadResult(
            destination_type=self.type_name,
            table=table,
            records_written=written,
            load_mode=mode,
            records_removed=deleted if mode == "refresh" else None,
            committed=True,
            duration_s=time.perf_counter() - started,
            details=details,
            records_inserted=(inserted if mode == "upsert" else None),
            records_updated=(updated if mode == "upsert" else None),
        )

    def describe_target(self, target: dict) -> dict:
        """Generic identity of the output: file plus schema and table."""
        schema = (str(target.get("schema")) if self.supports_schemas
                  and target.get("schema") else None)
        return {"type": self.type_name,
                "display_name": self.display_name,
                "kind": "database",
                "schema": schema,
                "table": str(target.get("table", "")),
                "file": str(target.get("path", ""))}

    def test_connection(self, target: dict) -> dict:
        """Availability of the database file - never creates or writes.

        A missing file with ``create_if_missing`` is reported as available
        only when its parent directory can reasonably be created (read-only
        check, Phase 3.3.1); the check itself never creates anything. An
        existing file gets one read-only round-trip.
        """
        path = Path(str(target.get("path", "")))
        if not path.is_file():
            if bool(target.get("create_if_missing", False)):
                problem = parent_chain_problem(path)
                if problem:
                    return {"available": False, "error":
                            f"The {self.display_name} destination file "
                            f"cannot be created: {problem}."}
                return {"available": True, "error": None,
                        "detail": "file does not exist yet - it will be "
                                  "created by the first load"}
            return {"available": False, "error":
                    f"{self.display_name} destination file does not exist: "
                    f"{path}"}
        engine = None
        try:
            engine = self._engine(path)
            from sqlalchemy import text as sa_text
            with engine.connect() as connection:
                connection.execute(sa_text("SELECT 1"))
            return {"available": True, "error": None}
        except SQLAlchemyError as exc:
            return {"available": False,
                    "error": sanitize_connection_error(str(exc))}
        finally:
            if engine is not None:
                engine.dispose()

    def inspect_destination(self, target: dict) -> dict:
        """Read-only metadata of the destination file (never raises)."""
        path = Path(str(target.get("path", "")))
        schema = (str(target.get("schema")) if self.supports_schemas
                  and target.get("schema") else None)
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
        engine = None
        try:
            engine = self._engine(path)
            inspector = inspect(engine)
            schemas = sorted(s for s in inspector.get_schema_names())
            tables = sorted(inspector.get_table_names(schema=schema))
            size_bytes = path.stat().st_size
            details = describe_database_table(
                f"{self.url_prefix}{path.resolve()}", table, schema=schema)
            result.update({"available": True, "error": None,
                           "size_bytes": size_bytes, "schemas": schemas,
                           "tables": tables,
                           "table_details": details if details["found"]
                           else None})
            if not details["found"]:
                result["table_error"] = (
                    f"Table '{table}' does not exist in this destination "
                    f"file yet - it is created by the first load.")
        except SQLAlchemyError as exc:
            result.update({"available": False,
                           "error": sanitize_connection_error(str(exc)),
                           "size_bytes": None, "schemas": [], "tables": [],
                           "table_details": None})
        finally:
            if engine is not None:
                engine.dispose()
        return result

    def preview_destination(self, target: dict,
                            limit: int = 10) -> pd.DataFrame | None:
        """Read back a few records of the destination table (read-only).

        Returns ``None`` when the file or the table does not exist yet, so
        the engine falls back to the transformed dataset with a clear label.
        """
        path = Path(str(target.get("path", "")))
        if not path.is_file():
            return None
        schema = (str(target.get("schema")) if self.supports_schemas
                  and target.get("schema") else None)
        engine = self._engine(path)
        try:
            inspector = inspect(engine)
            if not inspector.has_table(str(target.get("table", "")),
                                       schema=schema):
                return None
        finally:
            engine.dispose()
        return preview_table(f"{self.url_prefix}{path.resolve()}",
                             str(target.get("table", "")), limit=limit,
                             schema=schema)
