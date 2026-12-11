"""PostgreSQL destination connector (Phase 3.1, schemas since Phase 3.3).

The loading code is the working Phase 1 / Phase 1.6 implementation, moved
unchanged from ``etl.py``:

- ``load_postgres``        -> append: insert rows, never delete anything.
- ``load_postgres_refresh``-> replace the table content inside ONE transaction
  (count, delete, insert, commit - or a full rollback leaving the previous
  content intact), with protection against empty datasets, no table
  recreation and reflection-based identifier handling.

Phase 3.3: every load targets the configurable ``schema`` (default
``public``, so existing configurations keep their meaning). The schema is
reflected through SQLAlchemy like the table; schemas are never created
implicitly - only when ``create_schema: true`` is explicitly configured.
The destination table itself must always already exist: refresh only replaces
its content (DELETE + INSERT inside one transaction), it never drops,
recreates or alters the table, so primary keys, indexes and constraints are
preserved.

The connector only wraps these functions in the common destination contract
and declares - explicitly - that it supports the 'append' and 'refresh'
loading modes. No other destination claims Refresh support until its own
implementation and tests establish that capability.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from itertools import chain
from typing import Any

import pandas as pd
from sqlalchemy import (MetaData, Table, create_engine, delete as sa_delete,
                        func, insert as sa_insert, inspect,
                        select as sa_select, text)
# The PostgreSQL-dialect insert carries ``on_conflict_do_update``; the generic
# ``sqlalchemy.insert`` object does not expose it (SQLAlchemy 2.x).
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import (ConfigError, DestinationConnector, LoadError,
                             LoadResult, DEFAULT_LOAD_MODE,
                             DUPLICATE_KEY_POLICIES)
from connectors.database import (check_database_connection,
                                 describe_database_table,
                                 inspect_database_schemas,
                                 inspect_database_tables,
                                 is_plain_identifier, native_rows,
                                 preview_table, sanitize_connection_error,
                                 validate_stream_columns)
from connectors.upsert import (count_existing_keys, dedupe_by_policy,
                               frame_key_tuples, normalize_key_columns,
                               require_unique_keys)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")


def _rename_for_target(frame: pd.DataFrame,
                       column_mapping: dict[str, str] | None) -> pd.DataFrame:
    """Apply the target column mapping, rejecting unknown source columns."""
    result = frame
    if column_mapping:
        unknown = [str(col) for col in column_mapping if col not in result.columns]
        if unknown:
            raise LoadError(
                f"'target.column_mapping' refers to unknown column(s): "
                f"{', '.join(unknown)}. Available columns: "
                f"{', '.join(str(col) for col in result.columns)}"
            )
        result = result.rename(columns=column_mapping)
    return result


DEFAULT_SCHEMA = "public"


def qualified_name(table: str, schema: str | None) -> str:
    """schema.table label used in every message (or the plain table name)."""
    return f"{schema}.{table}" if schema else str(table)


def _ensure_schema(engine, schema: str | None, create: bool) -> None:
    """Fail on a missing schema; only create it when explicitly configured.

    Schemas are never created implicitly (Phase 3.3 requirement): when the
    configured schema does not exist and ``create_schema`` was not set, the
    load stops with a clear error. When creation IS configured, the schema
    is created with a quoted, regex-validated plain identifier.
    """
    if not schema or schema == DEFAULT_SCHEMA:
        return
    inspector = inspect(engine)
    if schema in inspector.get_schema_names():
        return
    if not create:
        raise LoadError(
            f"PostgreSQL schema '{schema}' does not exist. Create it first, "
            f"or set 'target.create_schema: true' to allow the pipeline to "
            f"create it explicitly. Nothing was written.")
    if not is_plain_identifier(schema):
        raise LoadError(
            f"PostgreSQL schema name {schema!r} is not a plain identifier.")
    with engine.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    log.info("Created PostgreSQL schema '%s' (target.create_schema: true)",
             schema)


def load_postgres(frame: pd.DataFrame, dsn: str, table: str,
                  column_mapping: dict[str, str] | None = None,
                  schema: str | None = None,
                  create_schema: bool = False) -> int:
    """Append the DataFrame to an existing PostgreSQL table.

    ``column_mapping`` (e.g. {"id": "client_id"}) renames the DataFrame columns
    to the target column names before the insert. ``schema`` selects the
    target schema when given; the default ``public`` behaves exactly like the
    historical unqualified access (the connection's default schema). Returns
    the number of rows submitted. This is the original university TP
    behaviour, kept unchanged: rows are inserted, existing data is never
    deleted.
    """
    if schema == DEFAULT_SCHEMA:
        schema = None          # 'public' == the historical default access
    result = _rename_for_target(frame, column_mapping)

    engine = None
    try:
        engine = create_engine(dsn)
        _ensure_schema(engine, schema, create_schema)
        # The table must already exist with the schema of the assignment:
        # refusing to create it silently protects the target database.
        if not inspect(engine).has_table(table, schema=schema):
            raise LoadError(
                f"PostgreSQL table '{qualified_name(table, schema)}' does "
                f"not exist. Create it first (see the 'Database preparation' "
                f"section of the README)."
            )

        result.to_sql(table, engine, schema=schema, if_exists="append",
                      index=False)
    except SQLAlchemyError as exc:
        raise LoadError(
            f"Could not load data into PostgreSQL table "
            f"'{qualified_name(table, schema)}'.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()

    return len(result)


def _native_rows(frame: pd.DataFrame) -> list[dict]:
    """DataFrame -> plain Python row dicts (moved to connectors.database)."""
    return native_rows(frame)


def _upsert_statement(target_table: Table, key_columns: list[str],
                      frame_columns: list[str]):
    """PostgreSQL ``INSERT ... ON CONFLICT (keys) DO UPDATE`` statement.

    The update assigns the new values of the incoming columns (``excluded``);
    destination columns the data does not carry keep their value on update
    and receive their default on insert. The key columns are never part of
    the update set.
    """
    insert_stmt = pg_insert(target_table)
    update_columns = [column for column in frame_columns
                      if column not in key_columns]
    return insert_stmt.on_conflict_do_update(
        index_elements=list(key_columns),
        set_={column: insert_stmt.excluded[column]
              for column in update_columns})


def load_postgres_batches(batches: Iterable[pd.DataFrame], dsn: str,
                          table: str, mode: str,
                          *, column_mapping: dict[str, str] | None = None,
                          schema: str | None = None,
                          create_schema: bool = False,
                          allow_empty_refresh: bool = False,
                          key_columns: list[str] | None = None,
                          duplicate_keys_policy: str = "reject") -> dict:
    """Stream batches into an existing PostgreSQL table - ONE transaction.

    Everything the destination writes happens inside a single transaction:
    a refresh deletes once and then inserts batch by batch; an append or an
    upsert inserts/upserts batch by batch; the commit happens only after the
    LAST batch. Any failure rolls the WHOLE operation back, so the previous
    table content stays intact - the batched load is exactly as safe as the
    single-frame load, without ever needing the complete dataset in memory
    (only the current batch and the driver's server-side state are held).

    Returns the real numbers (written / inserted / updated / before /
    deleted / committed / final_count) - nothing is invented.
    """
    if mode not in ("append", "refresh", "upsert"):
        raise ConfigError(
            f"Unknown loading mode {mode!r} for the batched PostgreSQL "
            f"load. Supported: append, refresh, upsert.")
    if schema == DEFAULT_SCHEMA:
        schema = None
    label = qualified_name(table, schema)
    started = time.perf_counter()
    engine = None
    try:
        engine = create_engine(dsn)
        _ensure_schema(engine, schema, create_schema)
        if not inspect(engine).has_table(table, schema=schema):
            raise LoadError(
                f"PostgreSQL table '{label}' does not exist. Create it "
                f"first (see the 'Database preparation' section of the "
                f"README).")
        metadata = MetaData()
        target_table = Table(table, metadata, schema=schema,
                             autoload_with=engine)
        destination_columns = [str(column.name)
                               for column in target_table.columns]

        # The FIRST batch is consumed and validated BEFORE the transaction
        # opens (a refresh may delete): an invalid first dataset never
        # touches the previous records. Later batches are validated inside
        # the transaction - the rollback protects the previous content.
        stream = iter(batches)
        first_frame: pd.DataFrame | None = next(stream, None)
        if first_frame is None:
            if mode == "refresh" and not allow_empty_refresh:
                raise LoadError(
                    f"Refresh refused: the transformed dataset is empty and "
                    f"would erase the entire content of table '{label}'. "
                    f"Nothing was deleted. If emptying the table is really "
                    f"intended, set 'target.allow_empty_refresh: true'.")
            first_frame = None
        if first_frame is not None:
            frame = _rename_for_target(first_frame, column_mapping)
            validate_stream_columns(frame, destination_columns, label)

        connection = engine.connect()
        transaction = connection.begin()
        try:
            if mode == "upsert":
                require_unique_keys(target_table, connection, key_columns,
                                    f"PostgreSQL table '{label}'")
            before = deleted = None
            if mode == "refresh":
                before = int(connection.execute(
                    sa_select(func.count()).select_from(target_table)
                ).scalar() or 0)
                connection.execute(sa_delete(target_table))
                deleted = before
            written = inserted = updated = 0
            batches_iter: Iterable[pd.DataFrame] = (
                () if first_frame is None
                else chain([first_frame], stream))
            for batch in batches_iter:
                frame = _rename_for_target(batch, column_mapping)
                frame_columns = validate_stream_columns(frame,
                                                        destination_columns,
                                                        label)
                if frame.empty:
                    continue
                if mode == "upsert":
                    frame = dedupe_by_policy(frame, key_columns,
                                             duplicate_keys_policy, label)
                    keys = frame_key_tuples(frame, key_columns)
                    existing = count_existing_keys(connection, target_table,
                                                   key_columns, keys)
                    connection.execute(
                        _upsert_statement(target_table, key_columns,
                                          frame_columns),
                        native_rows(frame))
                    inserted += len(frame) - existing
                    updated += existing
                else:
                    rows = native_rows(frame)
                    if rows:
                        connection.execute(sa_insert(target_table), rows)
                written += len(frame)
            transaction.commit()             # everything or nothing
        except BaseException:
            transaction.rollback()           # previous content stays intact
            raise
        finally:
            connection.close()
    except SQLAlchemyError as exc:
        log.error("Batched load into PostgreSQL table '%s' failed and was "
                  "rolled back: %s", label,
                  sanitize_connection_error(str(exc)))
        raise LoadError(
            f"Could not load data into PostgreSQL table '{label}': the "
            f"transaction was rolled back and the previous table content "
            f"is intact.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()

    log.info("Batched load of %d record(s) into PostgreSQL table '%s' "
             "[%s mode] committed", written, label, mode)
    return {"written": written, "inserted": inserted, "updated": updated,
            "before": before, "deleted": deleted, "committed": True,
            "final_count": written if mode == "refresh" else None,
            "duration_s": time.perf_counter() - started}


def load_postgres_refresh(frame: pd.DataFrame, dsn: str, table: str,
                          column_mapping: dict[str, str] | None = None,
                          allow_empty_refresh: bool = False,
                          schema: str | None = None,
                          create_schema: bool = False) -> dict:
    """Replace the content of the destination table with the DataFrame.

    Everything happens inside ONE transaction on the destination database:

        1. count the existing records,
        2. delete them,
        3. insert the new records,
        4. commit.

    If any step fails the whole transaction is rolled back, so the previous
    table content stays intact. The table itself is never dropped, recreated
    or altered: its schema and constraints are preserved. The table object is
    obtained through SQLAlchemy reflection (with the configured ``schema``),
    so no identifier is ever built by string interpolation. The default
    ``public`` schema behaves exactly like the historical unqualified access.

    An empty DataFrame refuses to run by default (it would silently erase the
    destination table); set ``allow_empty_refresh`` (from
    ``target.allow_empty_refresh`` in the YAML) to deliberately allow it.

    Returns a dictionary with the real numbers:
    ``{"before": int, "deleted": int, "inserted": int, "committed": bool,
       "final_count": int, "schema": str}``
    """
    if schema == DEFAULT_SCHEMA:
        schema = None          # 'public' == the historical default access
    result = _rename_for_target(frame, column_mapping)

    if result.empty and not allow_empty_refresh:
        raise LoadError(
            f"Refresh refused: the transformed dataset is empty and would "
            f"erase the entire content of table "
            f"'{qualified_name(table, schema)}'. Nothing was deleted. If "
            f"emptying the table is really intended, set "
            f"'target.allow_empty_refresh: true' in the configuration."
        )

    engine = None
    try:
        engine = create_engine(dsn)
        _ensure_schema(engine, schema, create_schema)
        inspector = inspect(engine)
        if not inspector.has_table(table, schema=schema):
            raise LoadError(
                f"PostgreSQL table '{qualified_name(table, schema)}' does "
                f"not exist. Create it first (see the 'Database preparation' "
                f"section of the README)."
            )

        # Safe identifier handling: the table (and its quoted names) comes
        # from SQLAlchemy reflection, never from string concatenation.
        metadata = MetaData()
        target_table = Table(table, metadata, schema=schema,
                             autoload_with=engine)

        rows = _native_rows(result)

        with engine.begin() as connection:      # one transaction: commit at the
            before = connection.execute(        # end, rollback on any error
                sa_select(func.count()).select_from(target_table)
            ).scalar() or 0
            connection.execute(sa_delete(target_table))
            if rows:
                connection.execute(sa_insert(target_table), rows)
            # engine.begin() commits here; nothing before this point is visible
            # to other transactions, and an exception above rolls everything back.
        committed = True
        final_count = len(rows)

        log.info("Refresh of table '%s': %d record(s) before, %d deleted, "
                 "%d inserted, transaction committed",
                 qualified_name(table, schema), before, before, len(rows))
        return {"before": before, "deleted": before, "inserted": len(rows),
                "committed": committed, "final_count": final_count,
                "schema": schema or DEFAULT_SCHEMA}

    except SQLAlchemyError as exc:
        # engine.begin() rolled the transaction back: the previous content of
        # the table is untouched. Report it clearly instead of faking success.
        log.error("Refresh of table '%s' failed and was rolled back: %s",
                  qualified_name(table, schema),
                  sanitize_connection_error(str(exc)))
        raise LoadError(
            f"Refresh of PostgreSQL table '{qualified_name(table, schema)}' "
            f"failed: the transaction was rolled back and the previous table "
            f"content is intact.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()


class PostgresDestinationConnector(DestinationConnector):
    """Loads the transformed records into an existing PostgreSQL table.

    Supported loading modes (explicitly declared, engine-checked):

    - ``append``  - insert the records, never delete anything (TP default).
    - ``refresh`` - replace the table content in ONE transaction with
      rollback on failure, empty-refresh protection, no table recreation
      and no schema or constraint changes.
    - ``upsert``  (Phase 3.4) - insert the records whose key is new, update
      the records whose key already exists (PostgreSQL native ``ON CONFLICT``
      through SQLAlchemy); the key columns must match a PRIMARY KEY or
      UNIQUE constraint of the destination table.

    Phase 3.3: the target ``schema`` is configurable (default ``public``);
    the table must already exist, and a missing schema is only created when
    ``create_schema: true`` is explicitly configured.
    """

    type_name = "postgres"
    display_name = "PostgreSQL"
    description = ("Load the transformed records into a PostgreSQL table "
                   "(append, transactional refresh, or upsert).")
    required_options = frozenset({"dsn", "table"})
    optional_options = frozenset({"mode", "schema", "create_schema",
                                  "column_mapping", "allow_empty_refresh",
                                  "key_columns", "duplicate_keys_policy"})
    supported_load_modes = frozenset({"append", "refresh", "upsert"})
    default_load_mode = "append"
    supports_batch_loading = True
    # Phase 3 metadata: the DSN is credential-valued (masked input);
    # loads run in transactions (a failed load rolls back).
    sensitive_options = frozenset({"dsn"})
    transactional_loads = True
    config_form = (
        {"key": "dsn", "label": "Database connection variable",
         "kind": "env_var",
         "help": "Name of the environment variable that holds the PostgreSQL "
                 "DSN (stored as ${NAME}; the value stays in .env)."},
        {"key": "schema", "label": "Schema", "kind": "text",
         "default": DEFAULT_SCHEMA,
         "help": "Target schema. Default: public. A missing schema is only "
                 "created when the option below allows it."},
        {"key": "table", "label": "Table", "kind": "text",
         "help": "Existing destination table (it is never recreated)."},
        {"key": "mode", "label": "Loading mode", "kind": "mode"},
        {"key": "column_mapping", "label": "Column mapping", "kind": "mapping",
         "help": "Optional, format: source:destination, e.g. id:client_id. "
                 "Renames DataFrame columns before the insert."},
        # Advanced settings (Phase 3.3.1): the safety switches live in the
        # Advanced Settings section of the Pipeline Configuration page, so
        # saving a target never silently drops them.
        {"key": "create_schema", "label": "Create a missing schema",
         "kind": "bool", "default": False, "advanced": True,
         "help": "Allow the pipeline to CREATE a missing schema on the "
                 "PostgreSQL server. Off by default - a missing schema "
                 "stops the run and nothing is created."},
        {"key": "allow_empty_refresh", "label": "Allow empty refresh",
         "kind": "bool", "default": False, "advanced": True,
         "help": "Allow a refresh whose transformed dataset is EMPTY (it "
                 "would erase the whole table). Off by default: an empty "
                 "refresh is refused and nothing is deleted."},
        # Phase 3.4 Upsert settings: only used when the mode is 'upsert'.
        {"key": "key_columns", "label": "Upsert key columns", "kind": "columns",
         "help": "Required for Upsert: the destination column(s) that "
                 "identify a record, comma separated (e.g. client_id). They "
                 "must match a primary key or unique constraint of the "
                 "table."},
        {"key": "duplicate_keys_policy", "label": "Duplicate keys policy",
         "kind": "text", "default": "", "advanced": True,
         "help": "What to do with duplicate keys INSIDE the incoming data "
                 "in Upsert mode: leave empty for the default 'reject' "
                 "(refuse with an actionable error) or set 'last' (keep "
                 "the last occurrence deterministically)."},
    )

    def validate_config(self, target: dict) -> list[str]:
        """Mode, schema, allow_empty_refresh and column_mapping checks."""
        errors: list[str] = []

        mode = target.get("mode", self.default_load_mode)
        if mode not in self.supported_load_modes:
            errors.append(
                f"'target.mode': unsupported value {mode!r}. "
                f"Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}."
            )

        schema = target.get("schema")
        if schema is not None and not is_plain_identifier(schema):
            errors.append(
                f"'target.schema' must be a plain identifier (letters, "
                f"digits, underscores), got {schema!r}."
            )

        table = target.get("table")
        if table is not None and not is_plain_identifier(table):
            errors.append(
                f"'target.table' must be a plain identifier (letters, "
                f"digits, underscores), got {table!r}."
            )

        create_schema = target.get("create_schema", False)
        if not isinstance(create_schema, bool):
            errors.append(
                "'target.create_schema' must be a boolean (true or false).")

        allow_empty_refresh = target.get("allow_empty_refresh", False)
        if not isinstance(allow_empty_refresh, bool):
            errors.append(
                "'target.allow_empty_refresh' must be a boolean (true or false)."
            )

        mapping = target.get("column_mapping")
        if mapping is not None:
            if not isinstance(mapping, dict):
                errors.append("'target.column_mapping' must be a mapping of "
                              "column names.")
            else:
                bad = [str(value) for value in mapping.values()
                       if not is_plain_identifier(value)]
                if bad:
                    errors.append(
                        f"'target.column_mapping' values must be plain "
                        f"identifiers, got: {', '.join(bad)}.")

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
            elif mode_value != "upsert" and key_columns:
                # Key columns only make sense together with Upsert: a stray
                # list is reported instead of being silently ignored.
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
        return errors

    def normalize_config(self, target, base_dir=None, expand=None):
        """Expand the DSN placeholder and fill in schema and mode defaults."""
        normalized = dict(target)
        if expand is not None:
            normalized["dsn"] = expand(target["dsn"], "'target.dsn'")
        normalized["mode"] = normalized.get("mode", self.default_load_mode)
        normalized["schema"] = normalized.get("schema", DEFAULT_SCHEMA)
        normalized["create_schema"] = normalized.get("create_schema", False)
        normalized["allow_empty_refresh"] = normalized.get(
            "allow_empty_refresh", False)
        if normalized.get("duplicate_keys_policy") is None:
            normalized["duplicate_keys_policy"] = "reject"
        return normalized

    def load(self, dataframe: pd.DataFrame, target: dict,
             mode: str) -> LoadResult:
        """Append, refresh or upsert, exactly as the declared modes do."""
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}."
            )

        started = time.perf_counter()
        schema = target.get("schema", DEFAULT_SCHEMA)
        create_schema = bool(target.get("create_schema", False))
        if mode == "refresh":
            refresh = load_postgres_refresh(
                dataframe, target["dsn"], target["table"],
                target.get("column_mapping"),
                allow_empty_refresh=bool(target.get("allow_empty_refresh",
                                                    False)),
                schema=schema, create_schema=create_schema,
            )
            log.info("Refresh committed: %d record(s) before, %d deleted, "
                     "%d inserted into '%s'", refresh["before"],
                     refresh["deleted"], refresh["inserted"],
                     qualified_name(target["table"], schema))
            return LoadResult(
                destination_type=self.type_name,
                table=str(target["table"]),
                records_written=int(refresh["inserted"]),
                load_mode=mode,
                records_removed=int(refresh["deleted"]),
                committed=bool(refresh["committed"]),
                duration_s=time.perf_counter() - started,
                details={**refresh,
                         "qualified_table": qualified_name(target["table"],
                                                           schema)},
            )

        if mode == "upsert":
            # Upsert is the batched loader run on ONE frame: the exact same
            # ON CONFLICT code path, one transaction, rollback on failure.
            key_columns = normalize_key_columns(target.get("key_columns"))
            policy = str(target.get("duplicate_keys_policy", "reject"))
            result = load_postgres_batches(
                iter([dataframe]), target["dsn"], target["table"], mode,
                column_mapping=target.get("column_mapping"),
                schema=schema, create_schema=create_schema,
                key_columns=key_columns, duplicate_keys_policy=policy)
            return LoadResult(
                destination_type=self.type_name,
                table=str(target["table"]),
                records_written=int(result["written"]),
                load_mode=mode,
                records_removed=None,
                committed=bool(result["committed"]),
                duration_s=time.perf_counter() - started,
                details={"inserted": int(result["inserted"]),
                         "updated": int(result["updated"]),
                         "committed": True,
                         "qualified_table": qualified_name(target["table"],
                                                           schema)},
                records_inserted=int(result["inserted"]),
                records_updated=int(result["updated"]),
            )

        written = load_postgres(dataframe, target["dsn"], target["table"],
                                target.get("column_mapping"),
                                schema=schema, create_schema=create_schema)
        log.info("Appended %d record(s) into '%s'", written,
                 qualified_name(target["table"], schema))
        return LoadResult(
            destination_type=self.type_name,
            table=str(target["table"]),
            records_written=written,
            load_mode=mode,
            records_removed=None,      # append never deletes anything
            committed=None,            # pandas to_sql manages its own commit
            duration_s=time.perf_counter() - started,
            details={},
        )

    def load_batches(self, batches, target: dict, mode: str) -> LoadResult:
        """Consume batches inside ONE transaction (append/refresh/upsert)."""
        if mode not in self.supported_load_modes:
            raise ConfigError(
                f"Unknown loading mode {mode!r} for destination "
                f"'{self.type_name}'. Supported modes: "
                f"{', '.join(sorted(self.supported_load_modes))}.")
        started = time.perf_counter()
        schema = target.get("schema", DEFAULT_SCHEMA)
        key_columns = (normalize_key_columns(target.get("key_columns"))
                       if mode == "upsert" else None)
        policy = str(target.get("duplicate_keys_policy", "reject"))
        result = load_postgres_batches(
            batches, target["dsn"], target["table"], mode,
            column_mapping=target.get("column_mapping"),
            schema=schema,
            create_schema=bool(target.get("create_schema", False)),
            allow_empty_refresh=bool(target.get("allow_empty_refresh", False)),
            key_columns=key_columns, duplicate_keys_policy=policy)
        return LoadResult(
            destination_type=self.type_name,
            table=str(target["table"]),
            records_written=int(result["written"]),
            load_mode=mode,
            records_removed=(int(result["deleted"])
                             if result.get("deleted") is not None else None),
            committed=bool(result["committed"]),
            duration_s=float(result["duration_s"]),
            details={key: value for key, value in result.items()
                     if value is not None
                     and key in {"before", "deleted", "inserted", "updated",
                                 "committed", "final_count"}},
            records_inserted=(int(result["inserted"])
                              if result.get("inserted") is not None else None),
            records_updated=(int(result["updated"])
                             if result.get("updated") is not None else None),
        )

    def describe_target(self, target: dict) -> dict:
        """Generic identity of the output: database, schema and table."""
        schema = str(target.get("schema", DEFAULT_SCHEMA) or DEFAULT_SCHEMA)
        return {"type": self.type_name,
                "display_name": self.display_name,
                "kind": "database",
                "schema": schema,
                "table": str(target.get("table", "")),
                "file": None}

    def test_connection(self, target: dict) -> dict:
        """One cheap round-trip to the database (no data is read)."""
        return check_database_connection(target["dsn"])

    def inspect_destination(self, target: dict) -> dict:
        """Read-only metadata: schemas, tables of the target schema and the
        configured table's columns and record count."""
        schema = str(target.get("schema") or DEFAULT_SCHEMA)
        result = inspect_database_schemas(target["dsn"])
        result["schema"] = schema
        result["table"] = str(target.get("table", ""))
        if result.get("connected"):
            tables_of_schema = next(
                (entry["tables"] for entry in result.get("schemas", [])
                 if entry["name"] == schema), None)
            if tables_of_schema is not None:
                result["tables"] = tables_of_schema
            else:
                # The configured schema is not a schema of this database
                # (e.g. 'public' asked to an engine without schemas): report
                # the tables of the connection's default schema instead.
                result["tables"] = sorted(inspect_database_tables(
                    target["dsn"]).get("tables", []))
            description = describe_database_table(
                target["dsn"], str(target.get("table", "")),
                schema=None if schema == DEFAULT_SCHEMA else schema)
            if description["found"]:
                result["table_details"] = description
            else:
                result["table_details"] = None
                result["table_error"] = (
                    f"Table '{qualified_name(target.get('table', ''), schema)}' "
                    f"does not exist in schema '{schema}'.")
        else:
            result["tables"] = []
            result["table_details"] = None
        return result

    def preview_destination(self, target: dict,
                            limit: int = 10) -> pd.DataFrame | None:
        """Read back a few records of the destination table (read-only)."""
        schema = str(target.get("schema") or DEFAULT_SCHEMA)
        return preview_table(target["dsn"], str(target["table"]), limit=limit,
                             schema=None if schema == DEFAULT_SCHEMA
                             else schema)
