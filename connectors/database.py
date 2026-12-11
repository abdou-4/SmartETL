"""Generic, read-only SQLAlchemy database helpers shared by connectors.

Every function here creates its own engine, uses it and disposes it - there
is no global connection state anywhere in the project. They only run metadata
queries and SELECT statements; they never INSERT, UPDATE, DELETE or change
any schema. Connectors use them instead of implementing a second connection
layer, and ``etl.py`` re-exports the public names so existing callers keep
working unchanged.

Phase 3.2 additions, all used by the new source connectors:

- ``tables_from_query``        - the FROM/JOIN table parser of the configured
  SELECT queries (moved here so the MySQL, PostgreSQL and SQLite connectors
  share ONE implementation instead of three copies of the same regex);
- ``validate_select_query``    - the configured-query safety checks (one
  single, explicit SELECT without ``SELECT *``);
- ``inspect_database_schemas`` - schema/table discovery for databases that
  organize tables in schemas (PostgreSQL);
- ``DatabaseExplorerMixin``    - the read-only exploration methods the Data
  Sources page calls on every database-kind source connector.

Phase 3.3 additions:

- ``native_rows``              - DataFrame -> plain Python row dicts for
  SQLAlchemy Core INSERTs (moved here from postgres_target.py so the
  SQLite and DuckDB destinations share ONE implementation);
- ``preview_query_rows``       - a limited preview of a configured SELECT
  that pushes the row limit into the database (``SELECT * FROM (<query>)
  AS smartetl_preview LIMIT n``) instead of fetching the full result and
  truncating in pandas;
- a hardened ``validate_select_query`` that also rejects modifying
  constructs (DML/DDL keywords, ``SELECT ... INTO``) outside string
  literals.

Release hardening (Phase 5):

- ``sanitize_error_text`` / ``sanitize_connection_error`` - ONE shared,
  structured error normalizer used by every connector, the engine, the CLI
  and the interface. Database drivers echo the SQL statement, the bind
  parameter values (names, emails, ...) and even whole connection URLs
  inside their exception messages; the normalizers remove those segments
  BEFORE the message reaches a log file, a CLI message or the interface.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from typing import Any

import pandas as pd
from sqlalchemy import (MetaData, Table, bindparam, create_engine, func,
                        inspect, select as sa_select, text)
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import ExtractError, LoadError

# Schema names that are catalog/metadata of the database engine itself, not
# user data. They are never offered by the Data Sources explorer.
_SYSTEM_SCHEMA_NAMES = frozenset({"information_schema", "pg_catalog",
                                  "pg_toast", "mysql", "performance_schema",
                                  "sys", "temp"})


def _is_system_schema(name: str) -> bool:
    """True for engine-internal schemas (PostgreSQL catalogs, MySQL system DBs)."""
    lowered = str(name).lower()
    return lowered in _SYSTEM_SCHEMA_NAMES or lowered.startswith("pg_temp")


# Table names referenced by a configured SELECT query (FROM / JOIN clauses).
_QUERY_TABLE_PATTERN = re.compile(
    r"\b(?:from|join)\s+([A-Za-z_][A-Za-z0-9_.]*)", re.IGNORECASE)


def tables_from_query(query: str) -> list[str]:
    """Table names read by a configured SELECT query (FROM / JOIN clauses)."""
    found: list[str] = []
    for match in _QUERY_TABLE_PATTERN.finditer(str(query)):
        table = match.group(1).split(".")[-1]
        if table.lower() not in {name.lower() for name in found}:
            found.append(table)
    return found


# Plain SQL identifiers only: letters, digits, underscores, not starting with
# a digit. Anything else (spaces, quotes, semicolons, dots) is rejected by
# validate-config instead of being quoted and trusted at runtime.
_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def is_plain_identifier(value: object) -> bool:
    """True for a plain, unambiguous SQL identifier (defense in depth).

    Used by the table-based source connectors (PostgreSQL, SQLite): the
    configured table/schema name must never need quoting or escaping.
    """
    return isinstance(value, str) and bool(_IDENTIFIER_PATTERN.match(value))


# Modifying constructs a configured read-only SELECT must never contain.
# The keywords are checked OUTSIDE string literals ('...' and "..."), on word
# boundaries: a column named 'created_at' does not match, a literal 'INSERT'
# inside quotes does not either. A WITH clause is rejected as a whole because
# PostgreSQL allows data-modifying CTEs (WITH x AS (DELETE ...) SELECT ...).
_MODIFYING_KEYWORDS = (
    "insert", "update", "delete", "drop", "alter", "create", "truncate",
    "grant", "revoke", "merge", "replace", "call", "do", "vacuum",
    "analyze", "analyse", "copy", "attach", "detach", "set", "comment",
    "lock", "with",
)
_KEYWORD_PATTERN = re.compile(
    r"\b(?:" + "|".join(_MODIFYING_KEYWORDS) + r")\b", re.IGNORECASE)
_SELECT_INTO_PATTERN = re.compile(r"\binto\s+[A-Za-z_]", re.IGNORECASE)


def _strip_literals_and_comments(query: str) -> str:
    """Remove string literals and comments so keyword scans see structure only."""
    without_line_comments = re.sub(r"--[^\n]*", " ", query)
    without_block_comments = re.sub(r"/\*.*?\*/", " ", without_line_comments,
                                    flags=re.DOTALL)
    return re.sub(r"'[^']*'|\"[^\"]*\"", " ", without_block_comments)


def validate_select_query(query: str, label: str) -> list[str]:
    """Safety checks for a configured SELECT query of a source connector.

    The rules are the project-wide query policy (the MySQL connector applied
    them first):

    - the query must be one single explicit SELECT statement - never an
      INSERT / UPDATE / DELETE / DDL statement and never several statements;
    - ``SELECT *`` is not allowed: listing the columns explicitly keeps the
      pipeline stable when the table gains a column;
    - modifying constructs are rejected even inside a SELECT: PostgreSQL
      allows data-modifying CTEs (``WITH x AS (DELETE ...) SELECT ...``),
      ``SELECT ... INTO`` creates a table, and function keywords such as
      ``CALL`` have no place in a read-only source. The check runs on the
      query structure only (string literals and comments are stripped
      first); configured SQL is trusted project configuration, this is
      defense in depth, not a sandbox.

    Configured SQL is trusted project configuration (written in config.yaml
    by the project owner); it is never entered through the interface. These
    checks catch typos and make the read-only intent explicit.
    """
    errors: list[str] = []
    text_query = str(query).strip()
    if not text_query.lower().startswith("select"):
        errors.append(
            f"Source '{label}': the query must be a SELECT statement, "
            f"got: {text_query[:60]!r}."
        )
    if re.search(r"\bselect\s+\*", text_query, flags=re.IGNORECASE):
        errors.append(
            f"Source '{label}': 'SELECT *' is not allowed, list the "
            f"columns explicitly (see README)."
        )
    # One single statement: a ';' is only accepted as the optional final
    # character. "SELECT 1; DROP TABLE x" (or two queries) is rejected.
    without_trailing = text_query[:-1] if text_query.endswith(";") else text_query
    if ";" in without_trailing:
        errors.append(
            f"Source '{label}': the query must be ONE single SELECT statement "
            f"without additional statements after it."
        )
    # Phase 3.3 hardening: modifying keywords and SELECT ... INTO outside of
    # string literals and comments. WITH is rejected as a whole (PostgreSQL
    # data-modifying CTEs would make a 'read-only' query write).
    structure = _strip_literals_and_comments(text_query)
    keyword_match = _KEYWORD_PATTERN.search(structure)
    if keyword_match:
        errors.append(
            f"Source '{label}': the SELECT must be read-only but contains the "
            f"modifying keyword '{keyword_match.group(0)}' (Phase 3.3 query "
            f"policy). Read-only sources never modify data."
        )
    into_match = _SELECT_INTO_PATTERN.search(structure)
    if into_match:
        errors.append(
            f"Source '{label}': 'SELECT ... INTO' is not allowed in a "
            f"read-only source (it creates or writes a target)."
        )
    return errors


def wrap_query_with_limit(query: str, limit: int) -> str:
    """Wrap a validated SELECT so the DATABASE stops after ``limit`` rows.

    ``SELECT * FROM (<query>) AS smartetl_preview LIMIT <limit>`` works on
    MySQL, PostgreSQL and SQLite alike and keeps the original column names.
    The query is validated again first (defense in depth): any problem
    raises a :class:`LoadError` before anything is sent to the database.
    The wrapper is only used for previews; full extraction always runs the
    configured query unchanged.
    """
    errors = validate_select_query(query, "preview")
    if errors:
        raise LoadError(
            "Preview refused: the configured query does not pass the "
            "read-only SELECT policy.\n- " + "\n- ".join(errors))
    inner = " ".join(str(query).strip().splitlines()).rstrip(";").strip()
    return (f"SELECT * FROM ({inner}) AS smartetl_preview "
            f"LIMIT {int(limit)}")


def preview_query_rows(dsn: str, query: str,
                       limit: int = 10) -> pd.DataFrame:
    """At most ``limit`` records of a configured SELECT (read-only).

    Phase 3.3: the row limit is pushed INTO the database with the wrapper
    from :func:`wrap_query_with_limit`, so a preview of a big table no
    longer fetches the whole result before truncating it in pandas. The
    engine is disposed even when the query fails.
    """
    wrapped = wrap_query_with_limit(query, limit)
    engine = None
    try:
        engine = create_engine(dsn)
        with engine.connect() as connection:
            return pd.read_sql_query(text(wrapped), connection)
    except SQLAlchemyError as exc:
        raise LoadError(
            f"Could not read a preview from the configured query.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()


# --------------------------------------------------------------------------- #
# Phase 3.4: bounded (streaming) extraction and incremental (watermark)
# extraction - ONE shared implementation for MySQL, PostgreSQL and SQLite.
# --------------------------------------------------------------------------- #


def _read_statement(engine, query: str | None, table: str | None,
                    schema: str | None, watermark_column: str | None,
                    watermark: Any):
    """Statement for one read; table mode reflects against ``engine``.

    Query mode returns ``text(query)`` - the ``:watermark`` named parameter
    stays a BOUND parameter (the value is passed separately, never
    interpolated into the SQL text). Table mode returns a reflected SELECT,
    extended with ``WHERE column > :watermark`` when incremental extraction
    is configured (also a bound parameter).
    """
    if query is not None:
        return text(query)
    metadata = MetaData()
    target_table = Table(str(table), metadata, schema=schema,
                         autoload_with=engine)
    statement = sa_select(target_table)
    if watermark_column is not None and watermark is not None:
        if str(watermark_column) not in target_table.c:
            raise ExtractError(
                f"The watermark column '{watermark_column}' does not exist "
                f"in table '{table}'. Check the 'incremental."
                f"watermark_column' configuration - the column must be part "
                f"of the extracted records.")
        statement = statement.where(
            target_table.c[str(watermark_column)] > bindparam("watermark"))
    return statement


# Named parameter the incremental queries of the three database sources use.
WATERMARK_PARAM = "watermark"
WATERMARK_PARAM_PATTERN = re.compile(r":watermark\b")


def validate_stream_columns(frame: pd.DataFrame,
                            destination_columns: list[str],
                            label: str) -> list[str]:
    """Column check for one streamed batch; returns the frame's columns.

    Batch loading matches columns BY NAME: duplicate frame columns and
    columns the destination table does not have are refused with a clear
    error. Destination columns missing from the frame are allowed (they
    receive their default / NULL on insert) - the same laxity the full
    single-frame insert has. Shared by the PostgreSQL and SQLite batched
    loaders.
    """
    frame_columns = [str(column) for column in frame.columns]
    duplicates = sorted({name for name in frame_columns
                         if frame_columns.count(name) > 1})
    if duplicates:
        raise LoadError(
            f"The incoming data for {label} has duplicate column name(s): "
            f"{', '.join(duplicates)}. Column names must be unique; "
            f"nothing was written.")
    unexpected = [name for name in frame_columns
                  if name not in destination_columns]
    if unexpected:
        raise LoadError(
            f"The incoming data for {label} has column(s) the destination "
            f"table does not have: {', '.join(unexpected)}. Expected "
            f"columns: {', '.join(destination_columns)}. Nothing was "
            f"written.")
    return frame_columns


def validate_incremental_section(source: dict, label: str) -> list[str]:
    """Validate the optional ``incremental`` section of a database source.

    Shape (Phase 3.4)::

        incremental:
          enabled: true
          watermark_column: id
          initial_value: 0

    - ``enabled`` is a boolean (default false);
    - ``watermark_column`` is required when enabled and a non-empty string;
    - ``initial_value`` is an optional scalar (number, string, bool or
      null) - the starting position of the FIRST run;
    - in query mode the configured SELECT must contain the named parameter
      ``:watermark`` so the watermark value can be bound safely (never
      concatenated into the SQL text).
    """
    errors: list[str] = []
    incremental = source.get("incremental")
    if incremental is None:
        return errors
    if not isinstance(incremental, dict):
        errors.append(
            f"Source '{label}': 'incremental' must be a mapping with "
            f"enabled, watermark_column and optional initial_value.")
        return errors
    unknown = sorted(set(incremental)
                     - {"enabled", "watermark_column", "initial_value"})
    for key in unknown:
        errors.append(
            f"Source '{label}': unknown option 'incremental.{key}'.")
    enabled = incremental.get("enabled", False)
    if not isinstance(enabled, bool):
        errors.append(
            f"Source '{label}': 'incremental.enabled' must be a boolean.")
        return errors
    if not enabled:
        # Even a disabled section must be well-formed: unknown keys and
        # wrong types above were already reported; nothing else to check.
        return errors
    column = incremental.get("watermark_column")
    if not isinstance(column, str) or not column.strip():
        errors.append(
            f"Source '{label}': 'incremental.watermark_column' is required "
            f"when incremental extraction is enabled.")
    initial = incremental.get("initial_value")
    if initial is not None and not isinstance(initial, (int, float, str,
                                                        bool)):
        errors.append(
            f"Source '{label}': 'incremental.initial_value' must be a "
            f"scalar (number, string, boolean or null), got "
            f"{type(initial).__name__}.")
    query = source.get("query")
    if query is not None and not WATERMARK_PARAM_PATTERN.search(str(query)):
        errors.append(
            f"Source '{label}': incremental extraction needs the named "
            f"parameter :watermark in the configured query, e.g. "
            f"\"WHERE id > :watermark\". The value is bound safely - it is "
            f"never concatenated into the SQL text.")
    return errors


def iter_database_batches(dsn: str, batch_size: int, *, description: str,
                          query: str | None = None, table: str | None = None,
                          schema: str | None = None,
                          watermark_column: str | None = None,
                          watermark: Any = None) -> Iterator[pd.DataFrame]:
    """Yield DataFrames of at most ``batch_size`` rows, streamed.

    The connection runs with ``stream_results=True`` (server-side cursors
    where the driver supports them: MySQL SSCursor, PostgreSQL named
    cursors) and rows are fetched with ``fetchmany(batch_size)`` - only one
    batch of rows is held in memory, not the whole result. An EMPTY result
    yields one empty DataFrame WITH the correct columns, exactly like the
    full extraction of an empty table/query. Errors raise the same sanitized
    :class:`ExtractError` messages as the full extraction.
    """
    if batch_size < 1:
        raise ExtractError("The batch size must be a positive integer.")
    engine = None
    try:
        engine = create_engine(dsn)
        with engine.connect().execution_options(stream_results=True) as connection:
            statement = _read_statement(engine, query, table, schema,
                                        watermark_column, watermark)
            result = connection.execute(
                statement,
                {"watermark": watermark} if (watermark_column is not None
                                             and watermark is not None) else {},
            )
            columns = [str(column) for column in result.keys()]
            emitted = 0
            while True:
                rows = result.fetchmany(batch_size)
                if not rows:
                    if emitted == 0:
                        # Empty source: one empty batch with the columns -
                        # the batch pipeline then behaves exactly like the
                        # full pipeline for an empty dataset.
                        yield pd.DataFrame(columns=columns)
                    break
                emitted += len(rows)
                yield pd.DataFrame(rows, columns=columns)
    except SQLAlchemyError as exc:
        raise ExtractError(
            f"Could not read from {description}. Check the DSN, the "
            f"credentials and that the table/query exists.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()


def extract_database_incremental(dsn: str, *, description: str,
                                 watermark_column: str, watermark: Any,
                                 query: str | None = None,
                                 table: str | None = None,
                                 schema: str | None = None) -> pd.DataFrame:
    """Extract only the records with ``watermark_column > watermark``.

    Query mode runs the configured SELECT VERBATIM with the watermark bound
    as the named parameter ``:watermark`` (SQLAlchemy bound parameters - the
    value is never concatenated into the SQL text). Table mode reflects the
    table and adds a parameterized ``WHERE column > :watermark``. The result
    must contain the watermark column, otherwise the engine could not compute
    the next watermark - that is validated by the caller (the connector).
    """
    engine = None
    try:
        engine = create_engine(dsn)
        with engine.connect() as connection:
            statement = _read_statement(engine, query, table, schema,
                                        watermark_column, watermark)
            return pd.read_sql_query(
                statement, connection,
                params={"watermark": watermark}
                if (watermark_column is not None and watermark is not None)
                else None)
    except SQLAlchemyError as exc:
        raise ExtractError(
            f"Could not read from {description}. Check the DSN, the "
            f"credentials and that the table/query exists.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()


def native_rows(frame: pd.DataFrame) -> list[dict]:
    """Convert a DataFrame to plain Python row dicts for SQLAlchemy Core.

    numpy scalars are converted to Python natives (int64 -> int, ...) and
    missing values (NaN/NaT) become None, so every database driver accepts
    them inside a Core INSERT statement. Shared by the PostgreSQL, SQLite
    and DuckDB destinations (moved here from postgres_target.py in
    Phase 3.3).
    """
    records: list[dict] = []
    for row in frame.itertuples(index=False, name=None):
        record: dict[str, Any] = {}
        for column, value in zip(frame.columns, row):
            if value is None or (isinstance(value, float) and pd.isna(value)) \
                    or value is pd.NaT:
                record[str(column)] = None
            elif hasattr(value, "to_pydatetime"):  # pandas Timestamp / datetime
                record[str(column)] = value.to_pydatetime()
            elif hasattr(value, "item"):           # numpy scalar -> Python native
                record[str(column)] = value.item()
            else:
                record[str(column)] = value
        records.append(record)
    return records


def mask_dsn(dsn: str) -> str:
    """Hide the password of a DSN before printing or displaying it.

    Moved from etl.py (Phase 3.1) - same behaviour, shared by the connectors
    and by the CLI.
    """
    if "://" not in dsn:
        return "***"
    scheme, rest = dsn.split("://", 1)
    if "@" not in rest:
        return dsn
    credentials, host = rest.rsplit("@", 1)
    user = credentials.split(":", 1)[0]
    return f"{scheme}://{user}:***@{host}"


# --------------------------------------------------------------------------- #
# Release hardening: ONE shared error normalizer for database errors.
# --------------------------------------------------------------------------- #
# SQLAlchemy wraps DBAPI errors in a message with a well-defined structure:
#
#   (psycopg2.errors.UniqueViolation) duplicate key value violates unique
#   constraint "dim_clients_email_key"
#   DETAIL:  Key (email)=(alice@example.com) already exists.
#   [SQL: INSERT INTO dim_clients (email) VALUES (%(email)s)]
#   [parameters: {'email': 'alice@example.com'}]
#   (Background on this error at: https://sqlalche.me/e/14/gvkj)
#
# The first line carries the exception class, the driver error code and a
# short description - safe and genuinely useful for diagnosis. Everything
# from the '[SQL: ' marker onwards is the statement text, the BIND PARAMETER
# VALUES (record contents: names, emails, ...) and a documentation link.
# Those segments are REMOVED, not regex-masked: the removal is structural,
# based on the markers the driver itself emits.

# Maximum characters kept from one error message. The useful context
# (exception class, error code, first sentence) is always at the beginning.
ERROR_MESSAGE_LIMIT = 300

# Everything from this marker to the end of the message can contain the
# executed statement and its bind parameter values.
_SQLA_SEGMENT_MARKER = "[SQL: "
# Defensive second marker: a message that only carries the parameters
# segment (unusual, but the parameters are the most sensitive part).
_SQLA_PARAMETERS_MARKER = "[parameters: "

# PostgreSQL server messages echo the offending RECORD VALUE on their
# DETAIL/CONTEXT lines (e.g. "DETAIL: Key (email)=(alice@example.com)").
_SENSITIVE_SERVER_LINES = ("DETAIL:", "CONTEXT:")

# MySQL/PyMySQL duplicate-key errors embed the offending value directly in
# the first line: (1062, "Duplicate entry 'alice@example.com' for key
# 'clients.email'"). Only the quoted value is masked; the error code and
# the constraint name stay visible. This is a targeted driver-specific
# pattern, not a broad "hide anything that looks like a secret" regex.
_MYSQL_DUPLICATE_ENTRY = re.compile(r"(Duplicate entry )'[^']*'( for key )")

# Password of a connection URL embedded in free error text (mask_dsn only
# handles a DSN that IS the whole string). Usernames stay visible.
_URL_CREDENTIALS = re.compile(r"(://[^/@\s:]+:)([^@\s/]+)(@)")

# Defense-in-depth complement to the structural removal above: record
# contents often appear as email addresses inside remaining error text
# (duplicate-key DETAIL fragments of drivers without a DETAIL: line,
# driver messages that embed values in the first line, pandas conversion
# errors, ...). Only the email VALUE is masked - never table, column or
# constraint names, which never contain an '@'.
_EMAIL_VALUE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def mask_url_password(message: str) -> str:
    """Mask the password of any connection URL inside an error message.

    Unlike :func:`mask_dsn` (which receives a DSN and is meant to display
    one), this accepts a whole error sentence and only rewrites the URLs
    it contains.
    """
    return _URL_CREDENTIALS.sub(r"\1***\3", str(message))


def sanitize_error_text(message: Any) -> str:
    """Remove the sensitive SEGMENTS of an error message, keep the context.

    Shared by the connectors, the engine, the CLI and the interface. The
    normalization is structured and conservative:

    1. everything from SQLAlchemy's ``[SQL:`` marker to the end of the
       message is removed (statement text, ``[parameters: ...]`` bind
       values, documentation link);
    2. PostgreSQL ``DETAIL:`` / ``CONTEXT:`` server-message lines are
       removed (they echo the offending record values);
    3. the value inside a MySQL ``Duplicate entry '...'`` fragment is
       masked (error code and constraint name stay visible);
    4. passwords of any connection URL inside the message are masked;
    5. as defense in depth, email-shaped record values in the remaining
       text are masked (structure-based removal stays the primary
       mechanism; this is a narrow, targeted complement).

    Exception class names, driver error codes, constraint/table names and
    the actionable description all survive. Multi-line project error
    messages (which are built by this project and already safe) keep their
    structure - nothing is collapsed or truncated here.
    """
    text = str(message)
    markers = [index for index in (text.find(_SQLA_SEGMENT_MARKER),
                                   text.find(_SQLA_PARAMETERS_MARKER))
               if index != -1]
    if markers:
        text = text[: min(markers)]
    lines = []
    for line in text.splitlines():
        stripped = line.lstrip()
        if stripped.startswith(_SENSITIVE_SERVER_LINES):
            continue
        lines.append(line)
    text = "\n".join(lines).rstrip()
    text = _MYSQL_DUPLICATE_ENTRY.sub(r"\1'***'\2", text)
    text = _EMAIL_VALUE.sub("***", text)
    return mask_url_password(text)


def sanitize_connection_error(message: str) -> str:
    """Normalize a raw database-driver error into a safe one-line message.

    Used wherever a raw SQLAlchemy/DBAPI/duckdb exception is embedded in a
    project error: :func:`sanitize_error_text` removes the sensitive
    segments, then the result is collapsed to one bounded line (log- and
    console-friendly). Exception class, driver error code and the first
    description sentence always survive.
    """
    text = " ".join(sanitize_error_text(message).split())
    if len(text) > ERROR_MESSAGE_LIMIT:
        text = text[: ERROR_MESSAGE_LIMIT - 1] + "\u2026"
    return text


def check_database_connection(dsn: str) -> dict:
    """Run one cheap ``SELECT 1`` to decide whether a database is reachable.

    Returns ``{"available": bool, "error": str | None}`` and never raises:
    one offline database must never break a page or a report. The error
    message is sanitized (no credentials).
    """
    engine = None
    try:
        engine = create_engine(dsn)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return {"available": True, "error": None}
    except SQLAlchemyError as exc:
        return {"available": False,
                "error": sanitize_connection_error(str(exc))}
    finally:
        if engine is not None:
            engine.dispose()


def inspect_database_tables(dsn: str) -> dict:
    """Return the table names of a database (read-only metadata query)."""
    engine = None
    try:
        engine = create_engine(dsn)
        return {"tables": sorted(inspect(engine).get_table_names()),
                "connected": True, "error": None}
    except SQLAlchemyError as exc:
        return {"tables": [], "connected": False,
                "error": sanitize_connection_error(str(exc))}
    finally:
        if engine is not None:
            engine.dispose()


def inspect_database_schemas(dsn: str) -> dict:
    """Schemas and their tables of a database (read-only metadata queries).

    Used by source connectors of databases that organize tables in schemas
    (PostgreSQL). Engine-internal catalogs (``information_schema``,
    ``pg_catalog``, ...) are excluded, so the explorer only offers real user
    schemas. Returns an ``error`` key instead of raising, so one offline
    database never breaks a page or a report.
    """
    engine = None
    try:
        engine = create_engine(dsn)
        inspector = inspect(engine)
        schemas = []
        for name in sorted(inspector.get_schema_names()):
            if _is_system_schema(name):
                continue
            tables = sorted(inspector.get_table_names(schema=name))
            schemas.append({"name": name, "tables": tables})
        return {"schemas": schemas, "connected": True, "error": None}
    except SQLAlchemyError as exc:
        return {"schemas": [], "connected": False,
                "error": sanitize_connection_error(str(exc))}
    finally:
        if engine is not None:
            engine.dispose()


def describe_database_table(dsn: str, table: str,
                            schema: str | None = None) -> dict:
    """Column names, types and row count of one table (read-only).

    The row count uses ``SELECT count(*)``: efficient on every engine and
    never loads the whole table into memory. Returns an ``error`` key instead
    of raising when the database is unreachable, so one offline database never
    breaks the whole page. ``schema`` selects the table's schema when the
    database has several (PostgreSQL); the default ``None`` means the
    database's default schema.

    Phase 4.1: the result also carries ``primary_key`` (the PK column names
    when the engine reports one, else an empty list) so the AI Schema
    Mapping assistant can warn about missing primary-key coverage - the
    shape stays backward compatible (only an added key).
    """
    engine = None
    try:
        engine = create_engine(dsn)
        inspector = inspect(engine)
        if not inspector.has_table(table, schema=schema):
            return {"columns": [], "record_count": None, "found": False,
                    "error": None, "primary_key": []}
        columns = [{"name": column["name"], "type": str(column["type"]),
                    "nullable": column.get("nullable")}
                   for column in inspector.get_columns(table, schema=schema)]
        try:
            pk = inspector.get_pk_constraint(table, schema=schema) or {}
            primary_key = [str(name) for name in
                           (pk.get("constrained_columns") or [])]
        except SQLAlchemyError:
            primary_key = []
        metadata = MetaData()
        target_table = Table(table, metadata, schema=schema,
                             autoload_with=engine)
        with engine.connect() as connection:
            count = connection.execute(
                sa_select(func.count()).select_from(target_table)).scalar()
        return {"columns": columns, "record_count": count, "found": True,
                "error": None, "primary_key": primary_key}
    except SQLAlchemyError as exc:
        return {"columns": [], "record_count": None, "found": False,
                "error": sanitize_connection_error(str(exc))}
    finally:
        if engine is not None:
            engine.dispose()


class _TableMissing(Exception):
    """Internal signal: the requested table does not exist (preview helpers)."""


def _read_table_preview(dsn: str, table: str, limit: int,
                        require_existing_table: bool,
                        schema: str | None = None) -> pd.DataFrame:
    """Shared core of the preview helpers: a read-only limited SELECT.

    The table is resolved through SQLAlchemy reflection and the query is
    generated by SQLAlchemy Core - there is no string interpolation and no
    way for this helper to modify any data. Raises ``_TableMissing`` (when
    ``require_existing_table`` is set) or the original ``SQLAlchemyError``;
    the callers wrap both in their own domain error with their own message.
    The engine is disposed even when the query fails. ``schema`` selects the
    table's schema when the database has several (PostgreSQL).
    """
    engine = None
    try:
        engine = create_engine(dsn)
        if require_existing_table and not inspect(engine).has_table(
                table, schema=schema):
            raise _TableMissing(table)
        metadata = MetaData()
        target_table = Table(table, metadata, schema=schema,
                             autoload_with=engine)
        with engine.connect() as connection:
            return pd.read_sql_query(
                sa_select(target_table).limit(limit), connection)
    finally:
        if engine is not None:
            engine.dispose()


def preview_database_table(dsn: str, table: str, limit: int = 10,
                           schema: str | None = None) -> pd.DataFrame:
    """Read at most ``limit`` rows of a table (read-only SELECT)."""
    try:
        return _read_table_preview(dsn, table, limit,
                                   require_existing_table=False, schema=schema)
    except SQLAlchemyError as exc:
        raise LoadError(
            f"Could not read a preview from table '{table}'.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc


def preview_table(dsn: str, table: str, limit: int = 10,
                  schema: str | None = None) -> pd.DataFrame:
    """Read the first rows of a destination table (read-only SELECT).

    Destination-side flavour of :func:`preview_database_table` (used for the
    post-load read-back): refuses a missing table with a clear message.
    ``schema`` selects the table's schema when the destination organizes
    tables in schemas (PostgreSQL, DuckDB).
    """
    try:
        return _read_table_preview(dsn, table, limit,
                                   require_existing_table=True, schema=schema)
    except _TableMissing:
        raise LoadError(f"Destination table '{table}' does not exist.") from None
    except SQLAlchemyError as exc:
        raise LoadError(
            f"Could not read a preview from destination table '{table}'.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc


class DatabaseExplorerMixin:
    """Read-only exploration methods the Data Sources page uses.

    Every database-kind source connector inherits these methods (MySQL,
    PostgreSQL, SQLite) instead of redefining them: the page always calls
    ``connector.inspect_database`` / ``inspect_schemas`` / ``describe_table``
    / ``preview_table_rows``, and every call runs the shared read-only
    SQLAlchemy helpers above. There is deliberately no write method anywhere
    in this mixin - source exploration is strictly read-only.
    """

    def inspect_database(self, dsn: str) -> dict:
        """Table names and connection status of the database."""
        return inspect_database_tables(dsn)

    def inspect_schemas(self, dsn: str) -> dict:
        """Schemas and their tables (databases that have schemas)."""
        return inspect_database_schemas(dsn)

    def describe_table(self, dsn: str, table: str,
                       schema: str | None = None) -> dict:
        """Columns, types, nullability and record count of one table."""
        return describe_database_table(dsn, table, schema=schema)

    def preview_table_rows(self, dsn: str, table: str, limit: int = 10,
                           schema: str | None = None) -> pd.DataFrame:
        """At most ``limit`` rows of one table (read-only SELECT)."""
        return preview_database_table(dsn, table, limit=limit, schema=schema)
