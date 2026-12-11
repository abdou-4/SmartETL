"""PostgreSQL SOURCE connector (Phase 3.2) - read from PostgreSQL.

Important (documented in the README as well): the PostgreSQL **source** and
the PostgreSQL **destination** are two SEPARATE connector roles. They share
the same database technology, not the same configuration block - a source
reads from a table or query declared under ``pipeline.sources`` with its own
DSN (e.g. ``${POSTGRES_SOURCE_DSN}``); the destination keeps loading into
``pipeline.target``. The configured target is never assumed to be a source.

Safety model (documented, tested):

- DSNs come from environment variables (``${VAR}`` placeholders) and are
  never displayed or logged - every connection error is sanitized first;
- extraction by ``schema`` + ``table`` uses SQLAlchemy reflection, so no
  identifier is ever built by string interpolation;
- the optional explicit ``query`` is trusted PROJECT configuration written
  in config.yaml (never entered through the interface) and must be ONE
  single SELECT statement without ``SELECT *`` - validate-config rejects
  anything else before anything runs;
- every operation is read-only: the connector only runs metadata queries
  and SELECTs, never INSERT/UPDATE/DELETE/DDL.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Iterator
from typing import Any

import pandas as pd
from sqlalchemy import (MetaData, Table, create_engine, select as sa_select,
                        text)
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata, apply_string_columns,
                             validate_string_columns)
from connectors.database import (DatabaseExplorerMixin,
                                 check_database_connection,
                                 describe_database_table,
                                 extract_database_incremental,
                                 inspect_database_schemas,
                                 inspect_database_tables,
                                 iter_database_batches,
                                 is_plain_identifier,
                                 preview_query_rows, sanitize_connection_error,
                                 tables_from_query, validate_incremental_section,
                                 validate_select_query)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

DEFAULT_SCHEMA = "public"


def _query_mode_hint(exc: SQLAlchemyError) -> str:
    """Hint added to query-mode failures that look like a missing table.

    In query mode the SELECT is executed verbatim: the configured ``schema``
    applies to table mode only, so unqualified table names are resolved
    against the server ``search_path``. PostgreSQL reports a missing
    relation as SQLSTATE 42P01 ("relation ... does not exist"); the hint
    explains how to qualify the name. Drivers expose the code as ``pgcode``
    (psycopg2) or ``sqlstate`` (psycopg3); the message check keeps the hint
    working when no driver attribute is available.
    """
    sqlstate = None
    for candidate in (getattr(exc, "orig", None), exc):
        sqlstate = (getattr(candidate, "sqlstate", None)
                    or getattr(candidate, "pgcode", None))
        if sqlstate:
            break
    if sqlstate != "42P01" and "does not exist" not in str(exc):
        return ""
    return (" Hint: in query mode the SELECT runs exactly as configured - "
            "the 'schema' option applies to table mode only. Reference "
            "tables outside the server search_path by their qualified name "
            "(schema.table), e.g. " + DEFAULT_SCHEMA + ".employees.")


def extract_postgres(dsn: str, table: str | None = None,
                     schema: str | None = None,
                     query: str | None = None) -> pd.DataFrame:
    """Read the records of one PostgreSQL table or SELECT query.

    Table mode reflects the table through SQLAlchemy (safe identifier
    handling); query mode runs the validated SELECT as prepared SQL text.
    The engine is always disposed, even when the read fails, and connection
    errors are sanitized so no credential can reach a message.
    """
    if query is not None:
        what = "PostgreSQL query"
    else:
        qualified = f"{schema}.{table}" if schema else str(table)
        what = f"PostgreSQL table '{qualified}'"

    engine = None
    try:
        engine = create_engine(dsn)
        with engine.connect() as connection:
            if query is not None:
                frame = pd.read_sql_query(text(query), connection)
            else:
                metadata = MetaData()
                target_table = Table(table, metadata, schema=schema,
                                     autoload_with=engine)
                frame = pd.read_sql_query(sa_select(target_table), connection)
    except SQLAlchemyError as exc:
        hint = _query_mode_hint(exc) if query is not None else ""
        raise ExtractError(
            f"Could not read from {what}. Check the DSN, the credentials "
            f"and that the table/query exists.{hint}\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()

    log.info("Extracted %d record(s) from %s", len(frame), what)
    return frame


class PostgresSourceConnector(DatabaseExplorerMixin, SourceConnector):
    """Reads PostgreSQL tables or SELECT queries configured under sources.

    Schema discovery is supported: the Data Sources explorer lists the user
    schemas and their tables (engine catalogs are excluded). ``public`` is
    the default schema when ``schema`` is omitted - a documented behavior.
    """

    type_name = "postgres"
    display_name = "PostgreSQL"
    description = ("Read records from a PostgreSQL table (schema + table) or "
                   "from an explicit SELECT query, read-only.")
    explorer_kind = "database"
    explorer_title = "PostgreSQL database"
    supports_schemas = True
    required_options = frozenset({"dsn"})
    # Phase 3: the DSN value carries the database credentials - the
    # registry metadata marks the field as sensitive (masked input).
    sensitive_options = frozenset({"dsn"})
    # 'incremental' (Phase 3.4): watermark-based extraction; in query mode
    # the value is bound as the named parameter :watermark of the SELECT.
    # 'string_columns' (Phase A): explicit business-key conversion of the
    # read result; the source SQL and the database data are NEVER changed.
    optional_options = frozenset(
        {"schema", "table", "query", "incremental", "string_columns"})
    supports_batching = True
    supports_incremental = True
    incremental_limitation = ("scalar watermarks need unique, monotonically "
                              "increasing values - they are not change-data-capture")
    config_form = (
        {"key": "dsn", "label": "Database connection variable", "kind": "env_var",
         "help": "Name of the environment variable that holds the PostgreSQL "
                 "SOURCE DSN (stored as ${NAME}; the value stays in .env). "
                 "The destination target is never assumed to be a source."},
        {"key": "schema", "label": "Schema", "kind": "text",
         "default": "public",
         "help": "Schema of the source table (default: public). Applies to "
                 "table mode; a SELECT must qualify names itself."},
        {"key": "table", "label": "Table", "kind": "text",
         "help": "Source table to read (or configure a SELECT query instead)."},
        {"key": "query", "label": "Read-only SELECT query", "kind": "text",
         "help": "One explicit SELECT without SELECT *, validated by "
                 "validate-config. Use it instead of 'table'."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated columns to convert to text (business "
                 "identifiers). Prefer CHAR/VARCHAR/TEXT in the database; "
                 "zeros already lost in an integer column cannot be "
                 "restored. No surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        """Identifier, table/query exclusivity and SELECT-only checks."""
        errors: list[str] = []
        label = str(source.get("name", "?"))

        schema = source.get("schema")
        if schema is not None and not is_plain_identifier(schema):
            errors.append(
                f"Source '{label}': 'schema' must be a plain identifier "
                f"(letters, digits, underscores), got {schema!r}."
            )

        table = source.get("table")
        query = source.get("query")
        if table is None and query is None:
            errors.append(
                f"Source '{label}': provide 'table' (extraction by schema "
                f"and table) or 'query' (an explicit SELECT statement)."
            )
        elif table is not None and query is not None:
            errors.append(
                f"Source '{label}': provide either 'table' or 'query', "
                f"not both."
            )
        if table is not None and not is_plain_identifier(table):
            errors.append(
                f"Source '{label}': 'table' must be a plain identifier "
                f"(letters, digits, underscores), got {table!r}."
            )
        if query is not None:
            errors.extend(validate_select_query(query, label))
        errors.extend(validate_incremental_section(source, label))
        errors.extend(validate_string_columns(source))
        return errors

    def normalize_config(self, source, base_dir=None, expand=None):
        """Expand the ``${POSTGRES_SOURCE_DSN}`` placeholder; default schema."""
        normalized = dict(source)
        if expand is not None:
            normalized["dsn"] = expand(source["dsn"],
                                       f"source '{source.get('name')}'")
        normalized["schema"] = normalized.get("schema", DEFAULT_SCHEMA)
        return normalized

    def _qualified_table(self, source: dict) -> str:
        """schema.table label of the configured table (for messages)."""
        schema = source.get("schema", DEFAULT_SCHEMA)
        table = str(source.get("table", ""))
        return f"{schema}.{table}" if schema else table

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        frame = extract_postgres(
            source["dsn"],
            table=source.get("table"),
            schema=source.get("schema", DEFAULT_SCHEMA),
            query=source.get("query"),
        )
        # Phase A: the configured string-column conversion is applied by the
        # connector (the extraction function itself is unchanged).
        frame = apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location=f"the PostgreSQL data of {self._qualified_table(source)}")
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def _read_description(self, source: dict) -> str:
        """Label of what is being read (for streaming/incremental errors)."""
        if source.get("query") is not None:
            return "PostgreSQL query"
        return (f"PostgreSQL table "
                f"'{self._qualified_table(source)}'")

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        """Stream table/query rows with a server-side (named) cursor.

        The connection runs with ``stream_results=True`` (psycopg2 then uses
        a named server-side cursor) and rows are fetched with
        ``fetchmany(batch_size)`` - only one batch of rows is held in
        memory. Table mode reflects the table like the full extraction;
        query mode runs the configured SELECT verbatim (plus the bound
        ``:watermark`` parameter when incremental extraction is enabled).
        """
        incremental = source.get("incremental") or {}
        column = incremental.get("watermark_column") \
            if watermark is not None else None
        batches = iter_database_batches(
            source["dsn"], batch_size,
            description=self._read_description(source),
            query=source.get("query"), table=source.get("table"),
            schema=source.get("schema", DEFAULT_SCHEMA),
            watermark_column=column, watermark=watermark)
        for batch in batches:
            # Same conversion as the full extraction, per batch: batched
            # and non-batched results agree on identifier values/types.
            yield apply_string_columns(
                batch, source.get("string_columns"),
                label=str(source.get("name", "?")),
                location="the PostgreSQL data")

    def extract_incremental(self, source: dict,
                            watermark: Any) -> ExtractionResult:
        """Extract only the records with ``watermark_column > watermark``.

        Query mode binds the watermark as the named parameter ``:watermark``
        of the configured SELECT; table mode adds a parameterized WHERE
        clause through SQLAlchemy reflection. The result must still contain
        the watermark column, otherwise the next watermark could not be
        computed.
        """
        started = time.perf_counter()
        incremental = source["incremental"]
        column = str(incremental["watermark_column"])
        frame = extract_database_incremental(
            source["dsn"], description=self._read_description(source),
            query=source.get("query"), table=source.get("table"),
            schema=source.get("schema", DEFAULT_SCHEMA),
            watermark_column=column, watermark=watermark)
        frame = apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location="the PostgreSQL data")
        if column not in frame.columns:
            raise ExtractError(
                f"Incremental extraction needs the watermark column "
                f"'{column}' in the result of source "
                f"'{source.get('name', '?')}' - select the column (or point "
                f"'watermark_column' at an existing one) so the next "
                f"watermark can be computed.")
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def test_connection(self, source: dict) -> dict:
        """One cheap round-trip to the database (no data is read)."""
        return check_database_connection(source["dsn"])

    def get_metadata(self, source: dict) -> SourceMetadata:
        """Connection status, schemas, tables and table schema (no data rows).

        In table mode the columns, types, nullability and record count of the
        CONFIGURED table come from ``SELECT count(*)`` and the SQLAlchemy
        inspector - never from loading the table. In query mode the columns
        are not reported (running the query just to describe it could be
        expensive; the explorer shows the result after a preview instead).
        DSNs and credentials never appear in any returned value.
        """
        query = str(source.get("query", "") or "")
        table = source.get("table")
        schema = source.get("schema", DEFAULT_SCHEMA)
        extra: dict = {
            "schema": schema,
            "query": query,
            "etl_tables": self.explorer_etl_tables(source),
        }
        if table:
            extra["table"] = str(table)

        inspection = inspect_database_schemas(source["dsn"])
        available = bool(inspection.get("connected"))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=available,
            error=inspection.get("error"),
            extra=extra,
        )
        if not available:
            return metadata

        metadata.extra["schemas"] = [entry["name"]
                                     for entry in inspection.get("schemas", [])]
        tables_of_schema = next(
            (entry["tables"] for entry in inspection.get("schemas", [])
             if entry["name"] == schema),
            None,
        )
        if tables_of_schema is not None:
            metadata.extra["tables"] = tables_of_schema

        if table:
            description = describe_database_table(source["dsn"], str(table),
                                                  schema=schema)
            if description["error"]:
                metadata.error = description["error"]
                return metadata
            if description["found"]:
                metadata.columns = [column["name"]
                                    for column in description["columns"]]
                metadata.dtypes = [column["type"]
                                   for column in description["columns"]]
                metadata.record_count = description["record_count"]
                metadata.extra["column_details"] = description["columns"]
            else:
                metadata.error = (
                    f"Table '{self._qualified_table(source)}' does not exist "
                    f"in this database."
                )
                metadata.available = False
        return metadata

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """At most ``limit`` records of the source (read-only).

        Table mode generates a limited SELECT through SQLAlchemy reflection -
        never a full table read just for a preview. Query mode pushes the
        row limit INTO the database (``SELECT * FROM (<query>) AS
        smartetl_preview LIMIT n``) instead of fetching the whole result;
        full extraction still runs the configured query unchanged.
        """
        if source.get("query") is not None:
            frame = preview_query_rows(source["dsn"], source["query"],
                                       limit=limit)
            return apply_string_columns(
                frame, source.get("string_columns"),
                label=str(source.get("name", "?")),
                location="the PostgreSQL data")
        frame = self.preview_table_rows(
            source["dsn"], str(source["table"]), limit=limit,
            schema=source.get("schema", DEFAULT_SCHEMA))
        return apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location="the PostgreSQL data")

    # ---- Data Sources explorer contract ---------------------------------- #

    def explorer_resource(self, source, base_dir=None, expand=None):
        """Expanded source DSN, or None when the variable is not set."""
        raw = source.get("raw_dsn") or source.get("dsn")
        if not raw:
            return None
        if expand is None:
            return str(raw)
        try:
            expanded = expand(raw, "source dsn")
        except Exception:                    # missing ${VAR}: explorer shows it
            return None
        return str(expanded) if expanded else None

    def explorer_etl_tables(self, source: dict) -> list[str]:
        """The configured table, or the tables of the configured query."""
        if source.get("table"):
            return [str(source["table"])]
        return tables_from_query(str(source.get("query", "")))

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw PostgreSQL source (no secrets)."""
        display = {"raw_dsn": str(source.get("dsn", "")),
                   "schema": str(source.get("schema", DEFAULT_SCHEMA))}
        if source.get("table") is not None:
            display["table"] = str(source["table"])
        if source.get("query") is not None:
            display["query"] = str(source["query"])
        return display

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """Description lines for ``validate-config`` (DSN always masked)."""
        lines = [f"  - {source.get('name')} (postgres): "
                 f"{mask_dsn(str(source.get('dsn', '')))}"]
        if source.get("table"):
            lines.append(f"      table: {self._qualified_table(source)}")
        if source.get("query"):
            lines.append(f"      query: {source.get('query', '')}")
        return lines
