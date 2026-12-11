"""SQLite source connector (Phase 3.2) - read-only access to a local .db file.

Safety model (documented, tested):

- the SQLAlchemy URL always carries ``mode=ro`` (SQLite URI mode,
  ``uri=true``): the driver opens the file READ-ONLY, so the connector can
  never create, modify or delete anything in the source database. A missing
  database file raises an error instead of being silently created as an
  empty database - and the connector additionally refuses a missing file
  with its own clear message before any driver call;
- the optional explicit ``query`` is trusted PROJECT configuration (written
  in config.yaml, never entered through the interface) and must be ONE
  single SELECT statement without ``SELECT *``;
- table extraction uses SQLAlchemy reflection (safe identifier handling);
  every operation only runs metadata queries and SELECTs;
- connections are per-call engines, always disposed - no global state.

The file extension must be one of ``.db`` / ``.sqlite`` / ``.sqlite3`` so a
misconfigured path (e.g. a CSV) is rejected at configuration time instead of
failing somewhere in the driver.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import (MetaData, Table, bindparam, create_engine,
                        select as sa_select, text)
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata, apply_string_columns,
                             resolve_config_path, validate_string_columns)
from connectors.database import (DatabaseExplorerMixin,
                                 check_database_connection,
                                 describe_database_table,
                                 inspect_database_tables,
                                 is_plain_identifier,
                                 preview_query_rows, sanitize_connection_error,
                                 tables_from_query, validate_incremental_section,
                                 validate_select_query)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

SUPPORTED_EXTENSIONS = frozenset({".db", ".sqlite", ".sqlite3"})


def check_extension(path: Path) -> None:
    """Reject files whose extension is not a documented SQLite one."""
    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
        supported = ", ".join(sorted(SUPPORTED_EXTENSIONS))
        raise ExtractError(
            f"Unsupported SQLite file extension: {path.name}. The SQLite "
            f"connector reads {supported} database files."
        )


def sqlite_read_only_dsn(path: str | Path) -> str:
    """SQLAlchemy URL that opens the SQLite file in READ-ONLY mode.

    ``file:...?mode=ro`` + ``uri=true`` is the SQLite URI form of "open an
    existing database for reading only". The path must be absolute (the
    connectors resolve relative paths against the configuration directory
    before calling this), because a relative ``file:`` URI would be resolved
    against the process working directory.
    """
    absolute = Path(path).resolve()
    return f"sqlite:///file:{absolute}?mode=ro&uri=true"


def _open_read_only(path: str | Path):
    """Return a read-only engine for an EXISTING database file.

    Raises :class:`ExtractError` for a missing file (the connector refuses
    to even call the driver, so no empty database can ever be created) and
    wraps driver errors for an invalid database file.
    """
    db_path = Path(path)
    check_extension(db_path)
    if not db_path.is_file():
        raise ExtractError(
            f"SQLite database file not found: {db_path}. Relative paths are "
            f"resolved against the directory of the configuration file. "
            f"The connector never creates a database file."
        )
    return create_engine(sqlite_read_only_dsn(db_path))


def extract_sqlite(path: str | Path, table: str | None = None,
                   query: str | None = None) -> pd.DataFrame:
    """Read the records of one SQLite table or SELECT query (read-only)."""
    engine = _open_read_only(path)
    if query is not None:
        what = "SQLite query"
    else:
        what = f"SQLite table '{table}'"
    try:
        with engine.connect() as connection:
            if query is not None:
                frame = pd.read_sql_query(text(query), connection)
            else:
                metadata = MetaData()
                target_table = Table(table, metadata, autoload_with=engine)
                frame = pd.read_sql_query(sa_select(target_table), connection)
    except SQLAlchemyError as exc:
        raise ExtractError(
            f"Could not read from {what}. Check the table/query configuration.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        engine.dispose()

    log.info("Extracted %d record(s) from %s", len(frame), what)
    return frame


def _sqlite_statement(engine, query: str | None, table: str | None,
                      watermark_column: str | None, watermark: Any):
    """Statement for one read-only read, optionally watermark-filtered.

    Query mode returns ``text(query)`` (the ``:watermark`` value stays a
    bound parameter); table mode reflects the table and adds a
    parameterized ``WHERE column > :watermark`` when configured.
    """
    if query is not None:
        return text(query)
    metadata = MetaData()
    target_table = Table(str(table), metadata, autoload_with=engine)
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


def _sqlite_batches_from_engine(engine, batch_size: int, *, description: str,
                                query: str | None = None,
                                table: str | None = None,
                                watermark_column: str | None = None,
                                watermark: Any = None) -> Iterator[pd.DataFrame]:
    """Yield bounded batches from the read-only engine (fetchmany)."""
    try:
        with engine.connect().execution_options(stream_results=True) as connection:
            statement = _sqlite_statement(engine, query, table,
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
                        # Empty source: one empty batch with the columns.
                        yield pd.DataFrame(columns=columns)
                    break
                emitted += len(rows)
                yield pd.DataFrame(rows, columns=columns)
    except SQLAlchemyError as exc:
        raise ExtractError(
            f"Could not read from {description}. Check the table/query "
            f"configuration.\n"
            f"Original error: {sanitize_connection_error(str(exc))}"
        ) from exc


class SqliteSourceConnector(DatabaseExplorerMixin, SourceConnector):
    """Reads local SQLite database files configured with ``path`` + ``table``.

    Access is read-only in the strictest sense: the file is opened with
    SQLite URI ``mode=ro``, the connector has no write method at all, and a
    missing database file is reported instead of being created empty.
    """

    type_name = "sqlite"
    display_name = "SQLite"
    description = ("Read records from a local SQLite database file "
                   "(.db / .sqlite), opened strictly read-only.")
    explorer_kind = "database"
    explorer_title = "SQLite database"
    required_options = frozenset({"path"})
    # 'incremental' (Phase 3.4): watermark-based extraction; in query mode
    # the value is bound as the named parameter :watermark of the SELECT.
    # 'string_columns' (Phase A): explicit business-key conversion of the
    # read result; the source SQL and the database data are NEVER changed.
    optional_options = frozenset(
        {"table", "query", "incremental", "string_columns"})
    supports_batching = True
    supports_incremental = True
    incremental_limitation = ("scalar watermarks need unique, monotonically "
                              "increasing values - they are not change-data-capture")
    config_form = (
        {"key": "path", "label": "Database file path", "kind": "path",
         "help": "SQLite database file (.db / .sqlite / .sqlite3), opened "
                 "strictly read-only; relative paths resolve against the "
                 "config file."},
        {"key": "table", "label": "Table", "kind": "text",
         "help": "Table to read (or configure a SELECT query instead)."},
        {"key": "query", "label": "Read-only SELECT query", "kind": "text",
         "help": "One explicit SELECT without SELECT *, validated by "
                 "validate-config. Use it instead of 'table'."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated columns to convert to text (business "
                 "identifiers). Prefer TEXT columns in the database; zeros "
                 "already lost in an INTEGER column cannot be restored. No "
                 "surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        """Extension, table/query exclusivity and SELECT-only checks."""
        errors: list[str] = []
        label = str(source.get("name", "?"))

        suffix = Path(str(source.get("path", ""))).suffix.lower()
        if suffix and suffix not in SUPPORTED_EXTENSIONS:
            supported = ", ".join(sorted(SUPPORTED_EXTENSIONS))
            errors.append(
                f"Source '{label}': unsupported SQLite file extension "
                f"{suffix!r}. Supported: {supported}."
            )

        table = source.get("table")
        query = source.get("query")
        if table is None and query is None:
            errors.append(
                f"Source '{label}': provide 'table' (extract a whole table) "
                f"or 'query' (an explicit SELECT statement)."
            )
        elif table is not None and query is not None:
            errors.append(
                f"Source '{label}': provide either 'table' or 'query', "
                f"not both."
            )

        if table is not None and not is_plain_identifier(table):
            # SQLite technically allows more characters in table names; the
            # connector keeps it strict and predictable: plain identifiers
            # only (no quoting, no attached-database prefixes).
            errors.append(
                f"Source '{label}': 'table' must be a plain table name "
                f"(letters, digits, underscores), got {table!r}."
            )
        if query is not None:
            errors.extend(validate_select_query(query, label))
        errors.extend(validate_incremental_section(source, label))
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
        frame = extract_sqlite(source["path"], table=source.get("table"),
                               query=source.get("query"))
        # Phase A: the configured string-column conversion is applied by the
        # connector (the extraction function itself is unchanged).
        frame = apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location=f"the SQLite data of {source.get('table') or 'the query'}")
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        """Stream table/query rows with bounded ``fetchmany`` batches.

        The read-only engine (URI ``mode=ro`` - never creates or writes
        anything) fetches at most ``batch_size`` rows per step, so only one
        batch of rows is held in memory. Table mode reflects the table like
        the full extraction; query mode runs the configured SELECT verbatim
        (plus the bound ``:watermark`` parameter when incremental
        extraction is enabled).
        """
        engine = _open_read_only(source["path"])
        incremental = source.get("incremental") or {}
        column = incremental.get("watermark_column") \
            if watermark is not None else None
        description = ("SQLite query" if source.get("query") is not None
                       else f"SQLite table '{source.get('table')}'")
        try:
            batches = _sqlite_batches_from_engine(
                engine, batch_size, description=description,
                query=source.get("query"), table=source.get("table"),
                watermark_column=column, watermark=watermark)
            for batch in batches:
                # Same conversion as the full extraction, per batch:
                # batched and non-batched results agree on identifiers.
                yield apply_string_columns(
                    batch, source.get("string_columns"),
                    label=str(source.get("name", "?")),
                    location=f"the SQLite data of {description}")
        finally:
            engine.dispose()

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
        description = ("SQLite query" if source.get("query") is not None
                       else f"SQLite table '{source.get('table')}'")
        engine = _open_read_only(source["path"])
        try:
            with engine.connect() as connection:
                statement = _sqlite_statement(engine, source.get("query"),
                                              source.get("table"), column,
                                              watermark)
                frame = pd.read_sql_query(
                    statement, connection,
                    params={"watermark": watermark}
                    if (column is not None and watermark is not None)
                    else None)
        except SQLAlchemyError as exc:
            raise ExtractError(
                f"Could not read from {description}. Check the table/query "
                f"configuration.\n"
                f"Original error: {sanitize_connection_error(str(exc))}"
            ) from exc
        finally:
            engine.dispose()
        frame = apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location=f"the SQLite data of {description}")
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
        """File exists and is an openable, readable SQLite database."""
        metadata = self.get_metadata(source)
        return {"available": metadata.available, "error": metadata.error}

    def get_metadata(self, source: dict) -> SourceMetadata:
        """File status, table list and the configured table's schema.

        The database is opened read-only; nothing is created or modified.
        An invalid (non-SQLite) file is reported as an unavailable source
        with a clear error instead of raising.
        """
        db_path = Path(str(source.get("path", "")))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=False,
            extra={"file_name": db_path.name, "location": str(db_path),
                   "etl_tables": self.explorer_etl_tables(source)},
        )
        if source.get("table"):
            metadata.extra["table"] = str(source["table"])
        if source.get("query"):
            metadata.extra["query"] = str(source["query"])

        if not db_path.is_file():
            metadata.error = (
                f"Database file not found: {db_path.name}. Relative paths "
                f"are resolved against the config.yaml directory. The "
                f"connector never creates a database file."
            )
            return metadata

        try:
            dsn = sqlite_read_only_dsn(db_path)
            inspection = inspect_database_tables(dsn)
        except ExtractError as exc:          # unsupported extension etc.
            metadata.error = str(exc)
            return metadata

        if not inspection.get("connected"):
            raw_error = str(inspection.get("error") or "")
            metadata.error = (
                f"Could not open {db_path.name} as a SQLite database "
                f"(read-only). {raw_error}"
            )
            return metadata

        metadata.available = True
        metadata.extra["tables"] = list(inspection.get("tables", []))

        if source.get("table"):
            description = describe_database_table(
                dsn, str(source["table"]))
            if description["error"]:
                metadata.error = description["error"]
                metadata.available = False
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
                    f"Table '{source['table']}' does not exist in this "
                    f"database."
                )
                metadata.available = False
        return metadata

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """At most ``limit`` records of the source (read-only).

        Table mode generates a limited SELECT through SQLAlchemy reflection -
        never a full table read just for a preview. Query mode pushes the
        row limit INTO the database (``SELECT * FROM (<query>) AS
        smartetl_preview LIMIT n``); full extraction still runs the
        configured query unchanged.
        """
        if source.get("query") is not None:
            frame = preview_query_rows(sqlite_read_only_dsn(source["path"]),
                                       source["query"], limit=limit)
            return apply_string_columns(
                frame, source.get("string_columns"),
                label=str(source.get("name", "?")),
                location="the SQLite query result")
        frame = self.preview_table_rows(
            sqlite_read_only_dsn(source["path"]), str(source["table"]),
            limit=limit)
        return apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location=f"the SQLite table '{source.get('table')}'")

    # ---- Data Sources explorer contract ---------------------------------- #

    def explorer_resource(self, source, base_dir=None, expand=None):
        """Read-only DSN of the configured file (never displayed)."""
        path = resolve_config_path(source.get("path"), base_dir)
        if not Path(path).is_file():
            return None                      # inspection shows the real error
        return sqlite_read_only_dsn(path)

    def explorer_etl_tables(self, source: dict) -> list[str]:
        """The configured table, or the tables of the configured query."""
        if source.get("table"):
            return [str(source["table"])]
        return tables_from_query(str(source.get("query", "")))

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw SQLite source (no secrets)."""
        display = {
            "file_name": Path(str(source.get("path", ""))).name,
            "path": str(source.get("path", "")),
        }
        if source.get("table") is not None:
            display["table"] = str(source["table"])
        if source.get("query") is not None:
            display["query"] = str(source["query"])
        return display

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """Description lines for ``validate-config``."""
        lines = [f"  - {source.get('name')} (sqlite): {source.get('path')} "
                 f"[read-only]"]
        if source.get("table"):
            lines.append(f"      table: {source.get('table')}")
        if source.get("query"):
            lines.append(f"      query: {source.get('query', '')}")
        return lines
