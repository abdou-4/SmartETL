"""MySQL source connector (Phase 3.1, shared helpers hoisted in Phase 3.2).

The extraction code is the working Phase 1 implementation, moved unchanged
from ``etl.py``: same SQLAlchemy engine handling (always disposed, even on
failure), same error messages, same logging. The connector adds the common
contract around it (validation, availability, metadata, preview).

Phase 3.2: the read-only database-exploration methods the Data Sources page
uses (``inspect_database``, ``describe_table``, ``preview_table_rows``) are
inherited from the shared :class:`DatabaseExplorerMixin`, and the query-table
parser moved to ``connectors.database`` as ``tables_from_query`` (this module
keeps the ``source_tables_from_query`` name as an alias, so existing callers
keep working unchanged).
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Iterator
from typing import Any

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from connectors.base import (ExtractionResult, ExtractError, SourceConnector,
                             SourceMetadata, apply_string_columns,
                             validate_string_columns)
from connectors.database import (DatabaseExplorerMixin,
                                 check_database_connection,
                                 inspect_database_tables, iter_database_batches,
                                 preview_query_rows,
                                 extract_database_incremental,
                                 tables_from_query,
                                 validate_incremental_section,
                                 sanitize_connection_error)

# Same named logger as the engine: setup_logging() in etl.py configures the
# handlers once, so connector log lines land in the same log file and console.
log = logging.getLogger("smartetl")

# Historical name of the shared FROM/JOIN table parser (see module docstring).
source_tables_from_query = tables_from_query


def extract_mysql(dsn: str, query: str) -> pd.DataFrame:
    """Run an explicit SELECT query on MySQL and return the rows as a DataFrame.

    The engine is always disposed, even when the query fails, so no connection
    is left open.
    """
    engine = None
    try:
        engine = create_engine(dsn)
        with engine.connect() as connection:
            frame = pd.read_sql_query(text(query), connection)
    except SQLAlchemyError as exc:
        raise ExtractError(
            f"MySQL query failed. Check the DSN, the credentials and that the "
            f"database is reachable.\nOriginal error: "
            f"{sanitize_connection_error(str(exc))}"
        ) from exc
    finally:
        if engine is not None:
            engine.dispose()

    log.info("Extracted %d record(s) from MySQL query", len(frame))
    return frame


class MySQLSourceConnector(DatabaseExplorerMixin, SourceConnector):
    """Reads MySQL databases configured with a DSN and a SELECT query.

    The read-only exploration methods of the Data Sources page
    (``inspect_database``, ``describe_table``, ``preview_table_rows``) come
    from the shared :class:`DatabaseExplorerMixin` - one implementation for
    every database connector, no second connection layer in the interface.
    """

    type_name = "mysql"
    display_name = "MySQL"
    description = ("Extract structured records from your MySQL database using "
                   "the configured SQL query.")
    explorer_kind = "database"
    explorer_title = "MySQL database"
    required_options = frozenset({"dsn", "query"})
    # Phase 3: the DSN value carries the database credentials - the
    # registry metadata marks the field as sensitive (masked input).
    sensitive_options = frozenset({"dsn"})
    # 'incremental' (Phase 3.4): watermark-based extraction with the value
    # bound as the named parameter :watermark of the configured SELECT.
    # 'string_columns' (Phase A): explicit business-key conversion of the
    # query result; the source SQL and the database data are NEVER changed.
    optional_options: frozenset[str] = frozenset(
        {"incremental", "string_columns"})
    supports_batching = True
    supports_incremental = True
    incremental_limitation = ("scalar watermarks need unique, monotonically "
                              "increasing values - they are not change-data-capture")
    config_form = (
        {"key": "dsn", "label": "Database connection variable", "kind": "env_var",
         "help": "Name of the environment variable that holds the MySQL DSN "
                 "(stored as ${NAME}; the value stays in .env)."},
        {"key": "query", "label": "Read-only SELECT query", "kind": "text",
         "help": "One explicit SELECT without SELECT *. It is validated by "
                 "validate-config and never accepted from the interface at "
                 "runtime."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-selected columns of the result to convert to text "
                 "(business identifiers). Prefer CHAR/VARCHAR in the "
                 "database; zeros already lost in an INT column cannot be "
                 "restored. No surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        """The query must be a SELECT and must never use 'SELECT *'."""
        errors: list[str] = []
        label = str(source.get("name", "?"))
        query = source.get("query")
        if isinstance(query, str):
            if not query.strip().lower().startswith("select"):
                errors.append(
                    f"Source '{label}': the query must be a SELECT statement, "
                    f"got: {query.strip()[:60]!r}."
                )
            if re.search(r"\bselect\s+\*", query, flags=re.IGNORECASE):
                errors.append(
                    f"Source '{label}': 'SELECT *' is not allowed, list the "
                    f"columns explicitly (see README)."
                )
        errors.extend(validate_incremental_section(source, label))
        errors.extend(validate_string_columns(source))
        return errors

    def normalize_config(self, source, base_dir=None, expand=None):
        """Expand the ``${MYSQL_DSN}`` style placeholder of the DSN."""
        normalized = dict(source)
        if expand is not None:
            normalized["dsn"] = expand(source["dsn"],
                                       f"source '{source.get('name')}'")
        return normalized

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        frame = extract_mysql(source["dsn"], source["query"])
        # Phase A: the configured string-column conversion is applied by the
        # connector (the extraction function itself is unchanged).
        frame = apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location="the MySQL query result")
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
        )

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        """Stream the query result with a server-side (streaming) cursor.

        The connection runs with ``stream_results=True`` (pymysql then uses
        its SSCursor) and rows are fetched with ``fetchmany(batch_size)`` -
        only one batch of rows is held in memory. The configured query is
        executed VERBATIM (plus the bound ``:watermark`` parameter when
        incremental extraction is enabled), exactly like the full
        extraction.
        """
        incremental = source.get("incremental") or {}
        column = incremental.get("watermark_column") \
            if watermark is not None else None
        batches = iter_database_batches(
            source["dsn"], batch_size, description="MySQL query",
            query=source["query"], watermark_column=column,
            watermark=watermark)
        for batch in batches:
            # Same conversion as the full extraction, per batch: batched
            # and non-batched results agree on identifier values/types.
            yield apply_string_columns(
                batch, source.get("string_columns"),
                label=str(source.get("name", "?")),
                location="the MySQL query result")

    def extract_incremental(self, source: dict, watermark: Any) -> ExtractionResult:
        """Extract only the records with ``watermark_column > watermark``.

        The watermark is bound as the named parameter ``:watermark`` of the
        configured SELECT (SQLAlchemy bound parameters - never string
        concatenation). The result must still contain the watermark column,
        otherwise the next watermark could not be computed.
        """
        started = time.perf_counter()
        incremental = source["incremental"]
        column = str(incremental["watermark_column"])
        frame = extract_database_incremental(
            source["dsn"], description="MySQL query", query=source["query"],
            watermark_column=column, watermark=watermark)
        frame = apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location="the MySQL query result")
        if column not in frame.columns:
            raise ExtractError(
                f"Incremental extraction needs the watermark column "
                f"'{column}' in the query result of source "
                f"'{source.get('name', '?')}' - add it to the SELECT so the "
                f"next watermark can be computed.")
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
        """Database status, table list and the tables of the query (no data).

        The engine and the interface can render without any credential in
        the output: only names and statuses are reported, never a DSN.
        """
        query = str(source.get("query", ""))
        extra: dict = {"query": query,
                       "query_tables": source_tables_from_query(query)}
        inspection = inspect_database_tables(source["dsn"])
        available = bool(inspection.get("connected"))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=available,
            error=inspection.get("error"),
            extra=extra,
        )
        if available:
            metadata.extra["tables"] = list(inspection.get("tables", []))
        return metadata

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        """First records of the configured query (read-only SELECT).

        Phase 3.3: the row limit is pushed INTO the database
        (``SELECT * FROM (<query>) AS smartetl_preview LIMIT n``), so a
        preview no longer fetches the full result before truncating it in
        pandas. Full extraction still runs the configured query unchanged.
        The SAME string-column rules as the extraction apply.
        """
        frame = preview_query_rows(source["dsn"], source["query"],
                                   limit=limit)
        return apply_string_columns(
            frame, source.get("string_columns"),
            label=str(source.get("name", "?")),
            location="the MySQL query result")

    # ---- Data Sources explorer contract ---------------------------------- #

    def explorer_resource(self, source, base_dir=None, expand=None):
        """Expanded MySQL DSN, or None when the variable is not set."""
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
        """Tables read by the configured SELECT query (FROM / JOIN clauses)."""
        return tables_from_query(str(source.get("query", "")))

    def describe_for_display(self, source: dict) -> dict:
        """Keys the interface shows for a raw MySQL source (DSN stays raw)."""
        return {
            "query": str(source.get("query", "")),
            "raw_dsn": str(source.get("dsn", "")),
        }

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        """Description lines for ``validate-config`` (DSN always masked)."""
        return [
            f"  - {source.get('name')} (mysql): "
            f"{mask_dsn(str(source.get('dsn', '')))}",
            f"      query: {source.get('query', '')}",
        ]
