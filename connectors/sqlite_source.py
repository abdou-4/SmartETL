"""Compatibility shim for :mod:`connectors.sources.sqlite_source`.

The source connector moved to
``connectors/sources/sqlite_source.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.sqlite_source import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.sources.sqlite_source import (  # noqa: F401
    Any,
    DatabaseExplorerMixin,
    ExtractError,
    ExtractionResult,
    Iterator,
    MetaData,
    Path,
    SQLAlchemyError,
    SUPPORTED_EXTENSIONS,
    SourceConnector,
    SourceMetadata,
    SqliteSourceConnector,
    Table,
    _open_read_only,
    _sqlite_batches_from_engine,
    _sqlite_statement,
    annotations,
    apply_string_columns,
    bindparam,
    check_database_connection,
    check_extension,
    create_engine,
    describe_database_table,
    extract_sqlite,
    inspect_database_tables,
    is_plain_identifier,
    log,
    logging,
    pd,
    preview_query_rows,
    resolve_config_path,
    sa_select,
    sanitize_connection_error,
    sqlite_read_only_dsn,
    tables_from_query,
    text,
    time,
    validate_incremental_section,
    validate_select_query,
    validate_string_columns,
)

# Assignments on this shim (the historical test-patching pattern,
# e.g. monkeypatch.setattr(connectors.postgres_source, ...) are
# forwarded to the module that owns the name now.
import sys as _sys
from types import ModuleType as _ModuleType

_FORWARD: dict = {}
for _name in (
    "Any",
    "DatabaseExplorerMixin",
    "ExtractError",
    "ExtractionResult",
    "Iterator",
    "MetaData",
    "Path",
    "SQLAlchemyError",
    "SUPPORTED_EXTENSIONS",
    "SourceConnector",
    "SourceMetadata",
    "SqliteSourceConnector",
    "Table",
    "_open_read_only",
    "_sqlite_batches_from_engine",
    "_sqlite_statement",
    "annotations",
    "apply_string_columns",
    "bindparam",
    "check_database_connection",
    "check_extension",
    "create_engine",
    "describe_database_table",
    "extract_sqlite",
    "inspect_database_tables",
    "is_plain_identifier",
    "log",
    "logging",
    "pd",
    "preview_query_rows",
    "resolve_config_path",
    "sa_select",
    "sanitize_connection_error",
    "sqlite_read_only_dsn",
    "tables_from_query",
    "text",
    "time",
    "validate_incremental_section",
    "validate_select_query",
    "validate_string_columns",
):
    _FORWARD[_name] = __import__("connectors.sources.sqlite_source",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
