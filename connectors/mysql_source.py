"""Compatibility shim for :mod:`connectors.sources.mysql_source`.

The source connector moved to
``connectors/sources/mysql_source.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.mysql_source import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.sources.mysql_source import (  # noqa: F401
    Any,
    DatabaseExplorerMixin,
    ExtractError,
    ExtractionResult,
    Iterator,
    MySQLSourceConnector,
    SQLAlchemyError,
    SourceConnector,
    SourceMetadata,
    annotations,
    apply_string_columns,
    check_database_connection,
    create_engine,
    extract_database_incremental,
    extract_mysql,
    inspect_database_tables,
    iter_database_batches,
    log,
    logging,
    pd,
    preview_query_rows,
    re,
    sanitize_connection_error,
    source_tables_from_query,
    tables_from_query,
    text,
    time,
    validate_incremental_section,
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
    "MySQLSourceConnector",
    "SQLAlchemyError",
    "SourceConnector",
    "SourceMetadata",
    "annotations",
    "apply_string_columns",
    "check_database_connection",
    "create_engine",
    "extract_database_incremental",
    "extract_mysql",
    "inspect_database_tables",
    "iter_database_batches",
    "log",
    "logging",
    "pd",
    "preview_query_rows",
    "re",
    "sanitize_connection_error",
    "source_tables_from_query",
    "tables_from_query",
    "text",
    "time",
    "validate_incremental_section",
    "validate_string_columns",
):
    _FORWARD[_name] = __import__("connectors.sources.mysql_source",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
