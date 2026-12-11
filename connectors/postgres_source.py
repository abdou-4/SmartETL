"""Compatibility shim for :mod:`connectors.sources.postgres_source`.

The source connector moved to
``connectors/sources/postgres_source.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.postgres_source import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.sources.postgres_source import (  # noqa: F401
    Any,
    DEFAULT_SCHEMA,
    DatabaseExplorerMixin,
    ExtractError,
    ExtractionResult,
    Iterator,
    MetaData,
    PostgresSourceConnector,
    SQLAlchemyError,
    SourceConnector,
    SourceMetadata,
    Table,
    _query_mode_hint,
    annotations,
    apply_string_columns,
    check_database_connection,
    create_engine,
    describe_database_table,
    extract_database_incremental,
    extract_postgres,
    inspect_database_schemas,
    inspect_database_tables,
    is_plain_identifier,
    iter_database_batches,
    log,
    logging,
    pd,
    preview_query_rows,
    re,
    sa_select,
    sanitize_connection_error,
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
    "DEFAULT_SCHEMA",
    "DatabaseExplorerMixin",
    "ExtractError",
    "ExtractionResult",
    "Iterator",
    "MetaData",
    "PostgresSourceConnector",
    "SQLAlchemyError",
    "SourceConnector",
    "SourceMetadata",
    "Table",
    "_query_mode_hint",
    "annotations",
    "apply_string_columns",
    "check_database_connection",
    "create_engine",
    "describe_database_table",
    "extract_database_incremental",
    "extract_postgres",
    "inspect_database_schemas",
    "inspect_database_tables",
    "is_plain_identifier",
    "iter_database_batches",
    "log",
    "logging",
    "pd",
    "preview_query_rows",
    "re",
    "sa_select",
    "sanitize_connection_error",
    "tables_from_query",
    "text",
    "time",
    "validate_incremental_section",
    "validate_select_query",
    "validate_string_columns",
):
    _FORWARD[_name] = __import__("connectors.sources.postgres_source",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
