"""Compatibility shim for :mod:`connectors.destinations.postgres_target`.

The destination connector moved to
``connectors/destinations/postgres_target.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.postgres_target import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.destinations.postgres_target import (  # noqa: F401
    Any,
    ConfigError,
    DEFAULT_LOAD_MODE,
    DEFAULT_SCHEMA,
    DUPLICATE_KEY_POLICIES,
    DestinationConnector,
    Iterable,
    LoadError,
    LoadResult,
    MetaData,
    PostgresDestinationConnector,
    SQLAlchemyError,
    Table,
    _ensure_schema,
    _native_rows,
    _rename_for_target,
    _upsert_statement,
    annotations,
    chain,
    check_database_connection,
    count_existing_keys,
    create_engine,
    dedupe_by_policy,
    describe_database_table,
    frame_key_tuples,
    func,
    inspect,
    inspect_database_schemas,
    inspect_database_tables,
    is_plain_identifier,
    load_postgres,
    load_postgres_batches,
    load_postgres_refresh,
    log,
    logging,
    native_rows,
    normalize_key_columns,
    pd,
    pg_insert,
    preview_table,
    qualified_name,
    require_unique_keys,
    sa_delete,
    sa_insert,
    sa_select,
    sanitize_connection_error,
    text,
    time,
    validate_stream_columns,
)

# Assignments on this shim (the historical test-patching pattern,
# e.g. monkeypatch.setattr(connectors.postgres_source, ...) are
# forwarded to the module that owns the name now.
import sys as _sys
from types import ModuleType as _ModuleType

_FORWARD: dict = {}
for _name in (
    "Any",
    "ConfigError",
    "DEFAULT_LOAD_MODE",
    "DEFAULT_SCHEMA",
    "DUPLICATE_KEY_POLICIES",
    "DestinationConnector",
    "Iterable",
    "LoadError",
    "LoadResult",
    "MetaData",
    "PostgresDestinationConnector",
    "SQLAlchemyError",
    "Table",
    "_ensure_schema",
    "_native_rows",
    "_rename_for_target",
    "_upsert_statement",
    "annotations",
    "chain",
    "check_database_connection",
    "count_existing_keys",
    "create_engine",
    "dedupe_by_policy",
    "describe_database_table",
    "frame_key_tuples",
    "func",
    "inspect",
    "inspect_database_schemas",
    "inspect_database_tables",
    "is_plain_identifier",
    "load_postgres",
    "load_postgres_batches",
    "load_postgres_refresh",
    "log",
    "logging",
    "native_rows",
    "normalize_key_columns",
    "pd",
    "pg_insert",
    "preview_table",
    "qualified_name",
    "require_unique_keys",
    "sa_delete",
    "sa_insert",
    "sa_select",
    "sanitize_connection_error",
    "text",
    "time",
    "validate_stream_columns",
):
    _FORWARD[_name] = __import__("connectors.destinations.postgres_target",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
