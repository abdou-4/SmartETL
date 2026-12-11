"""Compatibility shim for :mod:`connectors.destinations.duckdb_target`.

The destination connector moved to
``connectors/destinations/duckdb_target.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.duckdb_target import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.destinations.duckdb_target import (  # noqa: F401
    Any,
    ConfigError,
    DEFAULT_SCHEMA,
    DUPLICATE_KEY_POLICIES,
    DestinationConnector,
    DuckDbDestinationConnector,
    Iterable,
    LoadError,
    LoadResult,
    Path,
    SUPPORTED_SUFFIXES,
    _IDENTIFIER_PATTERN,
    _KEY_CHUNK,
    _SYSTEM_SCHEMAS,
    _import_duckdb,
    _qualified,
    _quote,
    _quote_column,
    annotations,
    chain,
    dedupe_by_policy,
    frame_key_tuples,
    is_plain_identifier,
    log,
    logging,
    parent_chain_problem,
    pd,
    re,
    resolve_config_path,
    sanitize_connection_error,
    time,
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
    "DEFAULT_SCHEMA",
    "DUPLICATE_KEY_POLICIES",
    "DestinationConnector",
    "DuckDbDestinationConnector",
    "Iterable",
    "LoadError",
    "LoadResult",
    "Path",
    "SUPPORTED_SUFFIXES",
    "_IDENTIFIER_PATTERN",
    "_KEY_CHUNK",
    "_SYSTEM_SCHEMAS",
    "_import_duckdb",
    "_qualified",
    "_quote",
    "_quote_column",
    "annotations",
    "chain",
    "dedupe_by_policy",
    "frame_key_tuples",
    "is_plain_identifier",
    "log",
    "logging",
    "parent_chain_problem",
    "pd",
    "re",
    "resolve_config_path",
    "sanitize_connection_error",
    "time",
):
    _FORWARD[_name] = __import__("connectors.destinations.duckdb_target",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
