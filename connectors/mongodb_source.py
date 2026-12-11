"""Compatibility shim for :mod:`connectors.sources.mongodb_source`.

The source connector moved to
``connectors/sources/mongodb_source.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.mongodb_source import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.sources.mongodb_source import (  # noqa: F401
    Any,
    ConfigError,
    Decimal,
    ExtractError,
    ExtractionResult,
    Iterator,
    Mapping,
    MongoDBSourceConnector,
    SourceConnector,
    SourceMetadata,
    _CONNECT_TIMEOUT_MS,
    _ENV_REFERENCE,
    _FORBIDDEN_QUERY_OPERATORS,
    _SAMPLE_DOCUMENTS,
    _collection_handle,
    _configured_filter,
    _configured_projection,
    _connected_client,
    _contains_forbidden_operator,
    _is_nan,
    _new_client,
    _plain_bson_value,
    _safe_error,
    _sample_type,
    annotations,
    apply_string_columns,
    contextmanager,
    documents_to_frame,
    log,
    logging,
    pd,
    re,
    sanitize_connection_error,
    time,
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
    "ConfigError",
    "Decimal",
    "ExtractError",
    "ExtractionResult",
    "Iterator",
    "Mapping",
    "MongoDBSourceConnector",
    "SourceConnector",
    "SourceMetadata",
    "_CONNECT_TIMEOUT_MS",
    "_ENV_REFERENCE",
    "_FORBIDDEN_QUERY_OPERATORS",
    "_SAMPLE_DOCUMENTS",
    "_collection_handle",
    "_configured_filter",
    "_configured_projection",
    "_connected_client",
    "_contains_forbidden_operator",
    "_is_nan",
    "_new_client",
    "_plain_bson_value",
    "_safe_error",
    "_sample_type",
    "annotations",
    "apply_string_columns",
    "contextmanager",
    "documents_to_frame",
    "log",
    "logging",
    "pd",
    "re",
    "sanitize_connection_error",
    "time",
    "validate_string_columns",
):
    _FORWARD[_name] = __import__("connectors.sources.mongodb_source",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
