"""Compatibility shim for :mod:`connectors.sources.json_source`.

The source connector moved to
``connectors/sources/json_source.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.json_source import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.sources.json_source import (  # noqa: F401
    Any,
    ExtractError,
    ExtractionResult,
    Iterator,
    JsonSourceConnector,
    Path,
    SCALAR_TYPES,
    SourceConnector,
    SourceMetadata,
    _load_json_documents,
    _reject_nested_values,
    annotations,
    apply_string_columns,
    extract_json,
    json,
    log,
    logging,
    normalize_string_columns,
    pd,
    resolve_config_path,
    time,
    valid_encoding,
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
    "ExtractError",
    "ExtractionResult",
    "Iterator",
    "JsonSourceConnector",
    "Path",
    "SCALAR_TYPES",
    "SourceConnector",
    "SourceMetadata",
    "_load_json_documents",
    "_reject_nested_values",
    "annotations",
    "apply_string_columns",
    "extract_json",
    "json",
    "log",
    "logging",
    "normalize_string_columns",
    "pd",
    "resolve_config_path",
    "time",
    "valid_encoding",
    "validate_string_columns",
):
    _FORWARD[_name] = __import__("connectors.sources.json_source",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
