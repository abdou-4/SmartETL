"""Compatibility shim for :mod:`connectors.sources.csv_source`.

The source connector moved to
``connectors/sources/csv_source.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.csv_source import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.sources.csv_source import (  # noqa: F401
    Any,
    CsvSourceConnector,
    ExtractError,
    ExtractionResult,
    Iterator,
    Path,
    SourceConnector,
    SourceMetadata,
    _csv_string_dtype,
    _source_extract_csv,
    annotations,
    extract_csv,
    log,
    logging,
    normalize_string_columns,
    pd,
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
    "CsvSourceConnector",
    "ExtractError",
    "ExtractionResult",
    "Iterator",
    "Path",
    "SourceConnector",
    "SourceMetadata",
    "_csv_string_dtype",
    "_source_extract_csv",
    "annotations",
    "extract_csv",
    "log",
    "logging",
    "normalize_string_columns",
    "pd",
    "time",
    "validate_string_columns",
):
    _FORWARD[_name] = __import__("connectors.sources.csv_source",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
