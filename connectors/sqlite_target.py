"""Compatibility shim for :mod:`connectors.destinations.sqlite_target`.

The destination connector moved to
``connectors/destinations/sqlite_target.py`` in the Phase 2 architecture
refactor. Every historical import path keeps working -
``from connectors.sqlite_target import ...`` still resolves to the same
objects. New code should import from the new location.
"""

from __future__ import annotations

from connectors.destinations.sqlite_target import (  # noqa: F401
    DestinationConnector,
    SUPPORTED_SUFFIXES,
    SqlTableDestination,
    SqliteDestinationConnector,
    annotations,
    normalize_key_columns,
)

# Assignments on this shim (the historical test-patching pattern,
# e.g. monkeypatch.setattr(connectors.postgres_source, ...) are
# forwarded to the module that owns the name now.
import sys as _sys
from types import ModuleType as _ModuleType

_FORWARD: dict = {}
for _name in (
    "DestinationConnector",
    "SUPPORTED_SUFFIXES",
    "SqlTableDestination",
    "SqliteDestinationConnector",
    "annotations",
    "normalize_key_columns",
):
    _FORWARD[_name] = __import__("connectors.destinations.sqlite_target",
                               fromlist=["__name__"])


class _ShimModule(_ModuleType):
    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _ShimModule
