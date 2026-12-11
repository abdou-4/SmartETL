"""Compatibility facade for :mod:`core.environment`.

The automatic ``.env`` management moved to ``core/environment.py`` in the
Phase 2 architecture refactor. This module keeps every historical import
path working - ``from smartetl_env import ensure_project_env`` still
resolves to the same objects, and assignments on this module (the
historical ``monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", ...)``
pattern) are forwarded to the owning module. New code should import from
``core.environment``.
"""

from __future__ import annotations

import sys as _sys
from types import ModuleType as _ModuleType

from core.environment import (PROJECT_ROOT, ensure_project_env,
                              load_project_env, project_env_path)

__all__ = ["ensure_project_env", "load_project_env", "project_env_path",
           "PROJECT_ROOT"]

_FORWARD: dict = {
    "PROJECT_ROOT": __import__("core.environment", fromlist=["__name__"]),
    "ensure_project_env": __import__("core.environment",
                                     fromlist=["__name__"]),
    "load_project_env": __import__("core.environment",
                                   fromlist=["__name__"]),
    "project_env_path": __import__("core.environment",
                                   fromlist=["__name__"]),
}


class _FacadeModule(_ModuleType):
    """Module class that forwards attribute assignments to the owner."""

    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _FacadeModule
