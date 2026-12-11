"""Shared pytest configuration: make the project ``.env`` available to tests.

The project-root ``.env`` file is created (when missing) and loaded **before
any test runs**, exactly like ``app.py`` and ``etl.py`` do:

- ``smartetl_env.ensure_project_env()`` creates the file with placeholder
  credentials on first use and completes it when a managed variable is
  missing - there is no template to copy and nothing to source by hand;
- ``smartetl_env.load_project_env()`` puts the variables into ``os.environ``
  with ``override=False``, so a DSN that was explicitly exported in the shell
  (CI, one-off experiments) always wins over the file.

This is what allows the optional PostgreSQL integration tests
(``tests/test_refresh_integration.py``) to run as soon as
``SMARTETL_TEST_POSTGRES_DSN`` is configured in ``.env`` - uncomment the
line shipped in ``.env`` and point it at a dedicated test database.

Nothing here ever prints or logs a variable value.
"""

from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import smartetl_env  # noqa: E402  (import after the sys.path tweak above)

smartetl_env.ensure_project_env()
smartetl_env.load_project_env()
