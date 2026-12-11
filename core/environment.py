"""Automatic ``.env`` management for SmartETL.

The project reads its database credentials from the environment variables
``MYSQL_DSN``, ``POSTGRES_DSN`` and (when configured) ``MONGODB_URI``.
Users keep those variables in a ``.env`` file at the project root. This module
makes that file maintenance-free:

- :func:`ensure_project_env` creates ``.env`` on first use (with placeholder
  credentials) and completes it when a managed variable is missing entirely;
- :func:`load_project_env` loads the file into ``os.environ``.

Entry points:

- ``app.py`` (Streamlit interface) calls both functions **before** importing
  or executing any module that reads ``MYSQL_DSN``/``POSTGRES_DSN``;
- ``etl.py`` (CLI) calls both at the start of :func:`etl.main`;
- ``tests/conftest.py`` calls both before the test session starts, so
  ``SMARTETL_TEST_POSTGRES_DSN`` can live in ``.env`` as well.

Rules implemented here:

- the file is resolved relative to the project root
  (``Path(__file__).resolve().parent``), never relative to the terminal's
  current working directory;
- ``load_dotenv(..., override=False)`` is used, so a variable that was
  explicitly exported in the environment always takes precedence over the
  ``.env`` value;
- an existing ``.env`` is never overwritten or reordered: only managed
  variables the file does not mention at all are appended (commented-out
  lines count as deliberate user decisions and are respected);
- no variable value is ever printed, logged or returned - only paths and
  whether a file was loaded.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

try:  # python-dotenv is declared as an explicit dependency in pyproject.toml
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - only hit without a proper install
    load_dotenv = None  # type: ignore[assignment]

# The project root is the repository root (one level above this file's
# ``core/`` package) - not the caller's cwd. Keeping it as a module-level
# constant makes it monkeypatchable in tests.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Header written when the .env file is created from scratch.
_ENV_HEADER = """\
# SmartETL runtime configuration - this file is loaded automatically by
# app.py, etl.py and pytest. Nothing needs to be sourced by hand, and
# variables that are already exported in the shell always win over this file.
#
# Replace the CHANGE_ME placeholders with your real credentials. Never commit
# this file: `.env` is listed in .gitignore because it contains passwords.
"""

# Managed variable blocks. The first two are the real connection settings
# shown to the user on first run (placeholder credentials); the
# integration-test DSN is appended commented out so the destructive
# PostgreSQL tests stay skipped until they are pointed at a dedicated test
# database on purpose.
_MYSQL_BLOCK = """\
# MySQL source - SQLAlchemy URL (mysql+pymysql://user:password@host:port/database)
MYSQL_DSN=mysql+pymysql://etl_user:CHANGE_ME@localhost:3306/smartetl_source

"""

_POSTGRES_BLOCK = """\
# PostgreSQL target - SQLAlchemy URL (postgresql+psycopg2://user:password@host:port/database)
POSTGRES_DSN=postgresql+psycopg2://etl_user:CHANGE_ME@localhost:5432/smartetl_target

"""

_MONGODB_BLOCK = """\
# MongoDB source - local default; replace with a mongodb:// or mongodb+srv:// URI
MONGODB_URI=mongodb://localhost:27017

"""

_TEST_POSTGRES_BLOCK = """\
# Optional: PostgreSQL integration tests (tests/test_refresh_integration.py)
# run only when SMARTETL_TEST_POSTGRES_DSN is set. Point it at a DEDICATED
# test database - these tests really delete the content of their table.
#SMARTETL_TEST_POSTGRES_DSN=postgresql+psycopg2://etl_user:CHANGE_ME@localhost:5432/smartetl_test

"""

# (variable name, block appended when the variable is not mentioned at all)
_MANAGED_BLOCKS: tuple[tuple[str, str], ...] = (
    ("MYSQL_DSN", _MYSQL_BLOCK),
    ("POSTGRES_DSN", _POSTGRES_BLOCK),
    ("MONGODB_URI", _MONGODB_BLOCK),
    ("SMARTETL_TEST_POSTGRES_DSN", _TEST_POSTGRES_BLOCK),
)


def project_env_path() -> Path:
    """Absolute path of the runtime ``.env`` file (project root, not cwd)."""
    return PROJECT_ROOT / ".env"


def _mentions_variable(text: str, name: str) -> bool:
    """True when ``name`` is assigned (or commented out) anywhere in ``text``.

    A commented ``# MYSQL_DSN=...`` line counts as mentioned: commenting a
    variable out is a deliberate user decision and must be preserved.
    """
    pattern = rf"^\s*#?\s*{re.escape(name)}\s*="
    return re.search(pattern, text, flags=re.MULTILINE) is not None


def ensure_project_env() -> Path | None:
    """Create ``.env`` when missing and complete it when a variable is gone.

    Behaviour:

    - missing file: written from scratch with the header and all managed
      blocks (placeholder credentials, integration-test DSN commented out);
    - existing file: left byte-for-byte unchanged except for managed
      variables the file does not mention at all - their block is appended
      at the end;
    - lines the user wrote are never modified, reordered or removed, and no
      variable value is ever printed or logged.

    Returns
    -------
    Path or None
        The ``.env`` path on success, or ``None`` when the file could not be
        read or created (for example a read-only directory). A failure is
        never fatal: the application keeps working with whatever the real
        environment provides.
    """
    env_path = project_env_path()
    try:
        if not env_path.exists():
            env_path.write_text(
                _ENV_HEADER + "\n" + "".join(block for _, block in _MANAGED_BLOCKS),
                encoding="utf-8",
            )
            return env_path

        current = env_path.read_text(encoding="utf-8", errors="replace")
        missing_blocks = [
            block for name, block in _MANAGED_BLOCKS
            if not _mentions_variable(current, name)
        ]
        if not missing_blocks:
            return env_path

        if current and not current.endswith("\n"):
            current += "\n"
        env_path.write_text(current + "\n" + "".join(missing_blocks),
                            encoding="utf-8")
        return env_path
    except OSError:
        # An unusable .env location must never take the application down.
        return None


def load_project_env(path: str | os.PathLike[str] | None = None) -> bool:
    """Load ``<project root>/.env`` into ``os.environ``.

    Parameters
    ----------
    path:
        Optional explicit dotenv file (used by the tests). When omitted, the
        ``.env`` file next to this module - the project root - is used.

    Returns
    -------
    bool
        ``True`` when a dotenv file was found and applied, ``False``
        otherwise. A missing or unreadable ``.env`` is *not* an error: the
        application keeps working with whatever the real environment provides.

    Notes
    -----
    ``override=False`` means variables that were already exported in the
    environment are never overwritten by the file. Variable values are not
    logged, printed or returned.
    """
    if load_dotenv is None:  # dependency missing - do not crash, just no-op
        return False

    env_path = Path(path) if path is not None else project_env_path()
    try:
        loaded = load_dotenv(env_path, override=False)
    except (OSError, ValueError):
        # An unreadable .env must never take the application down; the user
        # still sees the usual "variable is not set" messages downstream.
        return False
    return bool(loaded)
