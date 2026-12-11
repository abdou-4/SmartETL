"""Secure API-key management for the AI providers (Phase 4.0).

API keys live ONLY in the project ``.env`` file (or in the real process
environment) - never in config.yaml, never in Python files, never in logs,
reports or rendered output. This module is the single writer of AI keys to
``.env``; it deliberately does NOT implement a second dotenv loader - the
existing :mod:`smartetl_env` service keeps doing all the LOADING, exactly
as before, and the variables written here are read back by it on the next
start.

Guarantees:

- the file is resolved relative to the project root (``smartetl_env``), not
  to the current working directory;
- every update REPLACES the existing assignment line in place - unrelated
  lines (database DSNs, comments) are preserved byte-for-byte;
- writes are atomic (temp file + fsync + ``os.replace``) and the file
  permissions are restricted to the current user (0600 on Unix);
- NO backup copy of a secret-containing file is ever created (backups of
  config.yaml never contain keys, but a .env backup would);
- values are never printed, logged, returned or rendered - only booleans
  and status words ("configured" / "missing");
- after a successful save the running process environment is updated, so
  the change takes effect immediately without a restart;
- a commented-out ``# NAME=...`` line counts as a deliberate user decision
  and is preserved; the new assignment is appended instead.

Never commit ``.env`` - it is ignored by git (see .gitignore).
"""

from __future__ import annotations

import os
import re
import stat
import tempfile
from pathlib import Path

from ai.config import API_KEY_ENV_VARS, PROVIDER_NAMES
from ai.exceptions import AIConfigError
from smartetl_env import PROJECT_ROOT

# Re-exported for callers that want one import point.
PROVIDER_ENV_VARS = API_KEY_ENV_VARS

# An ACTIVE (uncommented) assignment line for a variable - matched with
# re.MULTILINE; a commented ``# NAME=...`` line does not match.
_ASSIGN_RE_TEMPLATE = r"^\s*{name}\s*=.*$"


class AIValidationError(AIConfigError):
    """A provider name or key value passed to the key store is invalid."""


def env_var_for_provider(provider: str) -> str:
    """The environment variable name that stores this provider's key."""
    if provider not in PROVIDER_ENV_VARS:
        raise AIValidationError(
            f"Unknown provider '{provider}' - supported providers: "
            f"{', '.join(PROVIDER_NAMES)}.")
    return PROVIDER_ENV_VARS[provider]


def known_env_var(name: str) -> bool:
    """True when ``name`` is one of the managed AI key variables."""
    return name in set(PROVIDER_ENV_VARS.values())


def project_env_path(env_path: str | os.PathLike[str] | None = None) -> Path:
    """The ``.env`` path used by the key store (project root by default)."""
    return Path(env_path) if env_path is not None else PROJECT_ROOT / ".env"


# --------------------------------------------------------------------------- #
# Reading key presence (never the value itself)
# --------------------------------------------------------------------------- #


def has_key(provider: str) -> bool:
    """True when a non-empty API key for this provider is in the environment.

    The value is never returned - callers only get a boolean. Environment
    variables that were explicitly exported always count (``smartetl_env``
    loads ``.env`` with ``override=False``, so the same precedence applies).
    """
    var = env_var_for_provider(provider)
    return bool(os.environ.get(var, "").strip())


def key_status(provider: str) -> str:
    """Display status word: ``configured`` or ``missing`` (never the value)."""
    return "configured" if has_key(provider) else "missing"


def masked_hint(provider: str) -> str:
    """A hint that leaks nothing: how the key is stored, not what it is."""
    var = env_var_for_provider(provider)
    return f"stored in .env as {var}" if has_key(provider) \
        else f"not configured (expected as {var} in .env)"


# --------------------------------------------------------------------------- #
# Writing (atomic, preserving unrelated content, no backups)
# --------------------------------------------------------------------------- #


def _atomic_write(path: Path, text: str) -> None:
    """Write ``text`` to ``path`` atomically with 0600 permissions.

    The temp file lives in the same directory (atomic ``os.replace``), is
    fsynced and explicitly chmod'ed to owner-only. The destination file mode
    is normalized to 0600 as well (a pre-existing wider mode is tightened -
    secret files must stay private).
    """
    handle = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent,
        prefix=f".{path.name}.tmp-", suffix=".env", delete=False)
    tmp_name = handle.name
    try:
        with handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_name, stat.S_IRUSR | stat.S_IWUSR)   # 0600
        os.replace(tmp_name, path)
        try:
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)   # tighten, best effort
        except OSError:
            pass
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _read_env_text(path: Path) -> str | None:
    """The current .env content (``None`` when the file does not exist)."""
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise AIConfigError(
            f"The .env file at {path} could not be read: "
            f"{exc.strerror or exc}.") from exc


def set_key(provider: str, value: str, *,
            env_path: str | os.PathLike[str] | None = None) -> None:
    """Store (add or replace) an API key for ``provider`` in ``.env``.

    Behaviour:

    - an existing ACTIVE assignment for the variable is replaced in place
      (no duplicate entries are created);
    - otherwise the assignment is appended in a clearly labelled block;
    - every unrelated line (DSNs, comments, other variables) is preserved
      byte-for-byte;
    - the write is atomic and the file mode is 0600;
    - no backup file of the secret store is ever created;
    - ``os.environ`` is updated after the file save succeeded.

    An empty/whitespace ``value`` raises :class:`AIValidationError` - an
    empty field means "keep the existing key" in the interface and must
    never erase a stored secret.
    """
    var = env_var_for_provider(provider)
    if not isinstance(value, str) or not value.strip():
        raise AIValidationError(
            f"The {provider} API key is empty - an empty field keeps the "
            f"existing key; paste the real key to replace it.")
    stripped = value.strip()

    path = project_env_path(env_path)
    text = _read_env_text(path)
    if text is None:
        text = ""

    pattern = re.compile(_ASSIGN_RE_TEMPLATE.format(name=re.escape(var)),
                         flags=re.MULTILINE)
    new_line = f"{var}={stripped}"
    if pattern.search(text):
        text = pattern.sub(new_line, text, count=1)
    else:
        if text and not text.endswith("\n"):
            text += "\n"
        text += (f"\n# ---- AI provider API key (managed by the SmartETL "
                 f"interface; never commit this file) ----\n{new_line}\n")

    try:
        _atomic_write(path, text)
    except OSError as exc:
        raise AIConfigError(
            f"The API key could not be saved to {path}: "
            f"{exc.strerror or exc}.") from exc
    # Take effect immediately in the running process (after the file write
    # succeeded - never before).
    os.environ[var] = stripped


def remove_key(provider: str, *,
               env_path: str | os.PathLike[str] | None = None) -> bool:
    """Remove a provider's ACTIVE assignment from ``.env``.

    Returns ``True`` when an assignment line was removed, ``False`` when no
    active assignment existed (commented-out lines are preserved - removing
    a commented hint is not this function's job). The variable is removed
    from the running process environment as well.
    """
    var = env_var_for_provider(provider)
    path = project_env_path(env_path)
    text = _read_env_text(path)
    if text is None:
        os.environ.pop(var, None)
        return False

    pattern = re.compile(_ASSIGN_RE_TEMPLATE.format(name=re.escape(var)),
                         flags=re.MULTILINE)
    if not pattern.search(text):
        os.environ.pop(var, None)
        return False
    text = pattern.sub("", text, count=1)
    # Collapse a blank window the removal may have left behind.
    text = re.sub(r"\n{3,}", "\n\n", text)

    try:
        _atomic_write(path, text)
    except OSError as exc:
        raise AIConfigError(
            f"The API key could not be removed from {path}: "
            f"{exc.strerror or exc}.") from exc
    os.environ.pop(var, None)
    return True
