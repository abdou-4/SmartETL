"""Project Settings page: explicit selection of the ACTIVE configuration
(Phase 4 Stage 2).

The page offers a SAFE, documented picker and an explicit open workflow -
browsing and selecting never switches the project; only the open button
does, and only after the candidate configuration has been fully loaded and
validated. The workflow is intentionally conservative:

- the picker is restricted to the SmartETL project root (its top-level
  YAML files - typically ``config.yaml``) and the ``examples/`` directory
  INCLUDING its subdirectories (the example projects such as
  ``examples/university_dw``);
- a candidate path is resolved and checked before anything is read: it
  must be a ``.yaml``/``.yml`` file INSIDE the project root - ``..``
  traversal and symlink escapes resolve OUTSIDE the root and are rejected;
- the file is read through the existing configuration service read API
  (``config_service.load_document`` - round-trip parsing, no writes);
- the loaded document is validated through the AUTHORITATIVE engine
  pathway (``etl.validate_config`` - the same function the CLI and the
  engine call before every run);
- the file is NEVER saved, rewritten, normalized or migrated by opening
  it: no backup is taken, no key is added, unknown fields stay untouched
  (the on-disk bytes remain identical);
- ONLY after loading AND validation succeeded, the Stage 1 project
  context is activated (``ui.state.set_active_config_path``), which also
  drops every configuration-dependent session state key;
- on ANY failure the previous active configuration and the previous
  project's session state stay EXACTLY as they were, and the error is
  shown sanitized (no DSNs, no credentials, no sensitive values).

No configuration creation, connection management, flow editing or other
later-stage functionality lives here.
"""

from __future__ import annotations

from pathlib import Path

import streamlit as st

import config_service  # noqa: F401  (the shared configuration service)
import etl  # noqa: E402  (shared engine - the interface has no second one)

from ui.components.widgets import (  # noqa: F401
    page_header,
)
from ui.services.display import (  # noqa: F401
    sanitize_error,
)
from ui.state import (  # noqa: F401
    PROJECT_ROOT,
    active_config_path,
    set_active_config_path,
)

# File types the picker offers (the SmartETL configuration formats).
CONFIG_SUFFIXES = (".yaml", ".yml")

# The example-projects subtree (scanned recursively).
EXAMPLES_DIR_NAME = "examples"

# Directories that are never part of a configuration scan (hidden
# directories are skipped by rule as well).
SKIPPED_DIR_NAMES = {"__pycache__", config_service.BACKUP_DIR_NAME}

# Session key of the one-shot success message (shown once, after the
# rerun that also refreshes the sidebar's active-configuration label).
_OPENED_FLASH_KEY = "project_settings_opened_path"


class ConfigSelectionError(Exception):
    """A candidate configuration could not be opened.

    Carries a display-safe message only: path policy violations and the
    sanitized loader/validator output - never credentials or sensitive
    configuration values.
    """


def _project_root() -> Path:
    """The (resolved) project root - the one permitted scope."""
    return Path(PROJECT_ROOT).resolve()


def config_display_label(path: str | Path) -> str:
    """Human-readable one-line label of a configuration path.

    Paths inside the project root are shown relative (e.g.
    ``config.yaml`` or ``examples/university_dw/university_dw.yaml``);
    anything else falls back to the absolute path. Mirrors
    ``app.active_config_label`` without importing the app module (the
    app module imports THIS module for the navigation).
    """
    candidate = Path(path)
    try:
        return candidate.resolve().relative_to(_project_root()).as_posix()
    except (ValueError, OSError):
        return str(candidate)


def is_permitted_config_location(path: str | Path) -> bool:
    """THE authoritative LOCATION policy for configurations.

    Used by BOTH discovery and the open workflow, so they can never
    drift apart. A permitted location is EXACTLY one of:

    1. a TOP-LEVEL file directly inside the project root (typically
       ``config.yaml``);
    2. a file inside ``PROJECT_ROOT/examples/`` INCLUDING its
       subdirectories (the example projects).

    Everything else inside the project checkout is NOT a configuration
    location: ``docs/``, ``tests/``, handoff folders, arbitrary nested
    directories and tooling files are rejected. The check runs on the
    FULLY RESOLVED path, so ``..`` traversal and symlinks pointing
    outside the permitted locations collapse to a rejected path; a
    symlink that stays inside them is fine. ``examples/`` itself must
    resolve to a REAL directory inside the project root - a symlinked
    ``examples/`` pointing outside the root is never permitted.
    """
    try:
        resolved = Path(path).resolve()
    except (OSError, RuntimeError, ValueError):
        return False
    root = _project_root()

    # 1. top-level configurations directly inside the project root.
    if resolved.parent == root:
        return True

    # 2. the examples/ subtree - permitted only when examples/ itself is
    #    a REAL directory (never a symlink) that resolves INSIDE the
    #    project root; otherwise NOTHING under it is permitted.
    examples_root = root / EXAMPLES_DIR_NAME
    if not examples_root.is_dir() or examples_root.is_symlink():
        return False
    resolved_examples = examples_root.resolve()
    if not resolved_examples.is_relative_to(root):
        return False
    return resolved.is_relative_to(resolved_examples)


def is_permitted_config_path(path: str | Path) -> bool:
    """Whether ``path`` is an OPENABLE configuration under the policy.

    A permitted path is a ``.yaml``/``.yml`` file at a permitted
    LOCATION (``is_permitted_config_location`` - the one authoritative
    check shared with ``open_config``) that exists as a regular file
    after resolving. Resolving first is the whole security argument:
    ``..`` traversal and symlinks pointing outside the permitted
    locations both collapse to a rejected path; a symlink that stays
    inside them is fine.
    """
    candidate = Path(path)
    if candidate.suffix.lower() not in CONFIG_SUFFIXES:
        return False
    try:
        resolved = candidate.resolve()
    except (OSError, RuntimeError, ValueError):
        return False
    return (is_permitted_config_location(resolved)
            and resolved.is_file())


def _iter_yaml_files(directory: Path, recursive: bool):
    """Yield the ``.yaml``/``.yml`` files of ``directory`` (sorted).

    Recursive mode walks subdirectories, skipping hidden directories and
    the known non-configuration directories (``__pycache__``, backups).
    SYMLINKED DIRECTORIES ARE NEVER RECURSED INTO: a symlink pointing
    anywhere - outside the tree, back to an ancestor, or forming a loop
    - is simply not followed, so discovery can neither escape the scan
    scope nor loop forever. Unreadable directories are skipped silently
    - discovery never raises. (Symlinked YAML FILES are still yielded;
    the caller re-checks every candidate against the authoritative
    location policy, so an escape symlink is never offered or opened.)
    """
    if not recursive:
        try:
            entries = sorted(directory.iterdir())
        except OSError:
            return
        yield from (entry for entry in entries
                    if entry.is_file()
                    and entry.suffix.lower() in CONFIG_SUFFIXES)
        return

    pending = [directory]
    while pending:
        try:
            entries = sorted(pending.pop().iterdir())
        except OSError:
            continue
        for entry in entries:
            if entry.is_dir():
                if entry.is_symlink():
                    continue
                if (entry.name.startswith(".")
                        or entry.name in SKIPPED_DIR_NAMES):
                    continue
                pending.append(entry)
            elif entry.is_file() and entry.suffix.lower() in CONFIG_SUFFIXES:
                yield entry


def discover_yaml_configs() -> list[Path]:
    """The YAML configurations the picker offers (sorted, resolved).

    The scan scope is the SAME authoritative policy the open workflow
    enforces (``is_permitted_config_location``): top-level YAML files of
    the project root and YAML files under ``examples/`` including its
    subdirectories. ``docs/``, ``tests/``, handoff folders and arbitrary
    nested project-root directories are never scanned.

    ``examples/`` is scanned only when it is a REAL directory that
    resolves inside the project root; symlinked directories are never
    traversed (no loops, no escapes), and every candidate is re-checked
    against ``is_permitted_config_path``, so a symlinked YAML file that
    resolves outside the permitted locations is never offered.
    """
    root = _project_root()
    found: set[Path] = set()

    # 1. top-level configurations of the project root (no recursion).
    for path in _iter_yaml_files(root, recursive=False):
        if is_permitted_config_path(path):
            found.add(path.resolve())

    # 2. the examples/ subtree - only when examples/ itself is a real,
    #    permitted directory inside the project root (C2).
    examples_root = root / EXAMPLES_DIR_NAME
    if (examples_root.is_dir() and not examples_root.is_symlink()
            and examples_root.resolve().is_relative_to(root)):
        for path in _iter_yaml_files(examples_root, recursive=True):
            if is_permitted_config_path(path):
                found.add(path.resolve())

    return sorted(found)


def _plain_python_types(value):
    """Convert a round-trip (ruamel) document to plain Python types.

    ``config_service.load_document`` keeps the configuration round-trip
    capable, so scalar values arrive as ruamel scalar types (e.g.
    ``ScalarInt``). ``int`` subclasses ARE integers, but the authoritative
    validator deliberately uses exact type checks (``type(x) is int``)
    for some fields - a ``ScalarInt(0)`` would be falsely rejected there.
    The validator receives a semantically identical PLAIN copy; the file
    itself is never touched.
    """
    if isinstance(value, bool):          # before int - bool IS an int subclass
        return bool(value)
    if isinstance(value, int):
        return int(value)
    if isinstance(value, float):
        return float(value)
    if isinstance(value, str):
        return str(value)
    if isinstance(value, dict):
        return {key: _plain_python_types(item)
                for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain_python_types(item) for item in value]
    return value


def open_config(path: str | Path) -> Path:
    """Explicitly open a configuration and activate it (the workflow).

    Steps, in order - the active context is touched ONLY at the end:

    1. resolve and check the selected path against the authoritative
       location policy (``is_permitted_config_location`` - the SAME
       check discovery uses): only top-level YAML files of the project
       root and YAML files under ``examples/`` are permitted; ``..``
       traversal and symlink escapes are rejected here;
    2. read the file through the configuration service read API
       (``config_service.load_document`` - ANY loader failure, including
       invalid YAML, rejects the candidate);
    3. validate the loaded document through the authoritative engine
       pathway (``etl.validate_config``);
    4. activate the new configuration through the Stage 1 mechanism
       (``ui.state.set_active_config_path``), which stores the resolved
       path and drops every configuration-dependent session state key.

    The file itself is never written: no save, no normalization, no
    migration, no backup - the on-disk bytes stay identical.

    Raises :class:`ConfigSelectionError` with a display-safe message if
    any step before the activation fails; in that case the previous
    active configuration and the previous project's session state are
    completely unchanged.
    """
    # ---- 1. resolve and check the path (before anything is read) ---- #
    candidate = Path(path)
    if candidate.suffix.lower() not in CONFIG_SUFFIXES:
        raise ConfigSelectionError(
            f"Not a YAML configuration file ({', '.join(CONFIG_SUFFIXES)} "
            f"only): {candidate.name}")
    try:
        resolved = candidate.resolve()
    except (OSError, RuntimeError, ValueError) as exc:
        raise ConfigSelectionError(
            f"The selected path could not be resolved: "
            f"{sanitize_error(exc)}") from exc
    if not is_permitted_config_location(resolved):
        raise ConfigSelectionError(
            "The selected configuration is outside the permitted "
            "configuration locations (top-level YAML files of "
            f"{_project_root()} and YAML files under its examples/ "
            "subtree). It was NOT opened.")
    if not resolved.is_file():
        raise ConfigSelectionError(
            f"Configuration file not found: "
            f"{config_display_label(resolved)}")

    # ---- 2. read through the configuration service read API --------- #
    # Any loader failure (missing file, invalid YAML - ruamel parse
    # errors, non-mapping documents) rejects the candidate; the message
    # is sanitized before it is ever displayed.
    try:
        document = config_service.load_document(resolved)
    except Exception as exc:  # noqa: BLE001  - rejected, never displayed raw
        raise ConfigSelectionError(
            f"The configuration could not be loaded - it was NOT opened. "
            f"{sanitize_error(exc)}") from exc

    # ---- 3. validate through the authoritative engine pathway ------- #
    try:
        etl.validate_config(_plain_python_types(document), resolved)
    except Exception as exc:  # noqa: BLE001  - rejected, never displayed raw
        raise ConfigSelectionError(
            f"The configuration is not a valid SmartETL configuration - "
            f"it was NOT opened. {sanitize_error(exc)}") from exc

    # ---- 4. activate (Stage 1 mechanism; resets dependent state) ---- #
    set_active_config_path(resolved)
    return resolved


def render_project_settings_page() -> None:
    """The Project Settings page (Streamlit rendering only).

    Shows the active configuration, offers the discovered configurations
    and performs the explicit open workflow. Selecting an entry in the
    list is a preview action and NEVER switches the project; the switch
    happens exclusively through the open button and only after loading
    and validation succeeded.
    """
    page_header(
        "Project Settings",
        "Open an existing SmartETL YAML configuration for this session")

    # The active configuration is always shown (spec 4-A/5).
    current = Path(active_config_path()).resolve()
    st.caption(f"Active configuration: `{config_display_label(current)}`")

    # One-shot success feedback: set right before the rerun that also
    # refreshes the sidebar's active-configuration label.
    flash = st.session_state.get(_OPENED_FLASH_KEY)
    if flash:
        del st.session_state[_OPENED_FLASH_KEY]
        st.success(f"Active configuration is now "
                   f"`{config_display_label(flash)}`.")
        st.caption("All configuration-dependent page state (runs, quality "
                   "reports, AI assistant decisions) was reset with the "
                   "switch.")

    configs = discover_yaml_configs()
    if not configs:
        st.info(
            "No YAML configuration files were found in the permitted "
            f"directories ({config_display_label(_project_root())} and the "
            "examples/ subtree).")
        return

    # ---- the picker (selection does NOT switch anything) ------------ #
    default_index = (configs.index(current)
                     if current in configs else 0)
    selection = st.selectbox(
        "Configuration file",
        [str(path) for path in configs],
        index=default_index,
        format_func=lambda value: config_display_label(value),
        help="Selecting an entry only previews the list. Opening the "
             "configuration is a separate explicit action.")

    if st.button("Open configuration", type="primary"):
        try:
            opened = open_config(selection)
        except ConfigSelectionError as exc:
            # The previous active configuration and its state are
            # untouched (open_config activates only after success).
            st.error("The configuration was NOT opened. The previously "
                     "active configuration and its project state are "
                     "unchanged.")
            st.code(str(exc), language=None)
        except Exception as exc:  # unexpected engine error - still safe
            st.error("The configuration was NOT opened. The previously "
                     "active configuration and its project state are "
                     "unchanged.")
            st.code(sanitize_error(exc), language=None)
        else:
            # Success: remember the feedback for the rerun, which also
            # refreshes the sidebar's active-configuration label.
            st.session_state[_OPENED_FLASH_KEY] = str(opened)
            st.rerun()
