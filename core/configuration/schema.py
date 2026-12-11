"""Configuration schema versioning and migration (Phase 3).

The configuration format is VERSIONED so future changes never silently
break existing projects:

- the current format version is :data:`CURRENT_VERSION`;
- a configuration WITHOUT a ``version`` key is treated as
  :data:`LEGACY_VERSION` (which currently EQUALS the current version, so
  every existing configuration keeps loading unchanged - no migration is
  needed and no file is rewritten);
- a configuration MAY carry a top-level ``version:`` key; an unknown or
  malformed version is a configuration error, never a silent guess. An
  EXPLICIT ``version: null`` counts as malformed (the key was supplied,
  it just carries no version) - only the ABSENT key means legacy.

Migration design (explicit, predictable, testable):

- migrations are registered per (from_version, to_version) step with
  :func:`register_migration`;
- :func:`migrate_document` walks the registered chain from the document's
  version to the target version and applies each step ONCE, in order;
- the input document is NEVER mutated: every step receives and returns a
  copy, and the result is a NEW document;
- no migration path -> a :class:`ConfigError` explaining which versions
  are missing - never a silent partial upgrade;
- NORMAL LOADING AND VALIDATION NEVER REWRITE FILES: version detection
  and validation are read-only operations (see
  :func:`validate_version_key`). Migration is an explicit, caller-driven
  step (a future interface upgrade dialog, a CLI command, a script) that
  saves the migrated document through the existing backup + atomic-write
  path when the USER asks for it.

Dependency rules: this module imports nothing but the shared error class -
no engine import, no YAML I/O, no Streamlit - so both the engine's
validator and the configuration service can use it without cycles.

Versioning strategy (documented for the architecture docs): versions are
``MAJOR.MINOR`` strings. A MINOR bump adds optional keys in a way older
code ignores; a MAJOR bump changes semantics and REQUIRES a registered
migration. The engine always accepts the legacy form (no version key).
"""

from __future__ import annotations

import copy
import re
from typing import Callable

from connectors.base import ConfigError

#: The top-level YAML key that carries the configuration format version.
CONFIG_VERSION_KEY = "version"

#: What a configuration WITHOUT a version key is treated as. Currently the
#: version key does not exist in any shipped configuration, so every
#: existing file is a legacy file - and legacy is fully supported.
LEGACY_VERSION = "1.0"

#: The version THIS codebase produces and fully understands.
CURRENT_VERSION = "1.0"

# A version is MAJOR.MINOR (e.g. "1.0"). Loose enough to evolve, strict
# enough to reject typos like "v1" or "1..0".
_VERSION_PATTERN = re.compile(r"^\d+\.\d+$")

# (from_version, to_version) -> migration function document -> document.
_MIGRATIONS: dict[tuple[str, str], Callable[[dict], dict]] = {}


def register_migration(from_version: str, to_version: str,
                       function: Callable[[dict], dict]) -> None:
    """Register ONE explicit migration step.

    ``function`` receives a document mapping and returns a NEW document
    (mutating the input is a programming error the tests guard against).
    Registering two different functions for the same step raises
    immediately - migration steps are unique by design.
    """
    key = (str(from_version), str(to_version))
    existing = _MIGRATIONS.get(key)
    if existing is not None and existing is not function:
        raise ValueError(
            f"A different migration is already registered for "
            f"{from_version} -> {to_version}: {getattr(existing, '__name__', existing)}.")
    _MIGRATIONS[key] = function


def registered_migrations() -> tuple[tuple[str, str], ...]:
    """The registered migration steps, in registration order."""
    return tuple(_MIGRATIONS)


def reset_migrations() -> None:
    """Remove every registered migration (test isolation helper)."""
    _MIGRATIONS.clear()


def known_versions() -> tuple[str, ...]:
    """Every version this module knows about, legacy first, sorted."""
    versions = {LEGACY_VERSION, CURRENT_VERSION}
    for source, target in _MIGRATIONS:
        versions.add(source)
        versions.add(target)
    return tuple(sorted(versions))


def detect_version(document: dict) -> str:
    """The format version of a configuration document (read-only).

    A MISSING ``version`` key means the legacy format
    (:data:`LEGACY_VERSION`). A PRESENT key must be a ``MAJOR.MINOR``
    string, otherwise a :class:`ConfigError` is raised - a typo in the
    version (including an explicit ``version: null``) must not silently
    load as anything else.
    """
    if not isinstance(document, dict):
        raise ConfigError(
            "The configuration must contain a mapping at the top level to "
            "detect its format version.")
    if CONFIG_VERSION_KEY not in document:
        return LEGACY_VERSION
    version = document[CONFIG_VERSION_KEY]
    if (version is None or not isinstance(version, str)
            or not _VERSION_PATTERN.match(version.strip())):
        raise ConfigError(
            f"'{CONFIG_VERSION_KEY}' must be a 'MAJOR.MINOR' string (e.g. "
            f"\"{CURRENT_VERSION}\"), got {version!r}.")
    return version.strip()


def validate_version_key(document: dict) -> list[str]:
    """Non-breaking version-key checks for the engine's validator.

    Returns human-readable error messages (empty list = fine). A document
    without the key is ALWAYS fine (the legacy form). A present key must be
    a well-formed ``MAJOR.MINOR`` string AND a version this codebase knows
    - a configuration written for a NEWER format version is an explicit
    error ("upgrade SmartETL"), never a silent load with wrong semantics.
    """
    try:
        version = detect_version(document)
    except ConfigError as exc:
        return [str(exc)]
    if version != CURRENT_VERSION and version not in known_versions():
        return [
            f"'{CONFIG_VERSION_KEY}' declares format version '{version}', "
            f"which this SmartETL does not know. Known versions: "
            f"{', '.join(known_versions())}. Upgrade SmartETL or remove "
            f"the version key."
        ]
    if version != LEGACY_VERSION and version != CURRENT_VERSION:
        # A known OLDER version: loadable, but mention that a migration to
        # the current version exists (or is needed). Loading itself never
        # rewrites the file.
        try:
            migration_path(version, CURRENT_VERSION)
        except ConfigError as exc:
            return [str(exc)]
    return []


def migration_path(source_version: str, target_version: str
                   ) -> tuple[tuple[str, str], ...]:
    """The registered migration steps from one version to another.

    Returns the ordered (from, to) steps. Raises a :class:`ConfigError`
    when the source version is unknown or no registered chain reaches the
    target - a migration is never improvised.
    """
    source_version = str(source_version)
    target_version = str(target_version)
    if source_version == target_version:
        return ()
    known = set(known_versions())
    if source_version not in known:
        raise ConfigError(
            f"Unknown configuration format version '{source_version}'. "
            f"Known versions: {', '.join(known_versions())}.")
    if target_version not in known:
        raise ConfigError(
            f"Unknown target configuration format version '{target_version}'. "
            f"Known versions: {', '.join(known_versions())}.")
    # Simple chain walk across the registered steps (deterministic: the
    # graph is expected to be a line; loops are impossible because every
    # step strictly moves to a NEW version).
    path: list[tuple[str, str]] = []
    current = source_version
    visited = {current}
    while current != target_version:
        steps = [(src, dst) for (src, dst) in _MIGRATIONS
                 if src == current]
        if not steps:
            raise ConfigError(
                f"No migration path from configuration version "
                f"'{source_version}' to '{target_version}': no registered "
                f"step leaves '{current}'. Registered steps: "
                f"{registered_migrations() or '(none)'}.")
        src, dst = steps[0]
        if dst in visited:
            raise ConfigError(
                f"Circular migration registered at '{src}' -> '{dst}'.")
        path.append((src, dst))
        visited.add(dst)
        current = dst
    return tuple(path)


def migrate_document(document: dict,
                     target_version: str = CURRENT_VERSION,
                     *,
                     source_version: str | None = None) -> dict:
    """Return a NEW document migrated to ``target_version``.

    - the INPUT DOCUMENT IS NEVER MUTATED (steps work on deep copies);
    - a document already at the target version comes back as a deep copy
      with the version key set to the target - the existing content and
      any comments carried by a round-trip mapping are preserved;
    - an unknown source version or a missing migration path raises a
      :class:`ConfigError` BEFORE anything is applied.

    ``source_version`` overrides the detected version (useful for dry-run
    previews of "what would change"). Saving the result is the CALLER's
    explicit decision through the existing backup + atomic-write path -
    loading and validating never rewrite a user's file.
    """
    detected = detect_version(document)
    source = str(source_version) if source_version is not None else detected
    path = migration_path(source, str(target_version))

    migrated = copy.deepcopy(document)
    for src, dst in path:
        step = _MIGRATIONS[(src, dst)]
        step_result = step(copy.deepcopy(migrated))
        if not isinstance(step_result, dict):
            raise ConfigError(
                f"The migration step '{src}' -> '{dst}' did not return a "
                f"mapping - the step is broken, nothing was migrated.")
        migrated = step_result
    migrated[CONFIG_VERSION_KEY] = str(target_version)
    return migrated


__all__ = [
    "CONFIG_VERSION_KEY",
    "LEGACY_VERSION",
    "CURRENT_VERSION",
    "register_migration",
    "registered_migrations",
    "reset_migrations",
    "known_versions",
    "detect_version",
    "validate_version_key",
    "migration_path",
    "migrate_document",
]
