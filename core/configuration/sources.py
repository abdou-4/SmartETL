"""Source management of the configuration document: read, add, update,
remove sources and update their incremental-extraction settings.
"""

from __future__ import annotations

from typing import Any
from ruamel.yaml.comments import CommentedMap
from connectors.base import ConfigError

from core.configuration.common import (  # noqa: F401
    _as_commented_mapping,
    _pipeline_of,
)

def get_sources(document: Any) -> list[dict]:
    """The configured sources as plain dictionaries (in configured order)."""
    sources = _pipeline_of(document).get("sources") or []
    return [dict(source) for source in sources
            if isinstance(source, dict)]

def find_source_index(document: Any, name: str) -> int | None:
    """Index of the source with this name, or ``None``."""
    for index, source in enumerate(_pipeline_of(document).get("sources")
                                    or []):
        if isinstance(source, dict) and source.get("name") == name:
            return index
    return None

def _ensure_unique_source_name(document: Any, name: str,
                               ignore_index: int | None = None) -> None:
    for index, source in enumerate(_pipeline_of(document).get("sources")
                                    or []):
        if isinstance(source, dict) and source.get("name") == name \
                and index != ignore_index:
            raise ConfigError(
                f"A source named '{name}' is already configured - source "
                f"names must be unique.")

def _as_source_mapping(source: dict) -> CommentedMap:
    """A source entry as a CommentedMap with 'name' and 'type' first."""
    ordered: dict[str, Any] = {}
    for key in ("name", "type"):
        if key in source:
            ordered[key] = source[key]
    for key, value in source.items():
        if key not in ("name", "type"):
            ordered[key] = value
    return _as_commented_mapping(ordered)

def add_source(document: Any, source: dict) -> None:
    """Append one source (rejects duplicate names). Does not validate
    connector semantics itself - ``save_config`` validates the whole file."""
    pipeline = _pipeline_of(document)
    name = str(source.get("name", "")).strip()
    if not name:
        raise ConfigError("A source needs a non-empty 'name'.")
    _ensure_unique_source_name(document, name)
    if not isinstance(pipeline.get("sources"), list):
        pipeline["sources"] = []
    pipeline["sources"].append(_as_source_mapping(source))

def update_source(document: Any, name: str, source: dict) -> None:
    """Replace one configured source, keeping its position in the list."""
    pipeline = _pipeline_of(document)
    index = find_source_index(document, name)
    if index is None:
        raise ConfigError(f"No source named '{name}' is configured.")
    new_name = str(source.get("name", "")).strip()
    if not new_name:
        raise ConfigError("A source needs a non-empty 'name'.")
    _ensure_unique_source_name(document, new_name, ignore_index=index)
    pipeline["sources"][index] = _as_source_mapping(source)

def remove_source(document: Any, name: str) -> None:
    """Remove ONE source entry from the YAML - never any underlying data.

    Files, database tables and records are NOT touched: removing a source
    only removes its configuration entry.
    """
    pipeline = _pipeline_of(document)
    index = find_source_index(document, name)
    if index is None:
        raise ConfigError(f"No source named '{name}' is configured.")
    del pipeline["sources"][index]

def update_source_incremental(document: Any, name: str,
                              incremental: dict | None) -> None:
    """Set (or remove) the ``incremental`` section of ONE configured source.

    Only the incremental section is touched - the rest of the source entry
    (DSN reference, query, ...) stays exactly as configured. ``None`` removes
    the section; an incremental dict with ``enabled: false`` is kept as an
    explicit, visible "off" switch.
    """
    pipeline = _pipeline_of(document)
    index = find_source_index(document, name)
    if index is None:
        raise ConfigError(f"No source named '{name}' is configured.")
    source = pipeline["sources"][index]
    if incremental is None or incremental == {}:
        if isinstance(source, dict) and "incremental" in source:
            del source["incremental"]
        return
    source["incremental"] = _as_commented_mapping(incremental)
