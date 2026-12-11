"""Destination (target) management of the configuration document: read,
add, update, remove and column-mapping edits - for the legacy single
``pipeline.target`` AND the multi-destination ``pipeline.targets`` list.
"""

from __future__ import annotations

from typing import Any
from ruamel.yaml.comments import CommentedMap
from connectors.base import ConfigError

from core.configuration.common import (  # noqa: F401
    _as_commented_mapping,
    _harvest_trailing_comments,
    _pipeline_of,
)

def get_target(document: Any) -> dict | None:
    """The current raw target section (or ``None`` when missing)."""
    target = _pipeline_of(document).get("target")
    return dict(target) if isinstance(target, dict) else None

def set_target(document: Any, target: dict) -> None:
    """Replace ``pipeline.target`` (sources, transforms, quality untouched).

    The new target is written as a fresh mapping in the canonical key order
    (type first, then the connector fields). Comments attached INSIDE the
    replaced block do not survive the replacement (documented limitation);
    the comments that trailed the OLD target (e.g. the quality-section
    introduction) are re-attached to the new block, and every other comment
    in the file is preserved by the round-trip emitter.

    Phase 3.7: for a pipeline that already uses the 'targets' list, the new
    destination REPLACES the first list entry (the legacy key never comes
    back). A legacy 'target' pipeline keeps the legacy form.
    """
    pipeline = _pipeline_of(document)
    old_target = pipeline.get("target") if "target" in pipeline \
        else (pipeline["targets"][0]
              if isinstance(pipeline.get("targets"), list)
              and pipeline["targets"] else None)
    trailing_comments = (_harvest_trailing_comments(old_target)
                         if hasattr(old_target, "ca") else [])
    ordered: dict[str, Any] = {}
    if "type" in target:
        ordered["type"] = target["type"]
    for key, value in target.items():
        if key != "type":
            ordered[key] = value
    new_target = _as_commented_mapping(ordered)
    if trailing_comments:
        from ruamel.yaml.error import CommentMark
        from ruamel.yaml.tokens import CommentToken
        mark = CommentMark(0)
        tokens = [CommentToken(text, mark, None) for text in trailing_comments]
        new_target.ca.comment = [None, tokens]
    if isinstance(pipeline.get("targets"), list) and pipeline["targets"]:
        pipeline["targets"][0] = new_target
    else:
        pipeline["target"] = new_target

# Canonical key order of one destination entry written by the service.
_TARGET_ORDER_FIRST = ("name", "type")

def _legacy_targets_format(pipeline: Any) -> bool:
    """True when the pipeline still uses the legacy single 'target' key."""
    return not (isinstance(pipeline.get("targets"), list)
                and pipeline["targets"])

def uses_targets_list(document: Any) -> bool:
    """True when the pipeline already uses the 'targets' list form (3.7)."""
    return not _legacy_targets_format(_pipeline_of(document))

def get_targets(document: Any) -> list[dict]:
    """Every configured destination as plain dictionaries, in order.

    A legacy single ``target`` is returned as a one-entry list (its entry is
    returned exactly as configured - a missing 'name' is NOT invented here;
    the interface asks for one before saving in the list form).
    """
    pipeline = _pipeline_of(document)
    targets = pipeline.get("targets")
    if isinstance(targets, list):
        return [dict(target) for target in targets if isinstance(target, dict)]
    target = pipeline.get("target")
    return [dict(target)] if isinstance(target, dict) else []

def _as_target_mapping(target: dict) -> CommentedMap:
    """A destination entry as a CommentedMap with 'name' and 'type' first."""
    ordered: dict[str, Any] = {}
    for key in _TARGET_ORDER_FIRST:
        if key in target:
            ordered[key] = target[key]
    for key, value in target.items():
        if key not in _TARGET_ORDER_FIRST:
            ordered[key] = value
    return _as_commented_mapping(ordered)

def set_targets(document: Any, targets: list[dict]) -> None:
    """Replace the whole destination set with the 'targets' list form.

    Sources, transforms, quality, execution and every other section stay
    untouched. The legacy ``target`` key is REMOVED: from this save on, the
    pipeline uses the multi-destination form (a one-entry list is valid and
    behaves exactly like the legacy form at run time). Every entry needs a
    unique, non-empty name; connector semantics are validated by
    ``save_config`` through the engine's ``validate_config``.
    """
    pipeline = _pipeline_of(document)
    names = [str(target.get("name", "")).strip() for target in targets]
    if not names:
        raise ConfigError(
            "A pipeline needs at least one destination - the destination "
            "list cannot be empty.")
    for target, name in zip(targets, names):
        if not name:
            raise ConfigError(
                "Every destination needs a non-empty 'name' - give the "
                "destination a name before saving.")
    if len(set(names)) != len(names):
        raise ConfigError(
            "Destination names must be unique - two destinations carry the "
            "same name.")
    if "target" in pipeline:
        del pipeline["target"]
    pipeline["targets"] = [_as_target_mapping(target) for target in targets]

def find_target_index(document: Any, name: str) -> int | None:
    """Index of the destination with this name, or ``None``."""
    for index, target in enumerate(get_targets(document)):
        if str(target.get("name", "")) == name:
            return index
    return None

def add_target(document: Any, target: dict) -> None:
    """Append one destination (rejects duplicate names).

    When the pipeline still uses the legacy ``target`` key, it is converted
    to the list form first (the legacy entry keeps its configuration; when
    it has no 'name', one is derived from its type so the list stays valid).
    """
    pipeline = _pipeline_of(document)
    name = str(target.get("name", "")).strip()
    if not name:
        raise ConfigError("A destination needs a non-empty 'name'.")
    if _legacy_targets_format(pipeline):
        legacy = dict(pipeline.get("target") or {})
        if legacy:
            legacy.setdefault(
                "name", f"{legacy.get('type', 'target')}_destination")
            pipeline["targets"] = [_as_target_mapping(legacy)]
            del pipeline["target"]
        else:
            pipeline["targets"] = []
    existing = [str(entry.get("name", "")).strip()
                for entry in pipeline["targets"]]
    if name in existing:
        raise ConfigError(
            f"A destination named '{name}' is already configured - "
            f"destination names must be unique.")
    pipeline["targets"].append(_as_target_mapping(target))

def update_target(document: Any, name: str, target: dict) -> None:
    """Replace one configured destination, keeping its position."""
    pipeline = _pipeline_of(document)
    index = find_target_index(document, name)
    if index is None:
        raise ConfigError(f"No destination named '{name}' is configured.")
    new_name = str(target.get("name", "")).strip()
    if not new_name:
        raise ConfigError("A destination needs a non-empty 'name'.")
    others = [str(entry.get("name", "")).strip()
              for i, entry in enumerate(get_targets(document)) if i != index]
    if new_name in others:
        raise ConfigError(
            f"A destination named '{new_name}' is already configured - "
            f"destination names must be unique.")
    # Works for both formats: the legacy form has exactly one entry.
    if _legacy_targets_format(pipeline):
        pipeline["target"] = _as_target_mapping(target)
        return
    pipeline["targets"][index] = _as_target_mapping(target)

def remove_target(document: Any, name: str) -> None:
    """Remove ONE destination entry - never any underlying data.

    Files, database tables and records are NOT touched: removing a
    destination only removes its configuration entry. Removing the LAST
    destination is refused (a pipeline without a destination cannot run).
    """
    pipeline = _pipeline_of(document)
    index = find_target_index(document, name)
    if index is None:
        raise ConfigError(f"No destination named '{name}' is configured.")
    if len(get_targets(document)) == 1:
        raise ConfigError(
            "Cannot remove the last destination - a pipeline needs at least "
            "one destination. Remove it directly in config.yaml if you "
            "really want a pipeline without any output.")
    if _legacy_targets_format(pipeline):
        del pipeline["target"]
        return
    del pipeline["targets"][index]

def set_target_column_mapping(document: Any, name: str,
                              mapping: dict | None) -> None:
    """Replace ONLY the ``column_mapping`` of ONE destination (Phase 4.1).

    Used by the AI Schema Mapping page after the user approved a proposal.
    The destination entry keeps its name, connector settings, loading mode
    and every other key - only the ``column_mapping`` value changes, so the
    other destinations (and the rest of the pipeline: sources, transforms,
    quality, execution, ai) stay untouched.

    ``name`` selects the destination (``find_target_index`` semantics; the
    legacy single-target form works through the same lookup when the entry
    carries no name - pass its configured name or ``""`` to address the
    first entry). ``mapping`` is the approved mapping as plain dict
    (DataFrame column -> destination column); ``None`` or an empty dict
    REMOVES the ``column_mapping`` key instead of writing an empty value.
    """
    pipeline = _pipeline_of(document)
    targets = pipeline.get("targets")
    if isinstance(targets, list) and targets:
        index = None
        for i, entry in enumerate(targets):
            if isinstance(entry, dict) \
                    and str(entry.get("name", "")) == str(name):
                index = i
                break
        if index is None and str(name) == "" and len(targets) == 1 \
                and isinstance(targets[0], dict) \
                and not targets[0].get("name"):
            index = 0
        if index is None:
            raise ConfigError(
                f"No destination named '{name}' is configured.")
        entry = targets[index]
    else:
        entry = pipeline.get("target")
        if not isinstance(entry, dict):
            raise ConfigError(
                "The configuration has no destination to attach a column "
                "mapping to.")
        if str(name) and str(entry.get("name", "")) != str(name):
            raise ConfigError(
                f"No destination named '{name}' is configured.")
    if mapping:
        entry["column_mapping"] = _as_commented_mapping(dict(mapping))
    elif "column_mapping" in entry:
        del entry["column_mapping"]
