"""Multi-Flow management of the configuration document: flow CRUD, per-flow
sources / targets / transforms / execution sections, renaming and
duplication (a duplicated flow gets its own suffixed destinations).
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any
from ruamel.yaml.comments import CommentedMap
from connectors.base import ConfigError

from core.configuration.common import (  # noqa: F401
    _as_commented_mapping,
    _pipeline_of,
)

from core.configuration.sections import (  # noqa: F401
    _EXECUTION_ORDER,
)

from core.configuration.sources import (  # noqa: F401
    _as_source_mapping,
)

from core.configuration.targets import (  # noqa: F401
    _as_target_mapping,
)

# Canonical key order of one flow entry written by the service.
_FLOW_ORDER = ("name", "sources", "transforms", "target", "targets",
               "execution")

# The pipeline-level keys that BELONG to a flow once the document uses the
# flows form (they move into the implicit first flow on conversion).
_FLOW_PIPELINE_KEYS = ("sources", "transforms", "target", "targets",
                       "execution")

def uses_flows(document: Any) -> bool:
    """True when the pipeline uses the 'flows' Multi-Flow form (Phase B)."""
    flows = _pipeline_of(document).get("flows")
    return isinstance(flows, list) and bool(flows)

def get_flows(document: Any) -> list[dict]:
    """The configured flows as plain dictionaries, in configured order.

    A legacy pipeline (no 'flows' key) returns ``[]`` - its configuration
    is NOT reported as a flow here, because nothing has been migrated: the
    YAML keeps the legacy structure until the user explicitly adds a flow
    (see :func:`add_flow`).
    """
    flows = _pipeline_of(document).get("flows")
    if not isinstance(flows, list):
        return []
    return [copy.deepcopy(dict(flow)) for flow in flows
            if isinstance(flow, dict)]

def find_flow_index(document: Any, name: str) -> int | None:
    """Index of the flow with this name, or ``None``."""
    for index, flow in enumerate(get_flows(document)):
        if str(flow.get("name", "")) == str(name):
            return index
    return None

def _as_flow_mapping(flow: dict) -> CommentedMap:
    """A flow dict as a CommentedMap in the canonical key order."""
    ordered: dict[str, Any] = {}
    for key in _FLOW_ORDER:
        if key in flow:
            ordered[key] = flow[key]
    for key, value in flow.items():
        if key not in ordered:
            ordered[key] = value
    return _as_commented_mapping(ordered)

def _legacy_flow_of(pipeline: Any) -> dict | None:
    """The implicit flow of a legacy pipeline, as a plain dict.

    Carries the pipeline's own sources / transforms / target(s) / execution
    under the pipeline's name. ``None`` when the document already uses the
    flows form or when the legacy pipeline carries NO multi-flow-movable key
    at all (a brand-new document must not gain an empty pseudo-flow).
    """
    if isinstance(pipeline.get("flows"), list) and pipeline["flows"]:
        return None
    flow: dict[str, Any] = {}
    has_keys = False
    for key in _FLOW_PIPELINE_KEYS:
        if pipeline.get(key) is not None:
            flow[key] = copy.deepcopy(pipeline[key])
            has_keys = True
    if not has_keys:
        return None
    flow["name"] = (str(pipeline.get("name") or "").strip() or "main")
    return flow

def add_flow(document: Any, flow: dict) -> None:
    """Append one flow (rejects duplicate names).

    When the document still uses the LEGACY structure, it is converted to
    the flows form first: the pipeline's own sources, transforms,
    destinations and execution settings become the first (implicit) flow -
    under the pipeline's name - and the legacy keys are removed from the
    pipeline level. This is an EXPLICIT user action (never performed by
    merely loading or validating); the whole result is validated by
    ``save_config`` before anything is written.
    """
    pipeline = _pipeline_of(document)
    name = str(flow.get("name", "")).strip()
    if not name:
        raise ConfigError("A flow needs a non-empty 'name'.")
    existing = [str(entry.get("name", "")).strip()
                for entry in get_flows(document)]
    if name in existing:
        raise ConfigError(
            f"A flow named '{name}' is already configured - flow names "
            f"must be unique.")
    if not uses_flows(document):
        legacy = _legacy_flow_of(pipeline)
        flow_list = []
        if legacy is not None:
            flow_list.append(_as_flow_mapping(legacy))
            for key in _FLOW_PIPELINE_KEYS:
                if key in pipeline:
                    del pipeline[key]
        pipeline["flows"] = flow_list
    pipeline["flows"].append(_as_flow_mapping(flow))

def update_flow(document: Any, name: str, flow: dict) -> None:
    """Replace one configured flow, keeping its position in the list."""
    pipeline = _pipeline_of(document)
    index = find_flow_index(document, name)
    if index is None:
        raise ConfigError(f"No flow named '{name}' is configured.")
    new_name = str(flow.get("name", "")).strip()
    if not new_name:
        raise ConfigError("A flow needs a non-empty 'name'.")
    others = [str(entry.get("name", "")).strip()
              for i, entry in enumerate(get_flows(document)) if i != index]
    if new_name in others:
        raise ConfigError(
            f"A flow named '{new_name}' is already configured - flow names "
            f"must be unique.")
    pipeline["flows"][index] = _as_flow_mapping(flow)

def remove_flow(document: Any, name: str) -> None:
    """Remove ONE flow entry - never any underlying data.

    Files, database tables and records are NOT touched: removing a flow
    only removes its configuration entry. Removing the LAST flow is refused
    (a pipeline without any flow cannot run).
    """
    pipeline = _pipeline_of(document)
    index = find_flow_index(document, name)
    if index is None:
        raise ConfigError(f"No flow named '{name}' is configured.")
    if len(get_flows(document)) == 1:
        raise ConfigError(
            "Cannot remove the last flow - a pipeline needs at least one "
            "flow. Remove it directly in config.yaml if you really want a "
            "pipeline without any flow.")
    del pipeline["flows"][index]

def _flow_map_of(document: Any, name: str) -> CommentedMap:
    """The RAW flow mapping with this name (never a copy)."""
    pipeline = _pipeline_of(document)
    index = find_flow_index(document, name)
    if index is None:
        raise ConfigError(f"No flow named '{name}' is configured.")
    flow = pipeline["flows"][index]
    if not isinstance(flow, dict):
        raise ConfigError(f"The flow '{name}' is not a mapping.")
    return flow

def get_flow(document: Any, name: str) -> dict | None:
    """One configured flow as a plain (deep-copied) dictionary, or ``None``."""
    index = find_flow_index(document, name)
    if index is None:
        return None
    return get_flows(document)[index]

def rename_flow(document: Any, name: str, new_name: str) -> None:
    """Rename ONE flow, keeping its position and every other section.

    Only the 'name' key of this flow changes. NOTE: the incremental
    watermark namespace is derived from the flow name (Phase C), so a
    renamed flow starts with a FRESH watermark state - the state stored
    under the old name is kept in the state file (never deleted) but is no
    longer read by this flow.
    """
    flow = dict(get_flow(document, name) or {})
    new_name = str(new_name or "").strip()
    if not new_name:
        raise ConfigError("A flow needs a non-empty 'name'.")
    flow["name"] = new_name
    update_flow(document, name, flow)

def _suffix_destination_entry(entry: dict, suffix: str) -> None:
    """Suffix the output identity of ONE destination entry (Phase D).

    Only the three generic identity keys are adjusted - the connector
    semantics (DSN reference, mode, column_mapping, ...) stay exactly as
    copied: 'name' (the flow-local destination name), 'table' (a string
    suffix) and 'path' (the file stem). The result is validated by
    save_config like every other edit; the cross-flow output-collision
    checks of the engine stay authoritative.
    """
    if entry.get("name"):
        entry["name"] = f"{entry['name']}{suffix}"
    if entry.get("table"):
        entry["table"] = f"{entry['table']}{suffix}"
    if entry.get("path"):
        path = Path(str(entry["path"]))
        entry["path"] = str(path.with_name(f"{path.stem}{suffix}{path.suffix}")
                            if path.suffix else path.with_name(
                                path.name + suffix))

def duplicate_flow(document: Any, name: str, new_name: str,
                   *, adjust_destinations: bool = False) -> None:
    """Copy ONE flow under a new unique name (inserted right after it).

    The copy is a DEEP copy of the original configuration (sources,
    transforms, destinations, execution settings). It is pure
    configuration: no source file, table or destination record is read,
    copied or written. The duplicate runs independently of the original -
    its incremental watermarks start from scratch (its namespace is
    'pipeline::flow::new_name').

    ``adjust_destinations`` (Phase D, used by the interface): the copy's
    destination identity keys ('name', 'table', file 'path' stem) get a
    '_copy' suffix, so the duplicate does not collide with the original's
    output identity (two flows must never write the same file or table).
    The adjustment is generic string handling on the copied entry - the
    full result is validated by save_config before anything is written.
    """
    original = get_flow(document, name)
    if original is None:
        raise ConfigError(f"No flow named '{name}' is configured.")
    new_name = str(new_name or "").strip()
    if not new_name:
        raise ConfigError(
            "The duplicate needs its own non-empty name - give the copy of "
            f"'{name}' a new name before duplicating.")
    existing = [str(entry.get("name", "")).strip()
                for entry in get_flows(document)]
    if new_name in existing:
        raise ConfigError(
            f"A flow named '{new_name}' is already configured - flow names "
            f"must be unique.")
    duplicate = copy.deepcopy(original)
    duplicate["name"] = new_name
    if adjust_destinations:
        for key in ("target", "targets"):
            if key == "target" and isinstance(duplicate.get("target"), dict):
                _suffix_destination_entry(duplicate["target"], "_copy")
            elif key == "targets" and isinstance(duplicate.get("targets"),
                                                 list):
                for entry in duplicate["targets"]:
                    if isinstance(entry, dict):
                        _suffix_destination_entry(entry, "_copy")
    pipeline = _pipeline_of(document)
    index = find_flow_index(document, name)
    # add_flow is not used here: it would convert a legacy document; a
    # duplication only makes sense in an existing flows configuration.
    pipeline["flows"].insert(index + 1, _as_flow_mapping(duplicate))

def flow_sources(document: Any, flow_name: str) -> list[dict]:
    """The configured sources of ONE flow as plain dicts (in order)."""
    sources = _flow_map_of(document, flow_name).get("sources") or []
    return [dict(source) for source in sources if isinstance(source, dict)]

def find_flow_source_index(document: Any, flow_name: str,
                           source_name: str) -> int | None:
    """Index of this source INSIDE the flow, or ``None``."""
    for index, source in enumerate(flow_sources(document, flow_name)):
        if str(source.get("name", "")) == str(source_name):
            return index
    return None

def _ensure_unique_flow_source_name(document: Any, flow_name: str,
                                    source_name: str,
                                    ignore_index: int | None = None) -> None:
    for index, source in enumerate(flow_sources(document, flow_name)):
        if str(source.get("name", "")) == str(source_name) \
                and index != ignore_index:
            raise ConfigError(
                f"A source named '{source_name}' is already configured in "
                f"flow '{flow_name}' - source names must be unique inside a "
                f"flow.")

def add_flow_source(document: Any, flow_name: str, source: dict) -> None:
    """Append one source to ONE flow (rejects duplicate names in the flow)."""
    flow = _flow_map_of(document, flow_name)
    name = str(source.get("name", "")).strip()
    if not name:
        raise ConfigError("A source needs a non-empty 'name'.")
    _ensure_unique_flow_source_name(document, flow_name, name)
    if not isinstance(flow.get("sources"), list):
        flow["sources"] = []
    flow["sources"].append(_as_source_mapping(source))

def update_flow_source(document: Any, flow_name: str, name: str,
                       source: dict) -> None:
    """Replace one source of ONE flow, keeping its position."""
    flow = _flow_map_of(document, flow_name)
    index = find_flow_source_index(document, flow_name, name)
    if index is None:
        raise ConfigError(
            f"No source named '{name}' is configured in flow '{flow_name}'.")
    new_name = str(source.get("name", "")).strip()
    if not new_name:
        raise ConfigError("A source needs a non-empty 'name'.")
    _ensure_unique_flow_source_name(document, flow_name, new_name,
                                    ignore_index=index)
    flow["sources"][index] = _as_source_mapping(source)

def remove_flow_source(document: Any, flow_name: str, name: str) -> None:
    """Remove ONE source entry from ONE flow - never any underlying data.

    Files, database tables and records are NOT touched: removing a source
    only removes its configuration entry.
    """
    flow = _flow_map_of(document, flow_name)
    index = find_flow_source_index(document, flow_name, name)
    if index is None:
        raise ConfigError(
            f"No source named '{name}' is configured in flow '{flow_name}'.")
    del flow["sources"][index]

def update_flow_source_incremental(document: Any, flow_name: str,
                                   name: str,
                                   incremental: dict | None) -> None:
    """Set (or remove) the ``incremental`` section of ONE flow source."""
    flow = _flow_map_of(document, flow_name)
    index = find_flow_source_index(document, flow_name, name)
    if index is None:
        raise ConfigError(
            f"No source named '{name}' is configured in flow '{flow_name}'.")
    source = flow["sources"][index]
    if incremental is None or incremental == {}:
        if isinstance(source, dict) and "incremental" in source:
            del source["incremental"]
        return
    source["incremental"] = _as_commented_mapping(incremental)

def flow_targets(document: Any, flow_name: str) -> list[dict]:
    """The destinations of ONE flow as plain dicts ('target' as 1-entry)."""
    targets = _flow_map_of(document, flow_name).get("targets")
    if isinstance(targets, list):
        return [dict(target) for target in targets
                if isinstance(target, dict)]
    target = _flow_map_of(document, flow_name).get("target")
    return [dict(target)] if isinstance(target, dict) else []

def find_flow_target_index(document: Any, flow_name: str,
                           target_name: str) -> int | None:
    """Index of this destination INSIDE the flow, or ``None``."""
    for index, target in enumerate(flow_targets(document, flow_name)):
        if str(target.get("name", "")) == str(target_name):
            return index
    return None

def add_flow_target(document: Any, flow_name: str, target: dict) -> None:
    """Append one destination to ONE flow (rejects duplicate names).

    When the flow still uses the legacy single ``target`` key, it is
    converted to the ``targets`` list form first (the existing entry keeps
    its configuration; when it has no 'name', one is derived from its type).
    """
    flow = _flow_map_of(document, flow_name)
    name = str(target.get("name", "")).strip()
    if not name:
        raise ConfigError("A destination needs a non-empty 'name'.")
    if not (isinstance(flow.get("targets"), list) and flow["targets"]):
        legacy = dict(flow.get("target") or {})
        if legacy:
            legacy.setdefault(
                "name", f"{legacy.get('type', 'target')}_destination")
            flow["targets"] = [_as_target_mapping(legacy)]
        else:
            flow["targets"] = []
        if "target" in flow:
            del flow["target"]
    existing = [str(entry.get("name", "")).strip()
                for entry in flow["targets"]]
    if name in existing:
        raise ConfigError(
            f"A destination named '{name}' is already configured in flow "
            f"'{flow_name}' - destination names must be unique.")
    flow["targets"].append(_as_target_mapping(target))

def update_flow_target(document: Any, flow_name: str, name: str,
                       target: dict) -> None:
    """Replace one destination of ONE flow, keeping its position."""
    flow = _flow_map_of(document, flow_name)
    index = find_flow_target_index(document, flow_name, name)
    if index is None:
        raise ConfigError(
            f"No destination named '{name}' is configured in flow "
            f"'{flow_name}'.")
    new_name = str(target.get("name", "")).strip()
    if not new_name:
        raise ConfigError("A destination needs a non-empty 'name'.")
    others = [str(entry.get("name", "")).strip()
              for i, entry in enumerate(flow_targets(document, flow_name))
              if i != index]
    if new_name in others:
        raise ConfigError(
            f"A destination named '{new_name}' is already configured in "
            f"flow '{flow_name}' - destination names must be unique.")
    if not (isinstance(flow.get("targets"), list) and flow["targets"]):
        flow["target"] = _as_target_mapping(target)
        return
    flow["targets"][index] = _as_target_mapping(target)

def remove_flow_target(document: Any, flow_name: str, name: str) -> None:
    """Remove ONE destination entry from ONE flow - never any data.

    Files, database tables and records are NOT touched. Removing the LAST
    destination of the flow is refused (a flow without a destination cannot
    run; save_config would reject it as well).
    """
    flow = _flow_map_of(document, flow_name)
    index = find_flow_target_index(document, flow_name, name)
    if index is None:
        raise ConfigError(
            f"No destination named '{name}' is configured in flow "
            f"'{flow_name}'.")
    if len(flow_targets(document, flow_name)) == 1:
        raise ConfigError(
            f"Cannot remove the last destination of flow '{flow_name}' - "
            f"every flow needs at least one destination.")
    if not (isinstance(flow.get("targets"), list) and flow["targets"]):
        del flow["target"]
        return
    del flow["targets"][index]

def set_flow_target_column_mapping(document: Any, flow_name: str,
                                   name: str,
                                   mapping: dict | None) -> None:
    """Replace ONLY the ``column_mapping`` of ONE destination of ONE flow.

    Same contract as :func:`set_target_column_mapping`, scoped to a flow:
    only this flow's destination entry changes - the other flows, the
    pipeline-level sections and the AI settings stay untouched.
    """
    flow = _flow_map_of(document, flow_name)
    targets = flow.get("targets")
    entry = None
    if isinstance(targets, list) and targets:
        for candidate in targets:
            if isinstance(candidate, dict) \
                    and str(candidate.get("name", "")) == str(name):
                entry = candidate
                break
        if entry is None:
            raise ConfigError(
                f"No destination named '{name}' is configured in flow "
                f"'{flow_name}'.")
    else:
        entry = flow.get("target")
        if not isinstance(entry, dict):
            raise ConfigError(
                f"The flow '{flow_name}' has no destination to attach a "
                f"column mapping to.")
        if str(name) and str(entry.get("name", "")) != str(name):
            raise ConfigError(
                f"No destination named '{name}' is configured in flow "
                f"'{flow_name}'.")
    if mapping:
        entry["column_mapping"] = _as_commented_mapping(dict(mapping))
    elif "column_mapping" in entry:
        del entry["column_mapping"]

def get_flow_transforms(document: Any, flow_name: str) -> list[dict]:
    """The configured transforms of ONE flow as plain step dicts (deep)."""
    transforms = _flow_map_of(document, flow_name).get("transforms") or []
    if not isinstance(transforms, list):
        return []
    return [copy.deepcopy(dict(step)) for step in transforms
            if isinstance(step, dict)]

def set_flow_transforms(document: Any, flow_name: str,
                        steps: list[dict]) -> None:
    """Replace the transforms list of ONE flow (validated at save time)."""
    flow = _flow_map_of(document, flow_name)
    if not isinstance(steps, list):
        raise ConfigError("The transformation list must be a list of steps.")
    if not steps:
        if "transforms" in flow:
            del flow["transforms"]
        return
    flow["transforms"] = [_as_commented_mapping(dict(step))
                          for step in steps
                          if isinstance(step, dict)]

def get_flow_execution(document: Any, flow_name: str) -> dict:
    """The raw ``execution`` section of ONE flow (empty when absent)."""
    execution = _flow_map_of(document, flow_name).get("execution")
    return dict(execution) if isinstance(execution, dict) else {}

def set_flow_execution(document: Any, flow_name: str,
                       execution: dict) -> None:
    """Replace the ``execution`` section of ONE flow (empty removes it)."""
    flow = _flow_map_of(document, flow_name)
    if not execution:
        if "execution" in flow:
            del flow["execution"]
        return
    ordered: dict[str, Any] = {}
    for key in _EXECUTION_ORDER:
        if key in execution:
            ordered[key] = execution[key]
    for key, value in execution.items():
        if key not in ordered:
            ordered[key] = value
    flow["execution"] = _as_commented_mapping(ordered)
