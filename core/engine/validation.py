"""Configuration validation - the ONE authoritative validator.

``validate_config`` checks the whole configuration against the connector
registries (types, required options, loading modes, multi-destination
rules, multi-flow rules, file collisions) and returns the normalized
pipeline dictionary. Both the CLI (``validate-config``) and the
configuration service (before every save) use exactly this function,
so nothing invalid can reach a run.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any
# Phase 2: the Data Profiling and Quality Engine lives in the profiling/
# package - pure pandas, deterministic, no database access and no Streamlit.
# etl.py orchestrates it with the existing extractors and transformers; the
# profiling package never imports etl, so there is no import cycle.
from profiling import validate_quality_section
# Phase 3.1: the connector architecture. The source and destination
# implementations (and the generic SQLAlchemy helpers) moved into the
# connectors/ package; this engine resolves them through the registries.
# The public function names are re-exported below so every existing caller
# (tests, app.py) keeps working unchanged.
from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        get_destination_connector, get_source_connector)
from connectors.base import ConfigError
# Phase 4.0: the optional top-level 'ai' section is validated by the AI
# package's own configuration module - a dependency-free module (standard
# library only), so validating the AI settings never pulls an AI SDK and a
# missing or broken AI setup can never affect the ETL engine. Configurations
# WITHOUT an 'ai' section stay valid exactly as before; the AI layer itself
# is disabled by default and only ever activated through the interface.
from ai.config import validate_ai_section as _validate_ai_section

from core.recovery.retry import validate_retry_config

# Phase 3 (extensibility): the configuration format version. The checks are
# READ-ONLY and non-breaking: a configuration without a 'version' key (every
# existing file) stays valid exactly as before; a present key must be a
# known 'MAJOR.MINOR' string. Loading/validation never rewrites files -
# migration is an explicit, caller-driven step (see core.configuration.schema).
from core.configuration.schema import (  # noqa: F401
    CURRENT_VERSION as _CONFIG_CURRENT_VERSION,
    LEGACY_VERSION as _CONFIG_LEGACY_VERSION,
    detect_version as _detect_config_version,
    validate_version_key as _validate_config_version_key,
)

from core.engine.config_loading import (  # noqa: F401
    _expand_env,
)

from core.engine.settings import (  # noqa: F401
    DEFAULT_BATCH_SIZE,
    DEFAULT_STATE_PATH,
    SUPPORTED_SOURCE_TYPES,
    SUPPORTED_TARGET_TYPES,
    _FILE_PATH_DESTINATION_TYPES,
    _FILE_PATH_SOURCE_TYPES,
)

from transformations.registry import (  # noqa: F401
    TRANSFORMS,
)

def _validate_transforms(raw_transforms: Any, errors: list[str],
                         list_message: str =
                         "'pipeline.transforms' must be a list of steps.") -> None:
    """Check every transform step against the registry (name + allowed options).

    ``list_message`` lets a Multi-Flow caller (Phase B) report a malformed
    step LIST under its own flow label; the per-step messages below are
    context-free ('Transform step 1 ...') and shared by both forms.
    """
    if raw_transforms is None:
        return
    if not isinstance(raw_transforms, list):
        errors.append(list_message)
        return

    for index, step in enumerate(raw_transforms, start=1):
        if not isinstance(step, dict):
            errors.append(f"Transform step {index} must be a mapping, got {step!r}.")
            continue

        name = step.get("step")
        if not name:
            errors.append(f"Transform step {index} has no 'step' name.")
            continue
        if name not in TRANSFORMS:
            available = ", ".join(sorted(TRANSFORMS))
            errors.append(
                f"Transform step {index}: unknown transformation '{name}'. "
                f"Available transformations: {available}."
            )
            continue

        allowed = TRANSFORMS[name][1]
        unknown = sorted(set(step) - {"step"} - allowed)
        if unknown:
            errors.append(
                f"Transform step {index} ('{name}'): unsupported option(s) "
                f"{', '.join(unknown)}. Allowed options: {', '.join(sorted(allowed)) or 'none'}."
            )

        # Parameter-level validation (presence + types), so a malformed step
        # fails at validate-config time instead of in the middle of the run.
        parameters = {key: value for key, value in step.items() if key != "step"}
        validator = TRANSFORMS[name][2]
        for message in validator(parameters):
            errors.append(f"Transform step {index} ('{name}'): {message}")

def _validate_execution(raw: Any, errors: list[str],
                        context: str = "pipeline.execution") -> None:
    """Check the optional ``pipeline.execution`` section at config time.

    ``context`` is the configuration path used in every message - a flow
    (Phase B) passes ``Flow '<name>'.execution`` so the user always knows
    WHICH flow's execution settings were rejected. The legacy default keeps
    the historical ``pipeline.execution`` wording unchanged.

    Shape::

        execution:
          batch:
            enabled: true
            size: 10000
          retries:
            max_attempts: 3
            initial_delay_seconds: 1
            backoff_multiplier: 2
            max_delay_seconds: 30
          state_path: state/watermarks.json

    An absent section keeps the historical behaviour: full-DataFrame
    extraction, no retries, default state location.
    """
    if raw is None:
        return
    if not isinstance(raw, dict):
        errors.append(f"'{context}' must be a mapping with the "
                      "optional keys batch, retries and state_path.")
        return
    for key in sorted(set(raw) - {"batch", "retries", "state_path"}):
        errors.append(f"'{context}': unknown option '{key}'.")

    batch = raw.get("batch")
    if batch is not None:
        if not isinstance(batch, dict):
            errors.append(f"'{context}.batch' must be a mapping with "
                          "'enabled' and 'size'.")
        else:
            for key in sorted(set(batch) - {"enabled", "size"}):
                errors.append(
                    f"'{context}.batch': unknown option '{key}'.")
            enabled = batch.get("enabled", False)
            if not isinstance(enabled, bool):
                errors.append(
                    f"'{context}.batch.enabled' must be a boolean.")
            size = batch.get("size", DEFAULT_BATCH_SIZE)
            if isinstance(size, bool) or not isinstance(size, int) or size < 1:
                errors.append(
                    f"'{context}.batch.size' must be a positive "
                    f"integer, got {size!r}.")

    retry_errors, _policy = validate_retry_config(
        raw.get("retries"), context=f"{context}.retries")
    errors.extend(retry_errors)

    state_path = raw.get("state_path")
    if state_path is not None and (not isinstance(state_path, str)
                                   or not state_path.strip()):
        errors.append(
            f"'{context}.state_path' must be a non-empty file path "
            "(relative paths resolve against the configuration file's "
            "directory).")

def _normalized_execution(raw: Any, base_dir: Path) -> dict:
    """Normalized execution settings with defaults filled in."""
    raw = raw if isinstance(raw, dict) else {}
    batch_raw = raw.get("batch") if isinstance(raw.get("batch"), dict) else {}
    retry_errors, retry_policy = validate_retry_config(raw.get("retries"))
    state_path = str(raw.get("state_path") or DEFAULT_STATE_PATH)
    path = Path(state_path)
    if not path.is_absolute():
        path = base_dir / path
    return {
        "batch": {
            "enabled": bool(batch_raw.get("enabled", False)),
            "size": int(batch_raw.get("size", DEFAULT_BATCH_SIZE)),
        },
        "retries": retry_policy,
        "state_path": str(path),
    }

def _normalized_file_path(value: Any, base_dir: Path) -> Path:
    """Absolute, fully normalized form of a configured file path.

    Relative paths resolve against the configuration file's directory;
    ``Path.resolve()`` additionally collapses ``.``, ``..`` and repeated
    separators, so ``outputs/../warehouse.db`` and ``warehouse.db`` compare
    equal.
    """
    path = Path(str(value or ""))
    if not path.is_absolute():
        path = base_dir / path
    return path.resolve()

def _reject_source_destination_file_collision(sources: list,
                                              targets: list,
                                              base_dir: Path,
                                              source_flows: list[str] | None = None,
                                              target_flows: list[str] | None = None) -> None:
    """Refuse a destination file that a configured source also uses.

    Phase 3.3.1: this protection covers EVERY file-backed source (CSV,
    JSON, Excel, Parquet, SQLite) against EVERY file-backed destination
    (SQLite, DuckDB, Parquet) - a load that would overwrite one of the
    pipeline's own configured inputs is always dangerous, whatever the
    technology. Phase 3.7: it covers EVERY configured destination, not just
    the legacy single 'target'. Phase B: it covers every flow of a
    Multi-Flow configuration against every other flow as well (a flow's
    destination must never overwrite ANY flow's source, including its own).
    Paths are compared in their resolved form relative to the configuration
    file's directory. The check runs in validate_config, before any
    extraction or loading happens. The ``*_flows`` lists carry one flow
    name per source/target entry (Multi-Flow only); a name is appended to
    the error message so the user knows which flow is involved.
    """
    for index, target in enumerate(targets):
        if not isinstance(target, dict) \
                or target.get("type") not in _FILE_PATH_DESTINATION_TYPES:
            continue
        target_flow = target_flows[index] if target_flows else ""
        target_suffix = f" of flow '{target_flow}'" if target_flow else ""
        target_path = _normalized_file_path(target.get("path"), base_dir)
        for source_index, source in enumerate(sources):
            if not isinstance(source, dict) \
                    or source.get("type") not in _FILE_PATH_SOURCE_TYPES:
                continue
            source_path = _normalized_file_path(source.get("path"), base_dir)
            if source_path == target_path:
                source_flow = (source_flows[source_index]
                               if source_flows else "")
                source_suffix = (f" of flow '{source_flow}'"
                                 if source_flow else "")
                raise ConfigError(
                    f"The {target.get('type')} destination file "
                    f"'{target_path}'{target_suffix} is also configured as "
                    f"the {source.get('type')} source "
                    f"'{source.get('name')}'{source_suffix}. A pipeline "
                    f"never overwrites one of its own configured inputs - "
                    f"choose a different destination path."
                )

def _pipeline_targets(pipeline: dict) -> list[dict]:
    """Every configured destination of a pipeline, in configured order.

    Phase 3.7: the destinations come from ``pipeline.targets`` (the new
    multi-destination list). The legacy single ``pipeline.target`` is
    accepted too and behaves exactly like a one-entry list. The two keys are
    never both present in a validated configuration (validate_config rejects
    the ambiguous combination).
    """
    targets = pipeline.get("targets")
    if isinstance(targets, list) and targets:
        return [target for target in targets if isinstance(target, dict)]
    target = pipeline.get("target")
    return [target] if isinstance(target, dict) else []

def _target_label(target: dict, index: int) -> str:
    """Human-readable, secret-free label of one destination configuration."""
    name = str(target.get("name") or "").strip()
    return name if name else f"#{index}"

def _destination_identity(target: dict) -> str:
    """Comparable output identity of one destination configuration.

    File destinations compare by their resolved path, database destinations
    by type + DSN + schema + table. Shared by the within-one-destination-set
    check and the Multi-Flow cross-flow check (Phase B).
    """
    type_name = target.get("type")
    if type_name in _FILE_PATH_DESTINATION_TYPES:
        return f"file:{_normalized_file_path(target.get('path'), Path('.').resolve())}"
    return (f"db:{type_name}:{target.get('dsn', '')}:"
            f"{target.get('schema', '')}:{target.get('table', '')}")

def _reject_duplicate_destinations(targets: list[dict]) -> None:
    """Refuse two destinations that write to the SAME output identity.

    Phase 3.7: two fan-out destinations writing the same file, or the same
    database table, would race on every run (concurrent writes, duplicated
    appends, alternating overwrites). The identity is compared AFTER
    normalization: resolved file paths and expanded DSNs. No credential is
    ever included in the error message.
    """
    seen: dict[str, str] = {}
    for index, target in enumerate(targets, start=1):
        label = _target_label(target, index)
        identity = _destination_identity(target)
        previous = seen.get(identity)
        if previous is not None:
            raise ConfigError(
                f"Destinations '{previous}' and '{label}' write to the same "
                f"output identity - two destinations of one pipeline must "
                f"never target the same file or the same database table. "
                f"Give one of them a different path/table."
            )
        seen[identity] = label

def _reject_cross_flow_duplicate_destinations(flows: list[dict]) -> None:
    """Refuse two flows that write to the SAME output identity (Phase B).

    Flows are independent pipelines inside one configuration, but two flows
    racing on the same file or the same database table would break both -
    for exactly the same reason one flow's destinations must differ. The
    identity comparison is the same one used within a single destination
    set (:func:`_destination_identity`), so no duplicate logic exists.
    """
    seen: dict[str, str] = {}
    for flow in flows:
        flow_name = str(flow.get("name", "?"))
        for target in flow.get("targets") or []:
            identity = _destination_identity(target)
            previous = seen.get(identity)
            if previous is not None:
                raise ConfigError(
                    f"Flows '{previous}' and '{flow_name}' write to the "
                    f"same output identity - two flows of one pipeline must "
                    f"never target the same file or the same database table. "
                    f"Give one of them a different path/table."
                )
            seen[identity] = flow_name

def _validate_source_entries(raw_sources: Any, errors: list[str],
                             missing_message: str) -> None:
    """The per-source configuration checks, shared by the legacy pipeline
    and by every flow of a Multi-Flow configuration (Phase B).

    ``missing_message`` is reported when the sources are not a non-empty
    list - the legacy caller keeps the historical ``'pipeline.sources'``
    wording, a flow reports under its own label. Every per-entry message is
    context-free ('Source ...': the labels come from the source names), so
    both forms share this one implementation and no connector logic is
    duplicated anywhere.
    """
    if not isinstance(raw_sources, list) or not raw_sources:
        errors.append(missing_message)
        raw_sources = []

    for index, source in enumerate(raw_sources, start=1):
        if not isinstance(source, dict):
            errors.append(f"Source {index} must be a mapping, got {source!r}.")
            continue

        label = source.get("name") or f"#{index}"
        if not source.get("name"):
            errors.append(f"Source {index}: 'name' is required.")

        source_type = source.get("type")
        connector_class = SOURCE_CONNECTORS.get(source_type)
        if connector_class is None:
            errors.append(
                f"Source '{label}': unsupported type {source_type!r}. "
                f"Supported types: {', '.join(sorted(SUPPORTED_SOURCE_TYPES))}."
            )
            continue

        # Phase 3.1: required and optional options, plus the connector's own
        # semantic checks, come from the registered connector class.
        for key in sorted(connector_class.required_options):
            if not source.get(key):
                errors.append(f"Source '{label}' ({source_type}): '{key}' is required.")

        for key in sorted(set(source) - {"name", "type"}
                          - connector_class.required_options
                          - connector_class.optional_options):
            errors.append(f"Source '{label}': unknown option '{key}'.")

        errors.extend(connector_class().validate_config(source))

def _validate_destination_entry(entry: dict, dest_label: str,
                                errors: list[str]) -> None:
    """The connector-level checks of ONE 'targets' list entry.

    Shared by the legacy pipeline and by every flow (Phase B): the message
    labels are the destination names ('Destination ...'), identical in both
    forms.
    """
    target_type = entry.get("type")
    destination_class = DESTINATION_CONNECTORS.get(target_type)
    if destination_class is None:
        errors.append(
            f"Destination '{dest_label}': unsupported type "
            f"{target_type!r}. Supported types: "
            f"{', '.join(sorted(SUPPORTED_TARGET_TYPES))}.")
        return
    for key in sorted(destination_class.required_options):
        if not entry.get(key):
            errors.append(
                f"Destination '{dest_label}' ({target_type}): "
                f"'{key}' is required.")
    unknown_target_options = sorted(
        set(entry) - {"type", "name"}
        - set(destination_class.required_options)
        - set(destination_class.optional_options))
    for key in unknown_target_options:
        errors.append(
            f"Destination '{dest_label}': unknown option '{key}'.")
    errors.extend(destination_class().validate_config(entry))

def _validate_single_destination(target: dict, errors: list[str],
                                 where: str = "") -> None:
    """The connector-level checks of ONE single-'target' mapping.

    ``where`` prefixes every message: the legacy caller keeps the
    historical ``'target...'`` wording (empty prefix), a flow (Phase B)
    passes ``"Flow '<name>': "`` so the user knows which flow was rejected.
    """
    target_type = target.get("type")
    destination_class = DESTINATION_CONNECTORS.get(target_type)
    if destination_class is None:
        errors.append(
            f"{where}'target.type': unsupported value {target_type!r}. "
            f"Supported types: "
            f"{', '.join(sorted(SUPPORTED_TARGET_TYPES))}.")
        return
    # Phase 3.1: the destination connector declares its required options
    # (dsn, table), its supported loading modes and any further target
    # checks (allow_empty_refresh, column_mapping).
    for key in sorted(destination_class.required_options):
        if not target.get(key):
            errors.append(f"{where}'target.{key}' is required.")

    # Phase 3.3.1: like the sources, a destination rejects every option its
    # connector does not declare - a typo such as 'schmea: analytics' is an
    # error, not a silently ignored key. Phase 3.7: an optional 'name' is
    # accepted on the legacy single target too (a one-destination pipeline
    # may already carry one for display purposes).
    unknown_target_options = sorted(
        set(target) - {"type", "name"}
        - set(destination_class.required_options)
        - set(destination_class.optional_options))
    for key in unknown_target_options:
        errors.append(f"{where}'target': unknown option '{key}'.")

    errors.extend(destination_class().validate_config(target))

# The legacy pipeline keys a flows configuration must NOT mix with: every
# flow carries its own sources, transforms, destinations and execution
# settings, so a top-level occurrence of any of them is ambiguous.
_FLOW_LEGACY_KEYS = ("sources", "transforms", "target", "targets", "execution")

# The keys of one flow mapping (validate_config rejects everything else,
# exactly like every source/destination option is checked).
_FLOW_ALLOWED_KEYS = frozenset(
    {"name", "sources", "transforms", "target", "targets", "execution"})

def _flow_label(raw_flow: dict, index: int) -> str:
    """A flow's display label for error messages ('#index' when unnamed)."""
    return str(raw_flow.get("name") or "").strip() or f"#{index}"

def _validate_flow_destinations(raw_target: Any, raw_targets: Any,
                                flow_label: str, errors: list[str]) -> None:
    """Destination checks of ONE flow ('target' and/or 'targets').

    The same semantics as the pipeline-level Phase 3.7 destinations - a
    single 'target' mapping or a 'targets' list, never both, never none -
    reported under the flow's own label so the user always knows WHICH
    flow's destinations were rejected. The connector-level checks themselves
    are shared with the legacy form (no duplicate destination logic).
    """
    if raw_target is not None and raw_targets is not None:
        errors.append(
            f"Flow '{flow_label}': 'target' and 'targets' are both "
            f"configured - this is ambiguous. Configure either the single "
            f"'target' mapping or the 'targets' list, never both.")
    elif raw_target is None and raw_targets is None:
        errors.append(
            f"Flow '{flow_label}': a destination is missing - configure "
            f"'target' (the single destination mapping) or 'targets' (the "
            f"destination list). Every flow loads into its own "
            f"destination.")
    elif raw_targets is not None:
        if not isinstance(raw_targets, list) or not raw_targets:
            errors.append(
                f"Flow '{flow_label}': 'targets' must be a non-empty list "
                f"of destination mappings.")
            raw_targets = []
        seen_names: set[str] = set()
        for index, entry in enumerate(raw_targets, start=1):
            if not isinstance(entry, dict):
                errors.append(
                    f"Flow '{flow_label}' targets entry {index} must be a "
                    f"mapping, got {entry!r}.")
                continue
            label = str(entry.get("name") or "").strip()
            if not label:
                errors.append(
                    f"Flow '{flow_label}' targets entry {index}: 'name' is "
                    f"required - every destination of a flow needs a "
                    f"unique, non-empty name.")
            elif label in seen_names:
                errors.append(
                    f"Flow '{flow_label}' targets entry {index}: destination "
                    f"name '{label}' is used twice - destination names must "
                    f"be unique.")
            seen_names.add(label)
            _validate_destination_entry(entry, label or f"#{index}", errors)
    else:
        if not isinstance(raw_target, dict):
            errors.append(
                f"Flow '{flow_label}': 'target' is missing or is not a "
                f"mapping.")
        else:
            _validate_single_destination(
                raw_target, errors, where=f"Flow '{flow_label}': ")

def _validate_flow(raw_flow: Any, index: int, errors: list[str],
                   seen_names: set[str]) -> None:
    """The configuration checks of ONE 'pipeline.flows' entry (Phase B).

    A flow is a complete pipeline section under its own unique name:
    required non-empty 'name', its own 'sources' (non-empty, connector
    validated), optional 'transforms' (registry validated), its own
    destination configuration ('target' or 'targets') and optional
    'execution' settings. Unknown keys are rejected, so a typo can never
    pass silently.
    """
    if not isinstance(raw_flow, dict):
        errors.append(f"Flow {index} must be a mapping, got {raw_flow!r}.")
        return

    label = str(raw_flow.get("name") or "").strip()
    if not label:
        errors.append(
            f"Flow {index}: 'name' is required - every flow needs a "
            f"unique, non-empty name so sources, destinations and the "
            f"future execution engine can address it.")
    elif label in seen_names:
        errors.append(
            f"Flow {index}: flow name '{label}' is used twice - flow names "
            f"must be unique.")
    seen_names.add(label)
    flow_label = _flow_label(raw_flow, index)

    unknown = sorted(set(raw_flow) - _FLOW_ALLOWED_KEYS)
    if unknown:
        errors.append(
            f"Flow '{flow_label}': unknown option(s) {', '.join(unknown)}. "
            f"A flow supports: name, sources, transforms, target, targets, "
            f"execution.")

    _validate_source_entries(
        raw_flow.get("sources"), errors,
        f"Flow '{flow_label}': 'sources' must be a non-empty list.")

    _validate_transforms(
        raw_flow.get("transforms"), errors,
        list_message=f"Flow '{flow_label}': 'transforms' must be a list of "
                     f"steps.")

    _validate_execution(raw_flow.get("execution"), errors,
                        context=f"Flow '{flow_label}'.execution")

    _validate_flow_destinations(raw_flow.get("target"),
                                raw_flow.get("targets"), flow_label, errors)

def _validate_flows_pipeline(pipeline: dict, raw_flows: Any,
                             errors: list[str]) -> None:
    """Validate a Multi-Flow configuration ('pipeline.flows', Phase B).

    A flows configuration must NOT repeat the legacy pipeline keys (each
    flow carries them itself) - the combination is ambiguous and rejected.
    'flows' itself must be a non-empty list of flow mappings with unique,
    non-empty names.
    """
    for key in _FLOW_LEGACY_KEYS:
        if pipeline.get(key) is not None:
            errors.append(
                f"'pipeline.flows' and 'pipeline.{key}' are both configured "
                f"- this is ambiguous. A Multi-Flow pipeline keeps its "
                f"sources, transforms, destinations and execution settings "
                f"INSIDE the flows: configure either the legacy "
                f"single-pipeline keys or the 'flows' list, never both.")
    if not isinstance(raw_flows, list) or not raw_flows:
        errors.append(
            "'pipeline.flows' must be a non-empty list of flow mappings.")
        return
    seen_names: set[str] = set()
    for index, raw_flow in enumerate(raw_flows, start=1):
        _validate_flow(raw_flow, index, errors, seen_names)

def _reject_flow_execution(pipeline: dict) -> None:
    """Refuse the READ-ONLY analysis commands without a flow selection.

    Phase D: the analysis commands (profile, quality-check, dry-run,
    inspect-source) are flow-scoped - they read exactly ONE flow's
    configured sources and transformed result. A Multi-Flow configuration
    therefore needs an explicit flow selection; refusing here avoids
    silently mixing sources of different flows into one analysis.

    A legacy pipeline ALWAYS keeps its pipeline-level sources (the engine
    consumes them unchanged); its implicit flow never triggers the guard.
    """
    if pipeline.get("flows") and not pipeline.get("sources"):
        names = ", ".join(str(entry.get("name"))
                          for entry in pipeline.get("flows") or [])
        raise ConfigError(
            "This configuration uses 'pipeline.flows' (Multi-Flow): the "
            "read-only analysis commands (profile, dry-run, quality-check, "
            "inspect-source) analyze exactly ONE flow at a time. Select a "
            f"flow with --flow FLOW_NAME. Configured flows: {names}. "
            "Nothing was read.")

def _analysis_pipeline_view(config: dict, flow: str | None,
                            command: str) -> tuple[dict, str | None]:
    """Pipeline view + flow label for one flow-scoped analysis command.

    Phase D. Returns ``(pipeline_view, flow_label)``:

    - a LEGACY configuration accepts ``flow=None`` (the historical
      behaviour) or the pipeline name (its one implicit flow); the view is
      the pipeline itself, the label is ``None``;
    - a Multi-Flow configuration REQUIRES a known flow name - an empty or
      unknown name fails BEFORE any extraction; the view is a plain-dict
      copy of the pipeline whose sources/transforms/destination(s) come
      from the selected flow. The quality section stays PROJECT-level (the
      configuration model keeps quality rules shared by every flow), so
      the precedence is explicit: flow sources in, project rules judge.

    The view never mutates the validated configuration: every flow section
    is deep-copied, exactly like the Phase B normalization does.
    """
    pipeline = config["pipeline"]
    flows = pipeline.get("flows") or []
    explicit = bool(flows) and not flows[0].get("implicit")
    if not explicit:
        if flow is not None:
            pipeline_name = str(pipeline.get("name", "(unnamed)"))
            if not isinstance(flow, str) or not flow.strip():
                raise ConfigError(
                    "No flow was selected: give the pipeline name to "
                    f"analyze the single implicit flow of '{pipeline_name}'."
                    " Nothing was read.")
            if flow.strip() != pipeline_name:
                raise ConfigError(
                    f"Unknown flow '{flow.strip()}': the pipeline "
                    f"'{pipeline_name}' is a legacy single-pipeline "
                    f"configuration (its one implicit flow is named after "
                    f"the pipeline). Nothing was read.")
        return pipeline, None
    if not isinstance(flow, str) or not flow.strip():
        _reject_flow_execution(pipeline)
    selected = _select_flows(flows, flow)
    view = dict(pipeline)
    entry = selected[0]
    view["sources"] = copy.deepcopy(entry.get("sources") or [])
    view["transforms"] = copy.deepcopy(entry.get("transforms") or [])
    if entry.get("targets") is not None:
        view["targets"] = copy.deepcopy(entry.get("targets"))
        view.pop("target", None)
    else:
        view["target"] = copy.deepcopy(entry.get("target"))
        view.pop("targets", None)
    if entry.get("execution") is not None:
        view["execution"] = copy.deepcopy(entry.get("execution"))
    else:
        view.pop("execution", None)
    return view, str(entry.get("name"))

def _normalized_flow(raw_flow: dict, base_dir: Path) -> dict:
    """Normalized copy of one flow (Phase B).

    The flow's sources and destinations are normalized through their OWN
    connectors (environment expansion, relative paths against the
    configuration directory, defaults) and its execution settings get the
    same defaults as a pipeline-level section. The normalized flow always
    carries 'targets' (the full list); the single 'target' key keeps
    pointing at the FIRST destination - exactly the contract of the legacy
    pipeline normalization.
    """
    flow: dict[str, Any] = {"name": str(raw_flow.get("name"))}

    normalized_sources = []
    for source in raw_flow.get("sources") or []:
        if not isinstance(source, dict) or not source.get("type"):
            continue
        connector = get_source_connector(source["type"])
        normalized_sources.append(connector.normalize_config(
            source, base_dir=base_dir, expand=_expand_env))
    flow["sources"] = normalized_sources
    flow["transforms"] = copy.deepcopy(raw_flow.get("transforms") or [])

    raw_targets = raw_flow.get("targets")
    if isinstance(raw_targets, list):
        normalized_targets = []
        for entry in raw_targets:
            if not isinstance(entry, dict) or not entry.get("type"):
                continue
            connector = get_destination_connector(entry["type"])
            normalized_targets.append(connector.normalize_config(
                entry, base_dir=base_dir, expand=_expand_env))
        flow["targets"] = normalized_targets
        flow["target"] = (normalized_targets[0]
                          if normalized_targets else None)
    else:
        connector = get_destination_connector(raw_flow["target"]["type"])
        flow["target"] = connector.normalize_config(
            raw_flow["target"], base_dir=base_dir, expand=_expand_env)
        flow["targets"] = [flow["target"]]

    flow["execution"] = _normalized_execution(raw_flow.get("execution"),
                                              base_dir)
    return flow

def validate_config(config: dict, config_path: str | Path) -> dict:
    """Validate the configuration and return a normalised copy.

    The returned copy has environment variables expanded, CSV paths made
    absolute (relative to the configuration file, not to the current working
    directory) and default values filled in. The original dictionary is left
    untouched.
    """
    errors: list[str] = []

    # ---- pipeline ---------------------------------------------------------- #
    # The assignment's configuration nests sources, transforms and target
    # inside the 'pipeline' block, so everything is read from there.
    pipeline = config.get("pipeline")
    if not isinstance(pipeline, dict):
        errors.append("'pipeline' section is missing or is not a mapping.")
        pipeline = {}
    elif not isinstance(pipeline.get("name"), str) or not pipeline["name"].strip():
        errors.append("'pipeline.name' is required and must be a non-empty string.")

    # ---- pipeline form: legacy single pipeline or Multi-Flow (Phase B) ------ #
    # Legacy: sources / transforms / target(s) / execution at the pipeline
    # level (unchanged since Phase 1 - existing configurations load and
    # validate without any migration). Multi-Flow: 'pipeline.flows', where
    # EVERY flow carries its own sources, transforms, destinations and
    # execution settings. The two forms are mutually exclusive; a legacy
    # pipeline is treated as ONE implicit flow internally (see the
    # normalization at the end of this function - its YAML is NEVER
    # rewritten).
    raw_flows = pipeline.get("flows")

    if raw_flows is not None:
        _validate_flows_pipeline(pipeline, raw_flows, errors)
    else:
        # ---- sources ------------------------------------------------------- #
        _validate_source_entries(
            pipeline.get("sources"), errors,
            "'pipeline.sources' must be a non-empty list.")

        # ---- transforms ------------------------------------------------------ #
        _validate_transforms(pipeline.get("transforms"), errors)

        # ---- execution (optional, Phase 3.4) -------------------------------- #
        _validate_execution(pipeline.get("execution"), errors)

        # ---- target / targets (Phase 3.7 multi-destination) ------------------ #
        # Legacy single destination: pipeline.target (one mapping, unchanged
        # since Phase 1). New: pipeline.targets (a LIST of independent
        # destinations, each with its own name, connector, mode and options).
        # The two forms are mutually exclusive: supplying both is ambiguous
        # and rejected. An empty targets list is rejected as well - a
        # pipeline without any destination cannot run. (A Multi-Flow
        # pipeline validates its destinations per flow instead - see
        # _validate_flow_destinations.)
        raw_target = pipeline.get("target")
        raw_targets = pipeline.get("targets")

        if raw_target is not None and raw_targets is not None:
            errors.append(
                "'pipeline.target' and 'pipeline.targets' are both configured - "
                "this is ambiguous. Configure either the single 'target' mapping "
                "(legacy form) or the 'targets' list (multi-destination form), "
                "never both.")
        elif raw_target is None and raw_targets is None:
            errors.append(
                "'pipeline.target' is missing: configure a destination (the "
                "legacy single 'target' mapping or the new 'targets' list).")
        elif raw_targets is not None:
            if not isinstance(raw_targets, list) or not raw_targets:
                errors.append(
                    "'pipeline.targets' must be a non-empty list of destination "
                    "mappings.")
                raw_targets = []
            seen_names: set[str] = set()
            for index, entry in enumerate(raw_targets, start=1):
                if not isinstance(entry, dict):
                    errors.append(f"Targets entry {index} must be a mapping, "
                                  f"got {entry!r}.")
                    continue
                label = str(entry.get("name") or "").strip()
                if not label:
                    errors.append(
                        f"Targets entry {index}: 'name' is required - every "
                        f"destination of a multi-destination pipeline needs a "
                        f"unique, non-empty name.")
                elif label in seen_names:
                    errors.append(
                        f"Targets entry {index}: destination name '{label}' is "
                        f"used twice - destination names must be unique.")
                seen_names.add(label)
                dest_label = label or f"#{index}"
                _validate_destination_entry(entry, dest_label, errors)
        else:
            target = raw_target
            if not isinstance(target, dict):
                errors.append("'pipeline.target' section is missing or is not a "
                              "mapping.")
            else:
                _validate_single_destination(target, errors)

    # ---- quality (optional, Phase 2) ---------------------------------------- #
    # A configuration without a quality section stays valid and behaves
    # exactly as before. Unknown rule types, bad severities, duplicated rule
    # names or missing parameters are reported here instead of failing in the
    # middle of a profiling run.
    raw_quality = pipeline.get("quality") if isinstance(pipeline, dict) else None
    normalized_quality = None
    if raw_quality not in (None, {}):
        quality_errors, normalized_quality = validate_quality_section(raw_quality)
        errors.extend(quality_errors)

    # ---- AI (optional, Phase 4.0) -------------------------------------------- #
    # A configuration without an 'ai' section stays valid: AI is optional,
    # disabled by default and never required by the engine. When the section
    # IS present its structure is validated (provider names, model fields,
    # API key references) - whether an API key is actually configured is a
    # runtime/env question and is deliberately NOT checked here, so YAML
    # validity never depends on environment state and an ETL run never fails
    # because of a missing AI key.
    raw_ai = config.get("ai")
    if raw_ai is not None:
        if not isinstance(raw_ai, dict):
            errors.append(f"'ai' section must be a mapping, got {raw_ai!r}.")
        else:
            errors.extend(_validate_ai_section(raw_ai))

    # ---- configuration format version (optional, Phase 3) ------------------- #
    # A configuration WITHOUT a 'version' key is the legacy format and stays
    # valid (nothing is added to existing files). A PRESENT key must be a
    # known 'MAJOR.MINOR' string - a typo is an error, never a silent guess.
    errors.extend(_validate_config_version_key(config))

    if errors:
        raise ConfigError(
            "Invalid configuration:\n- " + "\n- ".join(errors)
        )

    # ---- normalisation ----------------------------------------------------- #
    # Work on a deep copy so the caller's dictionary is never modified.
    # Phase 3.1: every connector normalizes its own source/target definition
    # (CSV paths resolved against the config directory, ${VAR} placeholders
    # expanded, defaults filled in) - the engine knows nothing about the
    # connector-specific options.
    normalized = copy.deepcopy(config)

    normalized_pipeline = normalized["pipeline"]
    base_dir = Path(config_path).resolve().parent

    if raw_flows is not None:
        # Phase B: normalize EVERY flow independently - its sources and
        # destinations through their own connectors, its execution settings
        # with the same defaults as a pipeline-level section. Nothing is
        # written back to the pipeline level: a flows configuration keeps
        # its structure (the YAML is never rewritten either).
        normalized_pipeline["flows"] = []
        flow_sources: list[dict] = []
        flow_targets: list[dict] = []
        source_flow_names: list[str] = []
        target_flow_names: list[str] = []
        for raw_flow in raw_flows:
            flow_name = str(raw_flow.get("name"))
            normalized_flow = _normalized_flow(raw_flow, base_dir)
            # The Phase 3.7 duplicate-destination safety check, per flow:
            # two destinations of ONE flow must never share an output.
            _reject_duplicate_destinations(normalized_flow["targets"])
            normalized_pipeline["flows"].append(normalized_flow)
            flow_sources.extend(normalized_flow["sources"])
            source_flow_names.extend(
                [flow_name] * len(normalized_flow["sources"]))
            flow_targets.extend(normalized_flow["targets"])
            target_flow_names.extend(
                [flow_name] * len(normalized_flow["targets"]))
        # Phase B safety checks: two flows must never write to the same
        # output identity, and a flow's destination file must never
        # overwrite ANY flow's configured source file (including its own).
        _reject_cross_flow_duplicate_destinations(normalized_pipeline["flows"])
        _reject_source_destination_file_collision(
            flow_sources, flow_targets, base_dir,
            source_flows=source_flow_names, target_flows=target_flow_names)
    else:
        for index, source in enumerate(normalized_pipeline["sources"]):
            connector = get_source_connector(source["type"])
            normalized_pipeline["sources"][index] = connector.normalize_config(
                source, base_dir=base_dir, expand=_expand_env)

        normalized_pipeline["transforms"] = normalized_pipeline.get("transforms") or []

        # Phase 3.7: normalize EVERY configured destination through its own
        # connector (env expansion, relative path resolution against the config
        # directory, defaults). The normalized pipeline always carries
        # 'targets' (the full list); the legacy single 'target' key keeps
        # pointing at the FIRST destination so every existing consumer
        # (summary fields, interface helpers) keeps its meaning.
        raw_targets_list = normalized_pipeline.get("targets")
        if isinstance(raw_targets_list, list):
            normalized_targets = []
            for entry in raw_targets_list:
                if not isinstance(entry, dict) or not entry.get("type"):
                    continue
                connector = get_destination_connector(entry["type"])
                normalized_targets.append(connector.normalize_config(
                    entry, base_dir=base_dir, expand=_expand_env))
            normalized_pipeline["targets"] = normalized_targets
            if normalized_targets:
                normalized_pipeline["target"] = normalized_targets[0]
            _reject_duplicate_destinations(normalized_targets)
        else:
            destination = get_destination_connector(
                normalized_pipeline["target"]["type"])
            normalized_pipeline["target"] = destination.normalize_config(
                normalized_pipeline["target"], base_dir=base_dir,
                expand=_expand_env)
            normalized_pipeline["targets"] = [normalized_pipeline["target"]]

        # Phase 3.3 safety check, generalized in Phase 3.3.1: a file destination
        # must never overwrite the file of a configured source (the sources open
        # their files read-only while the destination writes to the same file) -
        # for every file-backed source/destination combination.
        _reject_source_destination_file_collision(
            normalized_pipeline.get("sources") or [],
            _pipeline_targets(normalized_pipeline), base_dir)

    # Phase 2: normalized quality rules (defaults when the section is
    # absent). enabled + report_only keep old pipelines unchanged. The
    # quality section stays at the pipeline level for BOTH forms (Phase B):
    # it is shared configuration, never per-flow.
    normalized_pipeline["quality"] = (normalized_quality
                                      or {"enabled": True,
                                          "execution_mode": "report_only",
                                          "duplicate_keys": [],
                                          "checks": []})

    # Phase 3.4: normalized execution settings (batch, retries, state path).
    # The state file path resolves against the configuration file's
    # directory - like every other relative path in the configuration. The
    # pipeline-level section belongs to the legacy form; a Multi-Flow
    # pipeline normalizes each flow's execution settings in _normalized_flow
    # (the pipeline-level defaults below keep every existing consumer
    # working).
    normalized_pipeline["execution"] = _normalized_execution(
        normalized_pipeline.get("execution"), base_dir)

    if raw_flows is None:
        # Phase B: a legacy pipeline is ONE implicit flow internally - the
        # in-memory normalized configuration always carries 'flows', while
        # the YAML file on disk is NEVER rewritten. The implicit flow
        # REFERENCES the very sections the engine consumes today, so the
        # future Multi-Flow execution engine and every existing consumer
        # see exactly the same configuration.
        normalized_pipeline["flows"] = [{
            "name": normalized_pipeline["name"],
            "implicit": True,
            "sources": normalized_pipeline["sources"],
            "transforms": normalized_pipeline["transforms"],
            "target": normalized_pipeline.get("target"),
            "targets": normalized_pipeline.get("targets"),
            "execution": normalized_pipeline["execution"],
        }]

    return normalized

def _select_flows(flows: list[dict], requested: str | None) -> list[dict]:
    """The selected flows, in configured order (Phase C selection API).

    ``None`` selects EVERY flow. A name selects exactly that flow - an
    unknown or empty selection is rejected BEFORE any data operation
    (nothing is executed, no flow is silently substituted, an empty
    selection never degrades into "run everything").
    """
    if requested is None:
        return list(flows)
    if not isinstance(requested, str) or not requested.strip():
        raise ConfigError(
            "No flow was selected: give a flow name (or none to run every "
            f"flow). Configured flows: "
            f"{', '.join(str(entry['name']) for entry in flows)}. "
            f"Nothing was executed.")
    name = requested.strip()
    for entry in flows:
        if str(entry["name"]) == name:
            return [entry]
    raise ConfigError(
        f"Unknown flow '{name}': this configuration defines the flow(s) "
        f"{', '.join(str(entry['name']) for entry in flows)}. Nothing was "
        f"executed.")
