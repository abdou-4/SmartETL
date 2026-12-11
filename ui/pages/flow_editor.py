"""Flow Editor page: the structured, metadata-driven editor for the flows
of the active project (Phase 4 Stage 4).

The page replaces the former Pipeline Configuration navigation entry and
organizes the existing configuration concepts into understandable stages
(spec 4-B) WITHOUT a workflow canvas and WITHOUT a second configuration
or transformation registry:

- Flows: every configured flow is listed with its own metadata (sources,
  transformations, destinations, load modes, batch state); flows are
  added, renamed, duplicated and removed through the existing
  configuration-service mutators (``config_service``), with explicit
  confirmations. A legacy single-pipeline configuration keeps its
  historical form and is edited at the pipeline level; the conversion to
  the Multi-Flow form happens ONLY when the user explicitly adds a flow.
- Sources / Destinations: assignment of the connections that the Stage 3
  Connections page manages - the same entries, the same flow-scoped
  mutators, no duplicated definitions. New connections are configured
  through the Connections page's metadata-driven forms (imported, not
  copied); existing connections elsewhere in the configuration can be
  brought into a flow as a starting point (the model keeps per-flow
  definitions). Connection details, connection tests and source previews
  stay on the Connections page.
- Transformations: steps are discovered through the Phase 3 discovery API
  (``core.discovery.available_transformations``) and every parameter form
  is generated from the registered ``TransformParam`` metadata (labels,
  descriptions, required flags, defaults, options, constraints, help).
  Steps can be added, configured, reordered and removed in a DRAFT that
  is clearly distinguished from the saved configuration; saving validates
  every step through ``validate_component_config`` and persists through
  ``config_service`` (the authoritative ``etl.validate_config`` runs on
  every save). Nothing is ever executed here - the engine stays the only
  execution path.
- Destination & loading mode: load modes come from the destination
  metadata - only modes the selected destination really implements are
  offered, with the metadata default preselected; Upsert requires key
  columns; refresh/overwrite carry an explicit destructive warning (the
  run-time confirmation of the execution path is preserved untouched).
- Execution options: exactly the options the configuration model defines
  (batch, retries, watermark state path); untouched settings survive every
  save - the authoritative validator rejects unknown execution keys, so
  nothing undeclared can be introduced here.

Sensitive values are never rendered (masked summaries only); failures are
reported through ``sanitize_error``. Every write uses the ACTIVE project
configuration (``ui.state.active_config_path()``).
"""

from __future__ import annotations

import copy
import hashlib
from pathlib import Path
from typing import Any, Callable

import streamlit as st
import yaml as _yaml
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)
from connectors import SOURCE_CONNECTORS
from core.discovery import (UnknownComponentError, available_transformations,
                            validate_component_config)
from state_store import WatermarkStore  # noqa: E402  (watermark state)

from ui.components.widgets import (  # noqa: F401
    _format_scalar,
    _resolved_state_path,
    config_read_error,
    page_header,
    section_label,
)

from ui.services.display import (  # noqa: F401
    LOAD_MODE_LABELS,
    describe_config,
    format_column_list,
    format_column_mapping,
    parse_column_list_text,
    parse_column_mapping_text,
    sanitize_error,
)

from ui.services.forms import (  # noqa: F401
    _save_configuration,
)

# The ONE metadata form layer (Phase 4 Stage 3): the Flow Editor reuses the
# Connections page's discovery-backed helpers instead of copying them.
from ui.pages.connections import (  # noqa: F401
    _form_schema,
    _metadata_entries,
    _metadata_entry,
    _render_add_destination,
    _render_add_source,
    build_entry_from_form,
    initial_form_values,
    render_connector_form,
    render_masked_summary,
)

import ui.state as _ui_state  # noqa: F401

FLOW_SELECT_KEY = "fe_flow_selection"

# Every flow-editor widget key and session key starts with this prefix, so
# the whole editor namespace can be dropped in one go when the project
# context changes (ui.state.reset_project_context).
EDITOR_STATE_PREFIX = "fe_"

# The destructive load modes (per the shared mode labels): selecting one in
# the editor shows an explicit warning; the confirmation itself happens at
# RUN time and is intentionally not duplicated here.
DESTRUCTIVE_LOAD_MODES: frozenset[str] = frozenset({"refresh", "overwrite"})

_UNSYNTHESIZED_NOTE = (
    "Registered transformation without hand-written metadata: the category "
    "and behaviour flags are NOT established facts - only the allowed "
    "options below are known (validated by the engine's registry validator)."
)


# --------------------------------------------------------------------------- #
# Discovery-backed helpers (the single metadata interface)
# --------------------------------------------------------------------------- #


def _transformation_metadata(name: str) -> dict[str, Any] | None:
    """The discovery metadata of ONE registered transformation (or None)."""
    for entry in available_transformations():
        if str(entry.get("name")) == str(name):
            return entry
    return None


def _component_errors(kind: str, identifier: str, entry: dict) -> list[str]:
    """The per-component checks the engine itself runs at config time."""
    try:
        return validate_component_config(kind, identifier, entry)
    except UnknownComponentError as exc:
        return [sanitize_error(str(exc))]


def _batch_unsafe_steps(steps: list[dict]) -> list[str]:
    """Names of configured steps NOT declared batch-safe by the metadata.

    The ``batch_safe`` flag comes exclusively from the transformation
    metadata (derived by the registry from the authoritative execution-side
    declaration). An unknown step name has no metadata and is reported as
    unknown - nothing is inferred.
    """
    names: list[str] = []
    for step in steps or []:
        name = str(step.get("step", ""))
        if not name:
            continue
        meta = _transformation_metadata(name)
        if meta is None:
            names.append(f"{name} (no metadata)")
        elif not meta.get("batch_safe", False):
            names.append(name)
    return names


# --------------------------------------------------------------------------- #
# Widget-key namespaces (configuration identity + flow identity)
# --------------------------------------------------------------------------- #


def _config_identity(config_path: str | Path | None = None) -> str:
    """Short stable identity of the ACTIVE configuration.

    Flow-editor widget keys embed this identity, so two projects NEVER
    share widget state - not even when both contain a flow with the same
    name (Stage 4 follow-up C1/C2). The identity is derived from the
    configuration's path (the same value ``ui.state`` resolves), hashed to
    keep keys readable.
    """
    if config_path is None:
        config_path = _ui_state.active_config_path()
    return hashlib.sha256(str(config_path).encode("utf-8")).hexdigest()[:12]


def _flow_ns(flow: str | None, config_path: str | Path | None = None) -> str:
    """Namespace fragment of ONE scope: configuration + flow identity.

    Every flow-dependent widget key (transformation steps, add-step form,
    execution options, transformation save/discard, transformation draft)
    embeds this fragment, so two flows with the same transformation at the
    same draft version never share widget values, and execution settings
    never leak when switching flows.
    """
    return f"{_config_identity(config_path)}_{flow or 'legacy'}"


def _page_key_ns(flow: str | None) -> str:
    """Widget-key namespace of the sources/destinations stages."""
    cid = _config_identity()
    return f"fe_{cid}_flow_{flow}_" if flow else f"fe_{cid}_legacy_"


# --------------------------------------------------------------------------- #
# Scope helpers (legacy pipeline vs ONE flow of a Multi-Flow project)
# --------------------------------------------------------------------------- #


def _scope_for(flow: str | None) -> dict[str, Callable]:
    """Read/write accessors for the ACTIVE scope.

    ``flow`` ``None`` means the LEGACY single-pipeline form: sections are
    read and written at the pipeline level with the historical mutators,
    so a legacy configuration is never silently converted. A flow name
    scopes every accessor to exactly that flow.
    """
    if flow:
        return {
            "label": f"FLOW '{flow}'",
            "sources": lambda doc: config_service.flow_sources(doc, flow),
            "add_source": lambda doc, entry:
                config_service.add_flow_source(doc, flow, entry),
            "remove_source": lambda doc, name:
                config_service.remove_flow_source(doc, flow, name),
            "set_incremental": lambda doc, name, incremental:
                config_service.update_flow_source_incremental(
                    doc, flow, name, incremental),
            "targets": lambda doc: config_service.flow_targets(doc, flow),
            "add_target": lambda doc, entry:
                config_service.add_flow_target(doc, flow, entry),
            "update_target": lambda doc, name, entry:
                config_service.update_flow_target(doc, flow, str(name),
                                                  entry),
            "remove_target": lambda doc, name:
                config_service.remove_flow_target(doc, flow, name),
            "transforms": lambda doc:
                config_service.get_flow_transforms(doc, flow),
            "set_transforms": lambda doc, steps:
                config_service.set_flow_transforms(doc, flow, steps),
            "execution": lambda doc:
                config_service.get_flow_execution(doc, flow),
            "set_execution": lambda doc, values:
                config_service.set_flow_execution(doc, flow, values),
        }

    def _update_target(doc, name, entry):
        if name:
            config_service.update_target(doc, name, entry)
        else:
            # Legacy single 'target' without a name: replace it in place.
            config_service.set_target(doc, entry)

    return {
        "label": "LEGACY PIPELINE",
        "sources": config_service.get_sources,
        "add_source": config_service.add_source,
        "remove_source": config_service.remove_source,
        "set_incremental": lambda doc, name, incremental:
            config_service.update_source_incremental(doc, name, incremental),
        "targets": config_service.get_targets,
        "add_target": config_service.add_target,
        "remove_target": config_service.remove_target,
        "transforms": config_service.get_transforms,
        "set_transforms": config_service.set_transforms,
        "execution": config_service.get_execution,
        "set_execution": config_service.set_execution,
        "update_target": _update_target,
    }


# --------------------------------------------------------------------------- #
# FLOWS: list, add, rename, duplicate, remove
# --------------------------------------------------------------------------- #


def _flow_rows(document: dict) -> list[dict]:
    """One summary row per configured flow (real values only)."""
    rows: list[dict] = []
    for flow in config_service.get_flows(document):
        targets = (flow.get("targets") if isinstance(flow.get("targets"),
                                                     list) else [])
        if not targets and isinstance(flow.get("target"), dict):
            targets = [flow["target"]]
        modes = sorted({str(target.get("mode"))
                        for target in targets
                        if isinstance(target, dict) and target.get("mode")})
        execution = flow.get("execution") or {}
        batch = execution.get("batch") if isinstance(execution.get("batch"),
                                                     dict) else {}
        transforms = flow.get("transforms") or []
        rows.append({
            "Flow": str(flow.get("name", "?")),
            "Sources": len(flow.get("sources") or []),
            "Transformations": len(transforms) if isinstance(transforms,
                                                             list) else 0,
            "Destinations": len(targets),
            "Load modes": ", ".join(modes) if modes else "connector default",
            "Batch": "enabled" if batch.get("enabled") else "disabled",
        })
    return rows


def render_flow_management(document: dict) -> str | None:
    """The FLOWS section: summary table, flow selection and flow CRUD.

    Every operation goes through the configuration service (the same
    mutators the former flow manager used) and saves with the full
    authoritative validation, a timestamped backup and an atomic write.
    Removing a flow removes ONLY its configuration entry - never source
    files, database tables or destination records.
    """
    section_label("FLOWS")
    flows = config_service.get_flows(document)
    names = [str(entry.get("name", f"flow_{index + 1}"))
             for index, entry in enumerate(flows)]
    if not names:
        return None

    st.caption("Every flow is a complete, independent pipeline section "
               "(its own sources, transformations, execution settings and "
               "destinations) with a unique name; flows run sequentially "
               "through the existing orchestrator. Saving never runs a "
               "flow.")
    st.table(_flow_rows(document))

    selected = st.selectbox(
        "Flow to edit", names, key=FLOW_SELECT_KEY,
        help="The stages below edit exactly this flow; the other flows are "
             "never modified by them.")

    with st.expander("Add a flow", expanded=False):
        _render_add_flow_form(document)
    with st.expander("Rename a flow", expanded=False):
        _render_rename_flow(names)
    with st.expander("Duplicate a flow", expanded=False):
        _render_duplicate_flow(names)
    with st.expander("Remove a flow", expanded=False):
        _render_remove_flow(names)
    return selected


def _render_add_flow_form(document: dict) -> None:
    """Metadata-driven 'add a flow' form (name + first source + destination).

    A new flow is appended AFTER the existing flows (execution follows the
    configured order). When the document still uses the legacy structure,
    the conversion to the flows form is an EXPLICIT user action performed
    by ``config_service.add_flow`` (the legacy sections become the first
    flow under the pipeline's name).
    """
    if not config_service.uses_flows(document):
        st.caption("This configuration uses the legacy single-pipeline "
                   "form. Adding the first flow converts it explicitly to "
                   "the Multi-Flow form: the pipeline's own sources, "
                   "transformations, destination and execution settings "
                   "become the first flow (nothing is lost).")
    st.caption("A flow needs at least one source and one destination to be "
               "valid - collect them below. Nothing is extracted or "
               "loaded.")
    flow_name = st.text_input(
        "Flow name *", key="fe_add_flow_name",
        help="Unique, non-empty name (case-sensitive; also the namespace "
             "of the flow's incremental watermarks).")

    st.markdown("**First source of the new flow**")
    source_entries = _metadata_entries("source")
    source_label_by_id = {entry["identifier"]:
                          f"{entry['display_name']} ({entry['identifier']})"
                          for entry in source_entries}
    source_id = st.selectbox(
        "Source connector", sorted(source_label_by_id), key="fe_add_src_type",
        format_func=lambda value: source_label_by_id[value],
        help="Discovered from the connector registry (core/discovery).")
    source_meta = _metadata_entry("source", source_id) or {}
    st.caption(str(source_meta.get("description") or ""))
    source_schema = _form_schema("source", source_id) or []
    source_name = st.text_input("Source name *", key="fe_add_src_name",
                                help="Unique name of the source INSIDE "
                                     "this flow.")
    source_values = _render_connector_form_safe(
        "source", source_id, source_schema, None, "fe_add_src_")  # noqa: E501
    new_source, source_errors = _entry_from_form(
        "source", source_id, source_schema, source_values,
        name_value=source_name)

    st.markdown("**Destination of the new flow**")
    destination_entries = _metadata_entries("destination")
    destination_label_by_id = {entry["identifier"]:
                               f"{entry['display_name']} "
                               f"({entry['identifier']})"
                               for entry in destination_entries}
    destination_id = st.selectbox(
        "Destination connector", sorted(destination_label_by_id),
        key="fe_add_dest_type",
        format_func=lambda value: destination_label_by_id[value],
        help="Discovered from the connector registry (core/discovery).")
    destination_meta = _metadata_entry("destination", destination_id) or {}
    st.caption(str(destination_meta.get("description") or ""))
    modes = tuple(destination_meta.get("supported_load_modes") or ())
    if modes:
        st.caption("Supported loading modes: "
                   + ", ".join(LOAD_MODE_LABELS.get(mode, mode)
                               for mode in sorted(modes)) + ".")
    destination_schema = _form_schema("destination", destination_id) or []
    destination_name = st.text_input(
        "Destination name *", key="fe_add_dest_name",
        help="Unique, non-empty name of the destination inside this flow.")
    destination_values = _render_connector_form_safe(
        "destination", destination_id, destination_schema, None,
        "fe_add_dest_", supported_modes=modes)
    new_target, destination_errors = _entry_from_form(
        "destination", destination_id, destination_schema,
        destination_values, name_value=destination_name)

    confirmed = st.checkbox("I confirm adding this flow to the "
                            "configuration", key="fe_add_flow_confirm")
    if st.button("Add flow", key="fe_add_flow_button",
                 disabled=not confirmed):
        problems: list[str] = []
        if not str(flow_name or "").strip():
            problems.append("A flow needs a non-empty 'name'.")
        problems.extend(f"First source: {error}"
                        for error in source_errors)
        problems.extend(f"Destination: {error}"
                        for error in destination_errors)
        if problems:
            st.error("The new flow is not complete (nothing was saved):\n- "
                     + "\n- ".join(problems))
        else:
            def _apply(doc, _name=str(flow_name).strip(),
                       _source=new_source, _target=new_target):
                config_service.add_flow(doc, {"name": _name,
                                              "sources": [_source],
                                              "target": _target})
            _save_configuration(
                _apply,
                f"Flow '{str(flow_name).strip()}' added - it runs LAST "
                f"(configured order) and is now editable in the stages "
                f"below (nothing was executed).")


def _render_connector_form_safe(kind: str, identifier: str,
                                schema: list[dict], current_entry: dict | None,
                                prefix: str,
                                supported_modes: tuple[str, ...] = ()
                                ) -> dict:
    """Render one metadata form (or explain why no form is available)."""
    if not schema:
        st.warning("No configuration metadata is available for this "
                   "connector - configure it directly in the "
                   "configuration file.")
        return {}
    metadata = _metadata_entry(kind, identifier) or {}
    required_keys = {field["key"] for field in schema if field.get("required")}
    sensitive_keys = {field["key"] for field in schema
                      if field.get("sensitive")}
    initial = initial_form_values(schema, current_entry, metadata)
    return render_connector_form(schema, initial, prefix,
                                 supported_modes=supported_modes,
                                 required_keys=required_keys,
                                 sensitive_keys=sensitive_keys)


def _entry_from_form(kind: str, identifier: str, schema: list[dict],
                     values: dict, name_value: str = "",
                     current_entry: dict | None = None
                     ) -> tuple[dict | None, list[str]]:
    """Assemble one connection entry from a metadata form and validate it."""
    if not schema:
        return None, ["No configuration metadata is available for this "
                      "connector."]
    entry, errors = build_entry_from_form(
        kind, identifier, schema, values, name_value=name_value,
        current_entry=current_entry)
    if not errors and entry is not None:
        errors = _component_errors(kind, identifier, entry)
    return entry, errors


def _render_rename_flow(names: list[str]) -> None:
    st.caption("Renaming keeps the flow's position and configuration and "
               "changes ONLY its name. Note: the incremental watermark "
               "namespace contains the flow name, so a renamed flow starts "
               "with a FRESH watermark state (the state stored under the "
               "old name is kept, never deleted).")
    source = st.selectbox("Flow to rename", names, key="fe_rename_source")
    new_name = st.text_input("New name *", key="fe_rename_name",
                             help="Unique, non-empty; must not collide with "
                                  "another flow.")
    confirmed = st.checkbox("I confirm renaming this flow",
                            key="fe_rename_confirm")
    if st.button("Rename flow", key="fe_rename_button",
                 disabled=not confirmed):
        _save_configuration(
            lambda doc: config_service.rename_flow(doc, source,
                                                   str(new_name).strip()),
            f"Flow '{source}' renamed to '{str(new_name).strip()}' "
            f"(nothing was executed).")


def _render_duplicate_flow(names: list[str]) -> None:
    st.caption("The duplicate is a full COPY of the selected flow's "
               "configuration under a NEW unique name. To keep the two "
               "flows from ever writing the same output, the copy's "
               "destination identifiers (name, table/file stem) get a "
               "'_copy' suffix. Pure configuration: no data is read, "
               "copied or written, and the copy's incremental watermarks "
               "start fresh.")
    source = st.selectbox("Flow to duplicate", names,
                          key="fe_duplicate_source")
    new_name = st.text_input("Name of the copy *", key="fe_duplicate_name",
                             help="Must not already exist (flow names are "
                                  "unique).")
    confirmed = st.checkbox("I confirm duplicating this flow (configuration "
                            "only)", key="fe_duplicate_confirm")
    if st.button("Duplicate flow", key="fe_duplicate_button",
                 disabled=not confirmed):
        _save_configuration(
            lambda doc: config_service.duplicate_flow(
                doc, source, str(new_name).strip(), adjust_destinations=True),
            f"Flow '{source}' duplicated as '{str(new_name).strip()}' "
            f"(nothing was executed).")


def _render_remove_flow(names: list[str]) -> None:
    st.caption("Removes ONLY the flow's configuration entry. Source files, "
               "database tables and destination records are NEVER touched. "
               "The LAST flow cannot be removed (a pipeline needs at least "
               "one flow).")
    target = st.selectbox("Flow to remove", names, key="fe_remove_source")
    confirmed = st.checkbox(
        f"I confirm removing the configuration of '{target}' (no file, "
        f"table or record is deleted)", key="fe_remove_confirm")
    if st.button("Remove flow", key="fe_remove_button",
                 disabled=not confirmed):
        _save_configuration(
            lambda doc: config_service.remove_flow(doc, target),
            f"Flow '{target}' removed from the configuration.")


# --------------------------------------------------------------------------- #
# SOURCES stage
# --------------------------------------------------------------------------- #


def render_source_stage(document: dict, flow: str | None, scope: dict,
                        key_ns: str) -> None:
    """The SOURCES stage: the flow's configured sources and their assignment."""
    section_label(f"SOURCES - {scope['label']}")
    st.caption("The flow reads from the sources configured below. Connection "
               "details, connection tests and data previews live on the "
               "Connections page - the assignment here reuses the same "
               "connections and never duplicates their definitions.")

    sources = scope["sources"](document)
    if not sources:
        st.info("No source is configured in this scope yet - add one below.")
    for source in sources:
        if isinstance(source, dict):
            _render_source_card(document, flow, scope, source, key_ns)

    with st.expander("Add a source to this scope", expanded=False):
        if config_service.uses_flows(document):
            add_mode = st.radio(
                "How to add",
                ("New connection", "From an existing connection"),
                key=f"{key_ns}fe_src_add_mode", horizontal=True,
                help="A NEW connection is configured with the Connections "
                     "page's metadata-driven form; an EXISTING connection "
                     "from another flow is copied into this flow as a "
                     "starting point (the configuration model keeps "
                     "per-flow source definitions - the original stays "
                     "untouched).")
        else:
            add_mode = "New connection"
        if add_mode == "New connection":
            _render_add_source(flow, key_ns)
        else:
            _render_source_from_existing(document, flow, scope, key_ns)


def _render_source_card(document: dict, flow: str | None, scope: dict,
                        source: dict, key_ns: str) -> None:
    """Inspect and remove ONE configured source (details on Connections)."""
    name = str(source.get("name", "(unnamed)"))
    identifier = str(source.get("type", "?"))
    metadata = _metadata_entry("source", identifier) or {}
    label = metadata.get("display_name") or identifier
    prefix = f"{key_ns}fe_src_{name}_"
    with st.expander(f"{name} - {label}", expanded=False):
        render_masked_summary("source", source)
        st.caption("Edit the connection details, test the connection or "
                   "preview data on the Connections page.")
        _render_incremental_editor(document, flow, scope, source,
                                   identifier, prefix)
        sources_count = len(scope["sources"](document))
        if sources_count <= 1:
            st.caption("This is the only source of the scope - removing it "
                       "makes the configuration invalid, so the removal is "
                       "refused by the authoritative validation.")
        confirmed = st.checkbox(
            f"Confirm removal of source '{name}' (only the configuration "
            f"entry - no file, table or record is deleted)",
            key=f"{prefix}remove_confirm")
        if st.button("Remove source", key=f"{prefix}remove",
                     disabled=not confirmed, type="primary"):
            _save_configuration(
                lambda doc: scope["remove_source"](doc, name),
                f"Source '{name}' removed from the scope.")


def _render_incremental_editor(document: dict, flow: str | None, scope: dict,
                               source: dict, identifier: str,
                               prefix: str) -> None:
    """Incremental-extraction settings - ONLY for connectors that declare
    watermark support (``supports_incremental``); nothing is inferred."""
    connector_class = SOURCE_CONNECTORS.get(identifier)
    if connector_class is None or not connector_class.supports_incremental:
        return
    name = str(source.get("name", ""))
    existing = source.get("incremental") \
        if isinstance(source.get("incremental"), dict) else {}
    with st.expander("Incremental extraction (watermark)",
                     expanded=bool(existing)):
        last_entry = None
        try:
            state_path = _resolved_state_path(scope["execution"](document))
            if state_path:
                store = WatermarkStore(state_path)
                last_entry = store.read_entry(
                    etl.flow_state_key(view_name(), flow), name)
        except Exception:                    # noqa: BLE001 (never break page)
            last_entry = None
        if last_entry:
            st.markdown(
                f"**Last successful watermark:** "
                f"`{_format_scalar(last_entry.get('last_watermark'))}` "
                f"(updated at {last_entry.get('updated_at', '?')})")
        else:
            st.caption("No watermark saved yet - the first incremental run "
                       "starts from the initial value below (or extracts "
                       "everything).")
        enabled = st.checkbox("Enable incremental extraction",
                              value=bool(existing.get("enabled", False)),
                              key=f"{prefix}inc_enabled")
        column = st.text_input(
            "Watermark column",
            value=str(existing.get("watermark_column", "")),
            key=f"{prefix}inc_column",
            help="The source column that identifies the position of a "
                 "record (a unique, monotonically increasing id or a "
                 "timestamp).")
        initial_text = st.text_input(
            "Initial watermark value (optional)",
            value="" if existing.get("initial_value") is None
            else str(existing.get("initial_value")),
            key=f"{prefix}inc_initial",
            help="Starting position of the FIRST run (e.g. 0). Leave empty "
                 "to extract everything on the first run.")
        if st.button("Save incremental settings", key=f"{prefix}inc_save"):
            if enabled and not column.strip():
                st.error("A watermark column is required when incremental "
                         "extraction is enabled.")
                return
            incremental: dict[str, Any] | None = {"enabled": enabled}
            if column.strip():
                incremental["watermark_column"] = column.strip()
            initial_value: Any = str(initial_text or "").strip()
            if initial_value:
                try:
                    initial_value = int(initial_value)
                except ValueError:
                    try:
                        initial_value = float(initial_value)
                    except ValueError:
                        pass
                incremental["initial_value"] = initial_value
            if not enabled and len(incremental) == 1:
                incremental = None
            _save_configuration(
                lambda doc: scope["set_incremental"](doc, name, incremental),
                f"Incremental settings of source '{name}' saved (nothing "
                f"was extracted).")


def view_name() -> str:
    """The pipeline name of the ACTIVE configuration (watermark namespace)."""
    try:
        return str(describe_config(etl.load_config(
            _ui_state.active_config_path())).get("name") or "")
    except Exception:                        # noqa: BLE001 (display only)
        return ""


def _existing_connections(document: dict, kind: str,
                          exclude_flow: str | None) -> list[tuple[str, dict]]:
    """Configured connections of one role OUTSIDE the active scope.

    For Multi-Flow configurations only: the per-flow connection entries of
    the OTHER flows (and the pipeline level of a legacy configuration).
    The Flow Editor's 'from an existing connection' assignment starts from
    these entries - no second connection registry is introduced.
    """
    choices: list[tuple[str, dict]] = []
    if not config_service.uses_flows(document):
        return choices
    reader = (lambda entry: entry.get("sources") or []) if kind == "source" \
        else _flow_target_entries
    for flow_entry in config_service.get_flows(document):
        flow_name = str(flow_entry.get("name", "?"))
        if flow_name == str(exclude_flow or ""):
            continue
        for entry in reader(flow_entry):
            if isinstance(entry, dict):
                label = (f"flow '{flow_name}' / "
                         f"{entry.get('name') or entry.get('type', '?')}")
                choices.append((label, entry))
    return choices


def _flow_target_entries(flow_entry: dict) -> list[dict]:
    targets = flow_entry.get("targets") if isinstance(flow_entry.get("targets"),
                                                      list) else []
    if not targets and isinstance(flow_entry.get("target"), dict):
        targets = [flow_entry["target"]]
    return targets


def _render_source_from_existing(document: dict, flow: str | None,
                                 scope: dict, key_ns: str) -> None:
    """Add a source by starting from a connection configured elsewhere."""
    choices = _existing_connections(document, "source", flow)
    if not choices:
        st.info("No other flow has configured sources yet - add a new "
                "connection instead.")
        return
    labels = [label for label, _entry in choices]
    picked = st.selectbox("Existing connection", labels,
                          key=f"{key_ns}fe_src_existing_pick",
                          help="The definition is COPIED into this scope; "
                               "the original stays untouched.")
    picked_entry = choices[labels.index(picked)][1]
    default_name = (f"{str(picked_entry.get('name') or 'source')}_copy")
    name_value = st.text_input(
        "Source name in this scope *", value=default_name,
        key=f"{key_ns}fe_src_existing_name",
        help="Source names must be unique inside a flow.")
    if st.button("Add source from existing connection",
                 key=f"{key_ns}fe_src_existing_add"):
        entry = copy.deepcopy(dict(picked_entry))
        entry["name"] = str(name_value or "").strip()
        errors = _component_errors("source", str(entry.get("type")), entry)
        if errors:
            st.error("The source configuration does not pass validation "
                     "(nothing was saved):\n- " + "\n- ".join(errors))
        else:
            _save_configuration(
                lambda doc: scope["add_source"](doc, entry),
                f"Source '{entry.get('name', '')}' added from an existing "
                f"connection (nothing was extracted).")


# --------------------------------------------------------------------------- #
# TRANSFORMATIONS stage (metadata-driven draft editor)
# --------------------------------------------------------------------------- #


def _draft_state_key(flow: str | None) -> str:
    """Session key of ONE scope's transformation draft.

    The key embeds the configuration AND the flow identity: two projects
    that both contain a flow with the same name keep separate drafts, and
    switching flows within a project keeps each flow's own draft. The
    whole ``fe_`` namespace is dropped when the project context changes
    (``ui.state.reset_project_context``).
    """
    return f"fe_transform_draft::{_flow_ns(flow)}"


def _current_draft(document: dict, flow: str | None) -> dict:
    """The session draft of the scope's transformation steps.

    ``{"steps": [...], "version": n}`` - the version keys the parameter
    widgets, so every draft mutation re-renders the forms from the CURRENT
    draft values (no stale widget state). The draft is clearly
    distinguished from the saved configuration (see the stage banner).
    """
    key = _draft_state_key(flow)
    if key not in st.session_state:
        st.session_state[key] = {
            "steps": copy.deepcopy(_scope_for(flow)["transforms"](document)),
            "version": 0,
        }
    return st.session_state[key]


def _mutate_draft(flow: str | None, steps: list[dict]) -> None:
    """Replace the draft steps and bump the widget-key version."""
    draft = st.session_state[_draft_state_key(flow)]
    draft["steps"] = steps
    draft["version"] = int(draft["version"]) + 1


def render_transformation_stage(document: dict, flow: str | None) -> None:
    """The TRANSFORMATIONS stage: metadata-driven draft editor of ONE scope.

    Steps are discovered from the transformation registry through
    ``core.discovery``; every parameter form is generated from the
    registered ``TransformParam`` descriptors. All edits (add, configure,
    reorder, remove) change the DRAFT; 'Save transformations' validates
    the whole draft and persists it through the configuration service.
    """
    scope = _scope_for(flow)
    saved = scope["transforms"](document)
    draft = _current_draft(document, flow)
    steps: list[dict] = draft["steps"]
    version: int = draft["version"]
    dirty = steps != saved

    section_label(f"TRANSFORMATIONS - {scope['label']}")
    st.caption("Steps are discovered from the transformation registry "
               "(core/discovery); every parameter form is generated from "
               "the registered parameter metadata. Edits below change a "
               "DRAFT - the saved configuration only changes when you "
               "click 'Save transformations' (validated then by the "
               "authoritative etl.validate_config). Nothing is executed "
               "here.")

    if dirty:
        st.warning("Unsaved changes: the draft below differs from the "
                   "saved configuration.")
        if st.button("Discard changes",
                     key=f"fe_transforms_discard_{_flow_ns(flow)}"):
            draft["steps"] = copy.deepcopy(saved)
            draft["version"] = version + 1
            st.rerun()
    else:
        st.success("Saved configuration - the draft matches the "
                   "configuration file; there are no unsaved "
                   "transformation changes.")

    batch_enabled = bool((scope["execution"](document).get("batch") or {})
                         .get("enabled"))
    unsafe = _batch_unsafe_steps(steps)
    if batch_enabled and unsafe:
        st.warning(
            "Batch processing is enabled for this scope. These steps are "
            "NOT declared batch-safe by the transformation metadata "
            "(independent per-batch application is not guaranteed): "
            + ", ".join(unsafe) + ".")

    for index, step in enumerate(steps):
        if isinstance(step, dict):
            _render_step_editor(flow, index, step, version, len(steps),
                                batch_enabled)

    with st.expander("Add a transformation", expanded=False):
        _render_add_step(flow, version)

    if st.button("Save transformations",
                 key=f"fe_transforms_save_{_flow_ns(flow)}", type="primary"):
        problems: list[str] = []
        for position, step in enumerate(steps, start=1):
            if not isinstance(step, dict):
                problems.append(f"Step {position} must be a mapping.")
                continue
            name = str(step.get("step", ""))
            if not name:
                problems.append(f"Step {position} has no 'step' name.")
                continue
            params = {key: value for key, value in step.items()
                      if key != "step"}
            for error in _component_errors("transformation", name, params):
                problems.append(f"Step {position} ('{name}'): {error}")
        if problems:
            st.error("The draft does not pass validation (nothing was "
                     "saved):\n- " + "\n- ".join(problems))
        else:
            _save_configuration(
                lambda doc: scope["set_transforms"](doc, steps),
                f"Transformations of {scope['label'].lower()} saved "
                f"(nothing was executed).")


def _render_step_editor(flow: str | None, index: int, step: dict,
                        version: int, total: int,
                        batch_enabled: bool) -> None:
    """One configured step: metadata description, parameter form, actions."""
    name = str(step.get("step", "?"))
    meta = _transformation_metadata(name)
    display = str(meta.get("display_name")) if meta else name
    # The prefix embeds configuration + flow identity, so two flows with
    # the same transformation at the same position NEVER share widget
    # values (follow-up C1).
    prefix = f"fe_step_{_flow_ns(flow)}_{version}_{index}_"
    with st.expander(f"{index + 1}. {display} ({name})", expanded=False):
        if meta is None:
            st.warning("This step's transformation is not registered - the "
                       "authoritative validation rejects the save until "
                       "the step is fixed or removed.")
        else:
            st.markdown(f"Registry name: `{name}`")
            st.caption(str(meta.get("description") or ""))
            if meta.get("input_requirements"):
                st.caption("Input requirements: "
                           + str(meta["input_requirements"]))
            if meta.get("synthesized") or meta.get("category") == "unknown":
                st.caption(_UNSYNTHESIZED_NOTE)
            if batch_enabled and not meta.get("batch_safe", False):
                st.caption("Not declared batch-safe: with batch processing "
                           "enabled, independent per-batch application is "
                           "not guaranteed by the metadata.")
        current_params = {key: value for key, value in step.items()
                          if key != "step"}
        params_meta = list((meta or {}).get("parameters") or [])
        covered = {param["name"] for param in params_meta}
        extra = [key for key in current_params if key not in covered]
        if extra:
            st.info("This step carries options the metadata does not "
                    "describe (preserved and judged by the authoritative "
                    "validation): " + ", ".join(sorted(extra)) + ".")
        values: dict[str, Any] = {}
        for param in params_meta:
            values[param["name"]] = _render_param_field(
                param, current_params.get(param["name"]),
                f"{prefix}{param['name']}")

        actions = st.columns([2, 1, 1, 2])
        if actions[0].button("Apply changes to the draft", key=f"{prefix}apply"):
            params, errors = _params_from_form(params_meta, values,
                                               current_params)
            if not errors:
                new_step: dict[str, Any] = {"step": name, **params}
                for key in extra:                 # preserved options
                    new_step[key] = current_params[key]
                errors = _component_errors(
                    "transformation", name,
                    {key: value for key, value in new_step.items()
                     if key != "step"})
            if errors:
                st.error("The step does not pass validation:\n- "
                         + "\n- ".join(errors))
            else:
                steps = list(st.session_state[_draft_state_key(flow)]["steps"])
                steps[index] = new_step
                _mutate_draft(flow, steps)
                st.rerun()
        if actions[1].button("Move up", key=f"{prefix}up",
                             disabled=index == 0,
                             help="Move the step one position earlier."):
            steps = list(st.session_state[_draft_state_key(flow)]["steps"])
            steps[index - 1], steps[index] = steps[index], steps[index - 1]
            _mutate_draft(flow, steps)
            st.rerun()
        if actions[2].button("Move down", key=f"{prefix}down",
                             disabled=index == total - 1,
                             help="Move the step one position later."):
            steps = list(st.session_state[_draft_state_key(flow)]["steps"])
            steps[index + 1], steps[index] = steps[index], steps[index + 1]
            _mutate_draft(flow, steps)
            st.rerun()
        remove_confirmed = actions[3].checkbox(
            "Confirm removal", key=f"{prefix}remove_confirm",
            help="Removes the step from the DRAFT - the saved "
                 "configuration changes only when the draft is saved.")
        if actions[3].button("Remove step", key=f"{prefix}remove",
                             disabled=not remove_confirmed):
            steps = list(st.session_state[_draft_state_key(flow)]["steps"])
            del steps[index]
            _mutate_draft(flow, steps)
            st.rerun()


def _render_add_step(flow: str | None, version: int) -> None:
    """Metadata-driven 'add a transformation' form (registry choices)."""
    entries = available_transformations()
    if not entries:
        st.info("No transformation is registered.")
        return
    label_by_name = {}
    for entry in entries:
        label = (f"{entry['display_name']} ({entry['name']})"
                 + (f" - {entry['category']}"
                    if entry.get("category") not in (None, "", "unknown")
                    else " - behaviour not documented"))
        label_by_name[str(entry["name"])] = label
    name = st.selectbox(
        "Transformation", sorted(label_by_name),
        key=f"fe_add_step_{_flow_ns(flow)}_name",
        format_func=lambda value: label_by_name[value],
        help="The choices come from the transformation registry - a newly "
             "registered transformation appears here automatically.")
    meta = _transformation_metadata(name) or {}
    st.caption(str(meta.get("description") or ""))
    if meta.get("input_requirements"):
        st.caption("Input requirements: " + str(meta["input_requirements"]))
    if meta.get("synthesized") or meta.get("category") == "unknown":
        st.caption(_UNSYNTHESIZED_NOTE)
    if not meta.get("batch_safe", False):
        st.caption("Batch safety: NOT declared batch-safe by the metadata.")
    params_meta = list(meta.get("parameters") or [])
    values: dict[str, Any] = {}
    prefix = f"fe_add_step_{_flow_ns(flow)}_{version}_"
    for param in params_meta:
        values[param["name"]] = _render_param_field(param, None,
                                                    f"{prefix}{param['name']}")
    if st.button("Add to draft", key=f"{prefix}add",
                 help="The step is added to the DRAFT - save the "
                      "transformations to write it to the configuration."):
        params, errors = _params_from_form(params_meta, values, {})
        if not errors:
            new_step = {"step": str(name), **params}
            errors = _component_errors("transformation", str(name), params)
            if errors:
                errors = [f"{name}: {error}" for error in errors]
        if errors:
            st.error("The step does not pass validation (it was NOT added "
                     "to the draft):\n- " + "\n- ".join(errors))
        else:
            steps = list(st.session_state[_draft_state_key(flow)]["steps"])
            steps.append(new_step)
            _mutate_draft(flow, steps)
            st.rerun()


def _render_param_field(param: dict, current: Any, key: str) -> Any:
    """Render ONE transformation parameter from its metadata descriptor.

    Widget type follows the metadata ``type``: ``bool`` checkbox, ``int`` /
    ``float`` number inputs, ``string_list`` / ``mapping`` text fields in
    the established list/mapping notation, ``options`` become a choice,
    everything else a free text field (``value`` parameters accept any
    YAML scalar, parsed with the same YAML semantics the configuration
    file uses). Required parameters are marked with ``*``; the metadata
    ``description`` and ``constraint`` travel with the widget as help.
    """
    ptype = str(param.get("type", "value"))
    label = str(param.get("label") or param.get("name"))
    if param.get("required"):
        label = f"{label} *"
    help_text = str(param.get("description") or "")
    if param.get("constraint"):
        help_text = (help_text + "\n\nConstraint: "
                     + str(param["constraint"])).strip()
    options = [str(option) for option in param.get("options") or ()]
    if options:
        choices = options
        index = choices.index(str(current)) if str(current) in choices else 0
        return st.selectbox(label, choices, index=index, key=key,
                            help=help_text)
    if ptype == "bool":
        # A REAL interactive checkbox (follow-up C3): it respects the
        # current value, the metadata default, the label, the description
        # and the widget key - and the resulting boolean travels through
        # _params_from_form for BOTH true and false.
        if current is not None:
            value = bool(current)
        else:
            value = bool(param.get("default") or False)
        return st.checkbox(label, value=value, key=key, help=help_text)
    if ptype in ("int", "float"):
        raw = current if current not in (None, "") else param.get("default")
        try:
            number = float(raw) if raw not in (None, "") else 0.0
        except (TypeError, ValueError):
            number = 0.0
        if ptype == "int":
            return st.number_input(label, value=int(number), step=1,
                                   key=key, help=help_text)
        return st.number_input(label, value=float(number), step=0.1,
                               key=key, help=help_text)
    if ptype == "string_list":
        return st.text_input(
            label, value=format_column_list(current) if current else "",
            key=key, help=help_text,
            placeholder="col1, col2")
    if ptype == "mapping":
        return st.text_input(
            label,
            value=format_column_mapping(current) if current else "",
            key=key, help=help_text,
            placeholder="old_name: new_name")
    # 'string' and the free-form 'value' scalar (string, number, boolean).
    initial = ""
    if current is not None:
        initial = str(current)
    elif param.get("default") is not None:
        initial = str(param.get("default"))
    return st.text_input(label, value=initial, key=key, help=help_text)


def _yaml_scalar(text: str) -> Any:
    """Parse one free-form scalar with YAML semantics (fallback: raw text).

    The value is written into the YAML configuration, so the same YAML
    rules apply to what the user types: numbers stay numbers, booleans
    stay booleans, everything else is a string. Unparseable text stays a
    string - the registry validator judges the result.
    """
    try:
        parsed = _yaml.safe_load(text)
    except _yaml.YAMLError:
        return text
    return text if parsed is None and text.strip() else parsed


def _params_from_form(params_meta: list[dict], values: dict,
                      current_params: dict) -> tuple[dict, list[str]]:
    """Build the parameter dict of ONE step from its metadata form.

    Returns ``(params, errors)``. Required parameters must be given;
    ``string_list`` / ``mapping`` parameters are parsed with the shared
    parsers; ``int`` / ``float`` are converted; ``value`` parameters are
    parsed as YAML scalars; ``bool`` parameters are persisted as TRUE when
    checked, and as FALSE when the step already carried the parameter or
    the metadata default is truthy (so unchecking a default-on parameter
    persists ``false`` instead of silently falling back to the default).
    Options the metadata does not describe are NOT
    invented here - preserved extras travel in the step unchanged (and are
    judged by the authoritative validation).
    """
    params: dict[str, Any] = {}
    errors: list[str] = []
    for param in params_meta:
        name = str(param["name"])
        ptype = str(param.get("type", "value"))
        raw = values.get(name)
        required = bool(param.get("required"))
        if ptype == "bool":
            if raw or current_params.get(name) is not None \
                    or bool(param.get("default") or False):
                params[name] = bool(raw)
            continue
        text = str(raw if raw is not None else "").strip()
        if not text:
            if required:
                errors.append(f"'{param.get('label', name)}' is required.")
            continue
        if ptype == "string_list":
            parsed, error = parse_column_list_text(text)
            if error:
                errors.append(error)
            elif parsed:
                params[name] = parsed
        elif ptype == "mapping":
            parsed, error = parse_column_mapping_text(text)
            if error:
                errors.append(error)
            elif parsed:
                params[name] = parsed
        elif ptype == "int":
            try:
                params[name] = int(text)
            except ValueError:
                errors.append(f"'{param.get('label', name)}' must be an "
                              f"integer, got {text!r}.")
        elif ptype == "float":
            try:
                params[name] = float(text)
            except ValueError:
                errors.append(f"'{param.get('label', name)}' must be a "
                              f"number, got {text!r}.")
        elif ptype == "value":
            params[name] = _yaml_scalar(text)
        else:
            params[name] = text
    return params, errors


# --------------------------------------------------------------------------- #
# DESTINATION & LOAD STRATEGY stage
# --------------------------------------------------------------------------- #


def render_destination_stage(document: dict, flow: str | None, scope: dict,
                             key_ns: str) -> None:
    """The DESTINATION & LOAD STRATEGY stage of the ACTIVE scope."""
    section_label(f"DESTINATION & LOAD STRATEGY - {scope['label']}")
    st.caption("Load modes come from the destination metadata (core/"
               "discovery) - only modes the selected destination really "
               "implements are offered, with the metadata default "
               "preselected. Connection details and connection tests stay "
               "on the Connections page.")

    targets = scope["targets"](document)
    if not targets:
        st.info("No destination is configured in this scope yet - add one "
                "below.")
    for index, target in enumerate(targets):
        if isinstance(target, dict):
            _render_destination_card(document, flow, scope, target, index,
                                     len(targets), key_ns)

    with st.expander("Add a destination to this scope", expanded=False):
        if config_service.uses_flows(document):
            add_mode = st.radio(
                "How to add",
                ("New connection", "From an existing connection"),
                key=f"{key_ns}fe_dst_add_mode", horizontal=True,
                help="A NEW connection is configured with the Connections "
                     "page's metadata-driven form; an EXISTING connection "
                     "from another flow is copied with a '_copy' "
                     "output-identity suffix, so two flows never write the "
                     "same file or table.")
        else:
            add_mode = "New connection"
        if add_mode == "New connection":
            _render_add_destination(flow, key_ns)
        else:
            _render_destination_from_existing(document, flow, scope, key_ns)


def _render_destination_card(document: dict, flow: str | None, scope: dict,
                             target: dict, index: int, total: int,
                             key_ns: str) -> None:
    """Inspect ONE destination and edit its loading mode (metadata only)."""
    raw_name = str(target.get("name", "") or "")
    display_name = raw_name or f"destination_{index + 1}"
    identifier = str(target.get("type", ""))
    metadata = _metadata_entry("destination", identifier) or {}
    label = metadata.get("display_name") or identifier
    prefix = f"{key_ns}fe_dst_{index}_{display_name}_"
    with st.expander(f"{display_name} - {label}", expanded=False):
        render_masked_summary("destination", target)
        if not metadata:
            st.warning("This destination connector is not registered - edit "
                       "it directly in the configuration file.")
            return

        modes = sorted({str(mode) for mode in
                        (metadata.get("supported_load_modes") or ())})
        default_mode = str(metadata.get("default_load_mode") or "")
        configured_mode = str(target.get("mode") or "")
        effective_mode = configured_mode or default_mode
        if not modes:
            st.warning("The metadata of this destination does not advertise "
                       "load modes - edit the mode directly in the "
                       "configuration file.")
        else:
            if configured_mode and configured_mode not in modes:
                st.warning(
                    f"The configured mode '{configured_mode}' is NOT "
                    f"advertised by this destination. The current setting "
                    f"is kept until you save a supported mode - the "
                    f"authoritative validation decides at save time.")
            mode = st.radio(
                "Load mode", modes,
                index=modes.index(effective_mode)
                if effective_mode in modes else 0,
                key=f"{prefix}mode",
                format_func=lambda value: LOAD_MODE_LABELS.get(value, value),
                horizontal=True,
                help="Only the modes the destination metadata advertises "
                     "are offered.")
            if mode in DESTRUCTIVE_LOAD_MODES:
                st.warning(
                    f"'{LOAD_MODE_LABELS.get(mode, mode)}' replaces "
                    f"existing data at this destination. Saving the "
                    f"configuration writes nothing - the run asks for an "
                    f"explicit confirmation before executing this mode.")
            new_entry = dict(target)
            if configured_mode or mode != default_mode:
                new_entry["mode"] = mode
            if mode == "upsert":
                key_text = st.text_input(
                    "Upsert key columns *",
                    value=format_column_list(target.get("key_columns"))
                    if target.get("key_columns") else "",
                    key=f"{prefix}keys",
                    help=_upsert_key_help(identifier)
                    + " Required for Upsert mode.")
                key_columns, parse_error = parse_column_list_text(key_text)
                if parse_error:
                    st.error(parse_error)
                elif key_columns:
                    new_entry["key_columns"] = key_columns

            if st.button("Save loading mode", key=f"{prefix}save"):
                errors: list[str] = []
                if mode == "upsert" and not new_entry.get("key_columns"):
                    errors.append(
                        "Upsert mode requires 'key_columns' - list the "
                        "destination column(s) that identify a record.")
                if not errors:
                    errors = _component_errors("destination", identifier,
                                               new_entry)
                if errors:
                    st.error("The loading mode does not pass validation "
                             "(nothing was saved):\n- "
                             + "\n- ".join(errors))
                else:
                    _save_configuration(
                        lambda doc, _name=raw_name, _entry=dict(new_entry):
                        scope["update_target"](doc, _name, _entry),
                        f"Load strategy of destination '{display_name}' "
                        f"saved (nothing was executed).")

        if total <= 1:
            st.caption("This is the only destination of the scope - a flow "
                       "needs at least one destination, so the removal is "
                       "refused.")
        confirmed = st.checkbox(
            f"Confirm removal of destination '{display_name}' (only the "
            f"configuration entry - no file, table or record is deleted)",
            key=f"{prefix}remove_confirm")
        if st.button("Remove destination", key=f"{prefix}remove",
                     disabled=not confirmed, type="primary"):
            _save_configuration(
                lambda doc: scope["remove_target"](doc, raw_name),
                f"Destination '{display_name}' removed from the scope.")


def _upsert_key_help(identifier: str) -> str:
    """The metadata help of the destination's 'key_columns' field (or the
    generic wording when the field is not declared)."""
    for field in _form_schema("destination", identifier) or []:
        if field.get("key") == "key_columns":
            return str(field.get("help") or "The upsert key columns.")
    return "The destination column(s) that identify a record."


def _render_destination_from_existing(document: dict, flow: str | None,
                                      scope: dict, key_ns: str) -> None:
    """Add a destination by starting from a connection configured elsewhere."""
    choices = _existing_connections(document, "destination", flow)
    if not choices:
        st.info("No other flow has configured destinations yet - add a new "
                "connection instead.")
        return
    labels = [label for label, _entry in choices]
    picked = st.selectbox("Existing destination", labels,
                          key=f"{key_ns}fe_dst_existing_pick",
                          help="The definition is COPIED into this scope "
                               "with a '_copy' output-identity suffix (name, "
                               "table, file stem), so the two flows never "
                               "write the same output.")
    entry = copy.deepcopy(dict(choices[labels.index(picked)][1]))
    config_service._suffix_destination_entry(entry, "_copy")
    name_value = st.text_input(
        "Destination name in this scope *",
        value=str(entry.get("name") or ""),
        key=f"{key_ns}fe_dst_existing_name",
        help="Destination names must be unique inside a flow.")
    if st.button("Add destination from existing connection",
                 key=f"{key_ns}fe_dst_existing_add"):
        entry["name"] = str(name_value or "").strip()
        errors = _component_errors("destination", str(entry.get("type")),
                                   entry)
        if errors:
            st.error("The destination configuration does not pass "
                     "validation (nothing was saved):\n- "
                     + "\n- ".join(errors))
        else:
            _save_configuration(
                lambda doc: scope["add_target"](doc, entry),
                f"Destination '{entry.get('name', '')}' added from an "
                f"existing connection (nothing was loaded).")


# --------------------------------------------------------------------------- #
# EXECUTION OPTIONS stage
# --------------------------------------------------------------------------- #


def render_execution_stage(document: dict, flow: str | None,
                           scope: dict) -> None:
    """The EXECUTION OPTIONS stage - exactly the model's defined options.

    The form starts from the existing ``execution`` section, so untouched
    settings survive every save (only the fields the form renders can
    change).
    """
    section_label(f"EXECUTION OPTIONS - {scope['label']}")
    st.caption("Batch processing, bounded retries and the watermark state "
               "file - only options that exist in the configuration model "
               "(the authoritative validation rejects anything else). "
               "Untouched settings survive every save. Saving never runs "
               "the pipeline.")
    execution = scope["execution"](document)
    batch = execution.get("batch") if isinstance(execution.get("batch"),
                                                 dict) else {}
    retries = execution.get("retries") if isinstance(
        execution.get("retries"), dict) else {}
    # All execution widgets are keyed per configuration AND per flow: the
    # execution settings of one flow can never leak into another (C1).
    exec_ns = f"fe_exec_{_flow_ns(flow)}"

    batch_enabled = st.checkbox(
        "Enable batch processing (streamed extraction and loading)",
        value=bool(batch.get("enabled", False)),
        key=f"{exec_ns}_batch_enabled",
        help="Supported sources stream bounded batches; the destination "
             "commits once at the end. Disabled = the complete dataset is "
             "extracted into one DataFrame (historical behaviour).")
    batch_size = st.text_input(
        "Batch size (records per batch)",
        value=str(batch.get("size", etl.DEFAULT_BATCH_SIZE)),
        key=f"{exec_ns}_batch_size",
        help="Positive integer. Default: "
             f"{etl.DEFAULT_BATCH_SIZE}.")
    retry_attempts = st.text_input(
        "Retry attempts (max)", value=str(retries.get("max_attempts", 3)),
        key=f"{exec_ns}_retry_attempts",
        help="Bounded retries for TRANSIENT failures only (connection "
             "drops, deadlocks). Configuration, SQL and constraint errors "
             "are never retried; append loads are never retried.")
    retry_delay = st.text_input(
        "Retry initial delay (seconds)",
        value=str(retries.get("initial_delay_seconds", 1)),
        key=f"{exec_ns}_retry_delay",
        help="Initial delay before the first retry.")
    retry_backoff = st.text_input(
        "Retry backoff multiplier",
        value=str(retries.get("backoff_multiplier", 2)),
        key=f"{exec_ns}_retry_backoff",
        help="Multiplier applied to the delay after every retry.")
    retry_max_delay = st.text_input(
        "Retry maximum delay (seconds)",
        value=str(retries.get("max_delay_seconds", 30)),
        key=f"{exec_ns}_retry_max_delay",
        help="Upper bound of the retry delay.")
    state_path = st.text_input(
        "Watermark state file",
        value=str(execution.get("state_path", etl.DEFAULT_STATE_PATH)),
        key=f"{exec_ns}_state_path",
        help="JSON file with the last watermark per source. Relative paths "
             "resolve against the configuration file's directory. Only "
             "used when at least one source enables incremental "
             "extraction.")

    if st.button("Save execution options", key=f"{exec_ns}_save"):
        values, errors = _build_execution_values(
            execution, batch_enabled, batch_size, retry_attempts, retry_delay,
            retry_backoff, retry_max_delay, state_path)
        if errors:
            st.error("The execution options do not pass validation:\n- "
                     + "\n- ".join(errors))
        else:
            _save_configuration(
                lambda doc: scope["set_execution"](doc, values),
                "Execution options saved - the next run uses them "
                "(nothing was executed).")


def _build_execution_values(existing: dict, batch_enabled: bool,
                            batch_size: str, retry_attempts: str,
                            retry_delay: str, retry_backoff: str,
                            retry_max_delay: str,
                            state_path: str) -> tuple[dict | None, list[str]]:
    """Merge the form into the existing execution section (untouched
    settings survive; the authoritative validator rejects unknown keys)."""
    values: dict[str, Any] = dict(existing)
    errors: list[str] = []

    batch = dict(existing.get("batch") or {})
    batch["enabled"] = bool(batch_enabled)
    size_text = str(batch_size or "").strip()
    if size_text and size_text != str(existing.get("size",
                                                   etl.DEFAULT_BATCH_SIZE)):
        try:
            size = int(size_text)
        except ValueError:
            errors.append("The batch size must be a positive integer.")
        else:
            if size < 1:
                errors.append("The batch size must be a positive integer.")
            else:
                batch["size"] = size
    if batch.get("enabled") or "batch" in existing or "size" in batch:
        values["batch"] = batch
    elif "batch" in values:
        del values["batch"]

    retries = dict(existing.get("retries") or {})
    for key, text, cast, default, label in (
            ("max_attempts", retry_attempts, int, 3, "Retry attempts"),
            ("initial_delay_seconds", retry_delay, float, 1,
             "Retry initial delay"),
            ("backoff_multiplier", retry_backoff, float, 2,
             "Retry backoff multiplier"),
            ("max_delay_seconds", retry_max_delay, float, 30,
             "Retry maximum delay")):
        stripped = str(text or "").strip()
        initial = existing.get("retries", {}).get(key) \
            if isinstance(existing.get("retries"), dict) else None
        if initial is None:
            initial = default
        if not stripped or stripped == str(initial):
            continue                      # untouched: keep the saved value
        try:
            number = cast(stripped)
        except ValueError:
            errors.append(f"The {label.lower()} must be a number.")
            continue
        if number < 1 and key == "max_attempts":
            errors.append("The retry attempts must be at least 1.")
            continue
        retries[key] = number
    if retries:
        values["retries"] = retries
    elif "retries" in values:
        del values["retries"]

    state_text = str(state_path or "").strip() or etl.DEFAULT_STATE_PATH
    if state_text != etl.DEFAULT_STATE_PATH or "state_path" in existing:
        values["state_path"] = state_text

    return (None if errors else values), errors


# --------------------------------------------------------------------------- #
# Page entry point
# --------------------------------------------------------------------------- #


def render_flow_editor_page() -> None:
    """Flow Editor: create, edit and remove the flows of the ACTIVE project.

    Structured stages (sources, transformations, destination & load
    strategy, execution options) replace the former Pipeline
    Configuration page - no workflow canvas, one metadata source
    (``core/discovery``), one configuration service, one engine.
    """
    page_header("Flow Editor",
                "Create, edit and remove the flows of the active project: "
                "sources, transformations, destination loading mode and "
                "execution options in one structured editor. Every form is "
                "generated from the Phase 3 discovery metadata; every save "
                "is validated, backed up and written atomically. Saving "
                "never runs a flow.")

    try:
        document = config_service.load_document(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        config_read_error(exc, "before editing flows")
        st.stop()

    if config_service.uses_flows(document):
        flow = render_flow_management(document)
        st.divider()
    else:
        flow = None
        st.caption("Legacy single-pipeline configuration: the stages below "
                   "edit its sections exactly as they are stored - the "
                   "legacy form is preserved (no silent conversion). "
                   "Adding the first flow converts the configuration to "
                   "the Multi-Flow form explicitly.")
        with st.expander("Add a flow", expanded=False):
            _render_add_flow_form(document)
        st.divider()

    key_ns = _page_key_ns(flow)
    scope = _scope_for(flow)

    render_source_stage(document, flow, scope, key_ns)
    st.divider()
    render_transformation_stage(document, flow)
    st.divider()
    render_destination_stage(document, flow, scope, key_ns)
    st.divider()
    render_execution_stage(document, flow, scope)
