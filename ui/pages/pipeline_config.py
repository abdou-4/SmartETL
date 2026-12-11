"""Pipeline Configuration page: destination form, source management,
flow manager and transform editors - every edit goes through the
shared configuration service and is validated before it is saved.

Phase 4 Stage 4: this page is RETIRED from the navigation - the generic,
metadata-driven Flow Editor (``ui/pages/flow_editor.py``) replaces it.
The module stays as the tested Phase D compatibility layer: its functions
(flow manager, flow-scoped editors) remain importable through the
``app`` facade and keep their contract tests green.
"""

from __future__ import annotations

from typing import Any
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS
from state_store import WatermarkStore  # noqa: E402  (watermark state)

from ui.components.widgets import (  # noqa: F401
    _format_scalar,
    _resolved_state_path,
    config_read_error,
    page_header,
    section_label,
)

from ui.services.display import (  # noqa: F401
    DESTINATION_LABELS,
    SOURCE_LABELS,
    describe_config,
    sanitize_error,
)

from ui.services.forms import (  # noqa: F401
    DEST_FORM_PREFIX,
    SRC_NEW_FORM_PREFIX,
    SRC_REMOVE_CONFIRM_PREFIX,
    SRC_SAVE_CONFIRM_PREFIX,
    _mask_source_config,
    _mask_target_config,
    _render_connector_fields,
    _save_configuration,
    _test_destination_availability,
    _test_source_availability,
    build_source_from_form,
    build_target_from_form,
    form_initial_values,
)

import ui.state as _ui_state  # noqa: F401
import ui.services.registry as registry  # noqa: F401

def render_flow_manager(document: dict) -> str | None:
    """The FLOW MANAGER section of the Pipeline Configuration page.

    Multi-Flow configurations ('pipeline.flows', Phase B) are managed here -
    the seven-page navigation stays unchanged. The list/select/add/duplicate/
    rename/remove operations go through the Phase B configuration service
    (round-trip YAML, timestamped backup, atomic write, full validation on
    every save): saving NEVER executes a flow and NEVER touches any source
    file, database table or destination record - removing a flow removes
    ONLY its configuration entry.

    Returns the selected flow name (the sections below edit exactly this
    flow's sources, transformations, execution settings and destinations).
    """
    flows = config_service.get_flows(document)
    names = [str(entry.get("name", f"flow_{index + 1}"))
             for index, entry in enumerate(flows)]
    if not names:
        return None

    section_label("FLOW MANAGER")
    st.caption("This configuration defines several flows. Every flow is a "
               "complete, independent pipeline section (its own sources, "
               "transformations, execution settings and destinations) with "
               "a unique name; it runs SEQUENTIALLY through the Phase C "
               "orchestrator. Saving never runs a flow. Removing a flow "
               "removes only its configuration - never source files, "
               "database tables or destination records.")

    summary = st.columns([2, 3])
    with summary[0]:
        selected = st.selectbox(
            "Flow to configure", names, key="fm_flow_selection",
            help="The sections below edit exactly this flow; the other "
                 "flows are never modified by them.")
    with summary[1]:
        flow = next((entry for entry in flows
                     if str(entry.get("name")) == selected), {})
        sources = flow.get("sources") or []
        transforms = flow.get("transforms") or []
        destination_count = (len(flow.get("targets") or [])
                             if isinstance(flow.get("targets"), list)
                             else (1 if flow.get("target") else 0))
        execution = flow.get("execution") or {}
        batch = execution.get("batch") if isinstance(execution.get("batch"),
                                                     dict) else {}
        st.caption(f"Flow `{selected}`: {len(sources)} source(s), "
                   f"{len(transforms)} transformation(s), "
                   f"{destination_count} destination(s), batch "
                   f"{'enabled' if batch.get('enabled') else 'disabled'}"
                   + (f" (size {batch.get('size')})"
                      if batch.get("enabled") and batch.get("size")
                      else ""))

    # ---- Add a flow -------------------------------------------------------- #
    with st.expander("Add a new flow"):
        st.caption("A flow needs at least one source and one destination to "
                   "be valid - collect them below. The new flow is appended "
                   "AFTER the existing flows (execution follows the "
                   "configured order). Nothing is extracted or loaded.")
        add_flow_name = st.text_input(
            "Flow name", value="", key="fm_add_flow_name",
            help="Unique, non-empty name of the new flow (case-sensitive; "
                 "also the namespace of its incremental watermarks).")
        st.markdown("**First source of the new flow**")
        src_type = st.selectbox(
            "Source type", sorted(SOURCE_CONNECTORS), key="fm_add_src_type",
            format_func=lambda value: SOURCE_LABELS.get(value, value),
            help="Discovered from the source connector registry.")
        src_connector = registry.get_source_connector(src_type)
        src_name = st.text_input(
            "Source name", value="", key="fm_add_src_name",
            help="Unique name of the source INSIDE this flow (two flows may "
                 "reuse a source name; inside one flow names are unique).")
        src_values = _render_connector_fields(
            src_connector.form_fields(),
            form_initial_values(src_connector, None), "fm_add_src_",
            supported_modes=())
        new_source, src_errors = build_source_from_form(
            src_connector, src_values, name_value=src_name)
        if src_errors:
            st.error("The first source does not pass the connector "
                     "validation:\n- " + "\n- ".join(src_errors))
        elif new_source is not None:
            st.code(config_service.dump_document(new_source).rstrip(),
                    language="yaml")
        st.markdown("**Destination of the new flow**")
        dest_type = st.selectbox(
            "Destination type", sorted(DESTINATION_CONNECTORS),
            key="fm_add_dest_type",
            format_func=lambda value: DESTINATION_LABELS.get(value, value),
            help="Discovered from the destination connector registry.")
        dest_connector = registry.get_destination_connector(dest_type)
        st.caption(f"Supported loading modes: "
                   f"{', '.join(sorted(dest_connector.supported_load_modes))}.")
        dest_name = st.text_input(
            "Destination name", value="", key="fm_add_dest_name",
            help="Unique, non-empty name of the destination inside this "
                 "flow.")
        dest_values = _render_connector_fields(
            dest_connector.form_fields(),
            form_initial_values(dest_connector, None), "fm_add_dest_",
            supported_modes=dest_connector.supported_load_modes)
        new_target, dest_errors = build_target_from_form(
            dest_connector, dest_values, current_target=None)
        if new_target is not None and dest_name.strip():
            new_target = {"name": dest_name.strip(), **new_target}
        if not dest_name.strip():
            dest_errors.append("A destination needs a non-empty 'name'.")
        if dest_errors:
            st.error("The destination does not pass the connector "
                     "validation:\n- " + "\n- ".join(dest_errors))
        elif new_target is not None:
            st.code(config_service.dump_document(new_target).rstrip(),
                    language="yaml")
        add_confirmed = st.checkbox(
            "I confirm adding this flow to config.yaml",
            key="fm_add_confirmed")
        if st.button("Add flow", key="fm_add_button",
                     disabled=not add_confirmed):
            problems = []
            if not add_flow_name.strip():
                problems.append("A flow needs a non-empty 'name'.")
            if new_source is None:
                problems.append("Fix the first source above first.")
            if new_target is None:
                problems.append("Fix the destination above first.")
            if problems:
                st.error("The new flow is not complete:\n- "
                         + "\n- ".join(problems))
            else:
                def _apply_add(doc, _name=add_flow_name.strip(),
                               _source=new_source, _target=new_target):
                    config_service.add_flow(doc, {"name": _name,
                                                  "sources": [_source],
                                                  "target": _target})
                _save_configuration(
                    _apply_add,
                    f"Flow '{add_flow_name.strip()}' added - it runs LAST "
                    f"(configured order) and is now editable below "
                    f"(nothing was executed).")

    # ---- Duplicate a flow -------------------------------------------------- #
    with st.expander("Duplicate a flow"):
        st.caption("The duplicate is a full COPY of the selected flow's "
                   "configuration (sources, transformations, destinations, "
                   "execution settings) under a NEW unique name. To keep the "
                   "two flows from ever writing the same output, the copy's "
                   "destination identifiers (name, table/file stem) get a "
                   "'_copy' suffix - adjust them afterwards if needed. Pure "
                   "configuration: no data is read, copied or written, and "
                   "the copy's incremental watermarks start fresh.")
        dup_source = st.selectbox("Flow to duplicate", names,
                                  key="fm_duplicate_source")
        dup_name = st.text_input(
            "Name of the copy", value="", key="fm_duplicate_name",
            help="Must not already exist (flow names are unique).")
        dup_confirmed = st.checkbox(
            "I confirm duplicating this flow (configuration only)",
            key="fm_duplicate_confirmed")
        if st.button("Duplicate flow", key="fm_duplicate_button",
                     disabled=not dup_confirmed):
            def _apply_dup(doc, _source=dup_source, _name=dup_name):
                config_service.duplicate_flow(doc, _source, _name.strip(),
                                              adjust_destinations=True)
            _save_configuration(
                _apply_dup,
                f"Flow '{dup_source}' duplicated as '{dup_name.strip()}' "
                f"(nothing was executed).")

    # ---- Rename a flow ----------------------------------------------------- #
    with st.expander("Rename a flow"):
        st.caption("Renaming keeps the flow's position and configuration and "
                   "changes ONLY its name. Note: the incremental watermark "
                   "namespace contains the flow name, so a renamed flow "
                   "starts with a FRESH watermark state (the state stored "
                   "under the old name is kept in the state file, never "
                   "deleted).")
        rename_source = st.selectbox("Flow to rename", names,
                                     key="fm_rename_source")
        rename_name = st.text_input(
            "New name", value="", key="fm_rename_name",
            help="Unique, non-empty; must not collide with another flow.")
        rename_confirmed = st.checkbox(
            "I confirm renaming this flow", key="fm_rename_confirmed")
        if st.button("Rename flow", key="fm_rename_button",
                     disabled=not rename_confirmed):
            def _apply_rename(doc, _old=rename_source, _new=rename_name):
                config_service.rename_flow(doc, _old, _new.strip())
            _save_configuration(
                _apply_rename,
                f"Flow '{rename_source}' renamed to '{rename_name.strip()}' "
                f"(nothing was executed).")

    # ---- Remove a flow ----------------------------------------------------- #
    with st.expander("Remove a flow"):
        st.caption("Removes ONLY the flow's configuration entry. Source "
                   "files, database tables and destination records are "
                   "NEVER touched. The LAST flow cannot be removed (a "
                   "pipeline needs at least one flow).")
        remove_flow_name = st.selectbox("Flow to remove", names,
                                        key="fm_remove_source")
        remove_confirmed = st.checkbox(
            f"I confirm removing the configuration of '{remove_flow_name}' "
            f"(no file, table or record is deleted)",
            key="fm_remove_confirmed")
        if st.button("Remove flow", key="fm_remove_button",
                     disabled=not remove_confirmed):
            def _apply_remove(doc, _name=remove_flow_name):
                config_service.remove_flow(doc, _name)
            _save_configuration(
                _apply_remove,
                f"Flow '{remove_flow_name}' removed from the configuration.")

    return selected

def render_flow_transforms_editor(document: dict, flow_name: str) -> None:
    """TRANSFORMATIONS editor of ONE flow (Phase D, JSON, validated on save).

    The existing transformation steps are edited as a JSON list - exactly
    the structure the engine consumes (same step names, same parameters as
    the AI Transformation Assistant suggests). The full list is validated
    by save_config through etl.validate_config: an invalid step never
    reaches the YAML file. Nothing is executed here.
    """
    import json as _json

    steps = config_service.get_flow_transforms(document, flow_name)
    st.markdown("**Configured transformation steps:** "
                + (", ".join(str(step.get("step", "?")) for step in steps)
                   or "none"))
    with st.expander("Edit transformation steps (JSON)"):
        st.caption("A JSON list of step objects, e.g. "
                   '`[{"step": "select_columns", "columns": ["id"]}, '
                   '{"step": "trim", "columns": ["nom"]}]`. The step names '
                   'are the engine registry names (see the AI Transformation '
                   "Assistant for grounded suggestions). An empty list "
                   "removes the flow's transformations.")
        default_text = _json.dumps(steps, indent=2, default=str) if steps else "[]"
        text = st.text_area(
            "Transformation steps (JSON)", value=default_text,
            height=220, key=f"fm_transforms_{flow_name}")
        parsed = None
        parse_error = None
        try:
            candidate = _json.loads(text) if text.strip() else []
            if not isinstance(candidate, list):
                parse_error = "The JSON must be a LIST of step objects."
            elif not all(isinstance(step, dict) for step in candidate):
                parse_error = "Every step must be a JSON object."
            else:
                parsed = candidate
        except ValueError as exc:
            parse_error = f"Invalid JSON: {exc}"
        if parse_error:
            st.error(parse_error)
        transforms_confirmed = st.checkbox(
            "I confirm saving the transformations of this flow",
            key=f"fm_transforms_confirm_{flow_name}")
        if st.button("Save transformations", key=f"fm_transforms_save_{flow_name}",
                     disabled=(parsed is None or not transforms_confirmed)):
            def _apply(doc, _steps=parsed):
                config_service.set_flow_transforms(doc, flow_name, _steps)
            _save_configuration(
                _apply,
                f"Transformations of flow '{flow_name}' saved (nothing was "
                f"executed).")

def render_pipeline_config_page() -> None:
    """Inspect, change and save the pipeline configuration (YAML is truth)."""
    page_header("Pipeline Configuration",
                f"Edits the real `{_ui_state.active_config_path().name}` - the YAML file stays "
                f"the single source of truth. Every save is validated, backed "
                f"up (backups/ folder) and written atomically. Saving never "
                f"runs the pipeline.")

    try:
        document = config_service.load_document(_ui_state.active_config_path())
        view = describe_config(etl.load_config(_ui_state.active_config_path()))
    except etl.ConfigError as exc:
        config_read_error(exc, "before configuring")
        st.stop()

    # ---- Flow Manager (Phase D: only for 'pipeline.flows' configurations) -- #
    # The sections below (destinations, execution, sources, transformations)
    # edit exactly the flow selected here; the other flows are never touched.
    if config_service.uses_flows(document):
        selected_flow = render_flow_manager(document)
        st.divider()
    else:
        selected_flow = None
    key_prefix = f"fm_flow_{selected_flow}_" if selected_flow else ""

    # Scope-local accessors: ONE place decides whether a section reads and
    # writes the pipeline level (legacy form) or the SELECTED flow (Phase D).
    if selected_flow:
        def _scope_targets(doc):
            return config_service.flow_targets(doc, selected_flow)

        def _scope_update_target(doc, name, target):
            config_service.update_flow_target(doc, selected_flow, name, target)

        def _scope_set_first_target(doc, target):
            config_service.update_flow_target(
                doc, selected_flow,
                str(config_service.flow_targets(doc, selected_flow)[0]
                    .get("name", "")), target)

        def _scope_add_target(doc, target):
            config_service.add_flow_target(doc, selected_flow, target)

        def _scope_remove_target(doc, name):
            config_service.remove_flow_target(doc, selected_flow, name)

        def _scope_get_execution(doc):
            return config_service.get_flow_execution(doc, selected_flow)

        def _scope_set_execution(doc, values):
            config_service.set_flow_execution(doc, selected_flow, values)

        def _scope_sources(doc):
            return config_service.flow_sources(doc, selected_flow)

        def _scope_update_source(doc, name, source):
            config_service.update_flow_source(doc, selected_flow, name, source)

        def _scope_add_source(doc, source):
            config_service.add_flow_source(doc, selected_flow, source)

        def _scope_remove_source(doc, name):
            config_service.remove_flow_source(doc, selected_flow, name)

        def _scope_update_incremental(doc, name, incremental):
            config_service.update_flow_source_incremental(
                doc, selected_flow, name, incremental)
    else:
        def _scope_targets(doc):
            return config_service.get_targets(doc)

        def _scope_update_target(doc, name, target):
            config_service.update_target(doc, name, target)

        def _scope_set_first_target(doc, target):
            config_service.set_target(doc, target)

        def _scope_add_target(doc, target):
            config_service.add_target(doc, target)

        def _scope_remove_target(doc, name):
            config_service.remove_target(doc, name)

        def _scope_get_execution(doc):
            return config_service.get_execution(doc)

        def _scope_set_execution(doc, values):
            config_service.set_execution(doc, values)

        def _scope_sources(doc):
            return config_service.get_sources(doc)

        def _scope_update_source(doc, name, source):
            config_service.update_source(doc, name, source)

        def _scope_add_source(doc, source):
            config_service.add_source(doc, source)

        def _scope_remove_source(doc, name):
            config_service.remove_source(doc, name)

        def _scope_update_incremental(doc, name, incremental):
            config_service.update_source_incremental(doc, name, incremental)

    # ---- Destinations (Phase 3.7: manage the destination LIST) ------------- #
    section_label(f"DESTINATIONS - FLOW '{selected_flow}'"
                  if selected_flow else "DESTINATIONS")
    st.caption("Every destination is independent: its own connector, "
               "database/file, schema/table and loading mode. "
               + ("THIS flow loads ITS transformed data into the "
                  "destinations below; the other flows' destinations are "
                  "not shown here. "
                  if selected_flow else
                  "The pipeline extracts and transforms ONCE, then loads the "
                  "same transformed data into every destination. ")
               + "Each destination commits in its OWN transaction - there "
               "is no transaction spanning them. Saving never runs the "
               "pipeline.")

    configured_targets = _scope_targets(document)

    for target_index, configured_target in enumerate(configured_targets):
        raw_name = str(configured_target.get("name") or "")
        target_name = raw_name or \
            f"{configured_target.get('type', 'target')}_destination"
        display = DESTINATION_LABELS.get(str(configured_target.get("type")),
                                         str(configured_target.get("type", "?")))
        with st.expander(f"{target_name} - {display}"):
            detail_rows = _mask_target_config(configured_target)
            if detail_rows:
                st.markdown("\n".join(
                    f"- **{key}:** `{value}`"
                    for key, value in detail_rows.items()))

            # ---- edit form (rendered BEFORE the test button, so the test
            # checks the PROPOSED configuration, exactly like the Phase 3.3
            # single-destination form did) ----
            edit_type_names = sorted(DESTINATION_CONNECTORS)
            current_type = str(configured_target.get("type", ""))
            selected_type = st.selectbox(
                "Destination type", edit_type_names,
                index=(edit_type_names.index(current_type)
                       if current_type in edit_type_names else 0),
                format_func=lambda value: DESTINATION_LABELS.get(value, value),
                key=f"{key_prefix}dest_edit_type_{target_index}_{target_name}")
            edit_connector = registry.get_destination_connector(selected_type)
            # Switching the destination type resets this destination's form
            # widgets (same protection as the Phase 3.3 single-destination
            # form: no value of the previous connector leaks into the new
            # connector's form).
            form_type_key = (f"{key_prefix}dest_edit_form_type_"
                             f"{target_index}_{target_name}")
            if st.session_state.get(form_type_key) != selected_type:
                stale_prefix = (f"{key_prefix}dest_edit_{target_index}_"
                                f"{target_name}_")
                for stale_key in [key for key in st.session_state
                                  if isinstance(key, str)
                                  and key.startswith(stale_prefix)]:
                    del st.session_state[stale_key]
                st.session_state[form_type_key] = selected_type
            default_name = target_name
            edit_name = st.text_input(
                "Destination name", value=default_name,
                key=f"{key_prefix}dest_edit_name_{target_index}_{target_name}",
                help="Unique, non-empty name of this destination (shown in "
                     "the overview, the results and the run summary).")
            edit_values = _render_connector_fields(
                edit_connector.form_fields(),
                form_initial_values(edit_connector, configured_target),
                f"{key_prefix}dest_edit_{target_index}_{target_name}_",
                supported_modes=edit_connector.supported_load_modes)
            edited_target, edit_errors = build_target_from_form(
                edit_connector, edit_values,
                current_target=configured_target)
            if edited_target is not None and edit_name.strip():
                edited_target = {"name": edit_name.strip(), **edited_target}
            if not edit_name.strip():
                edit_errors.append("A destination needs a non-empty 'name'.")

            if edit_errors:
                st.error("The edited destination does not pass validation:\n- "
                         + "\n- ".join(edit_errors))
            elif edited_target is not None:
                st.markdown("**Proposed destination entry (preview):**")
                st.code(config_service.dump_document(edited_target).rstrip(),
                        language="yaml")

            if st.button("Test availability",
                         key=f"{key_prefix}dest_test_{target_index}_{target_name}",
                         help="Read-only check of the PROPOSED "
                              "configuration: never loads data, never "
                              "modifies the destination."):
                if edited_target is None:
                    st.warning("Fix the validation errors above first - "
                               "nothing was tested.")
                else:
                    _test_destination_availability(edited_target)

            edit_confirmed = st.checkbox(
                "I confirm saving the edited destination",
                key=f"{key_prefix}dest_edit_confirm_{target_index}_{target_name}")
            if st.button("Save changes to this destination",
                         key=f"{key_prefix}dest_edit_save_{target_index}_{target_name}",
                         disabled=(edited_target is None or not edit_confirmed)):
                def _apply_edit(doc, _name=raw_name, _target=edited_target):
                    if _name:
                        _scope_update_target(doc, _name, _target)
                    else:
                        # A legacy destination without a 'name': replace the
                        # single target entry directly (the editor asked for
                        # a name, which is part of the proposed entry).
                        _scope_set_first_target(doc, _target)
                _save_configuration(
                    _apply_edit, f"Destination '{target_name}' updated.")

            only_destination = len(configured_targets) == 1
            if only_destination:
                st.caption("This is the only destination - it cannot be "
                           "removed through the interface (a pipeline needs "
                           "at least one destination).")
            remove_confirmed = st.checkbox(
                f"I confirm removing the ENTRY of '{target_name}' (no file, "
                f"table or record is deleted)",
                key=f"{key_prefix}dest_remove_confirm_{target_index}_{target_name}",
                disabled=only_destination)
            if st.button("Remove this destination",
                         key=f"{key_prefix}dest_remove_{target_index}_{target_name}",
                         disabled=(only_destination or not remove_confirmed)):
                def _apply_remove(doc, _name=raw_name):
                    _scope_remove_target(doc, _name)
                _save_configuration(
                    _apply_remove, f"Destination '{target_name}' removed from "
                                   f"the configuration.")

    with st.expander("Add a new destination"):
        add_type_names = sorted(DESTINATION_CONNECTORS)
        add_type = st.selectbox(
            "Destination type", add_type_names,
            format_func=lambda value: DESTINATION_LABELS.get(value, value),
            key=f"{key_prefix}dest_add_type",
            help="Discovered from the destination connector registry.")
        add_connector = registry.get_destination_connector(add_type)
        st.caption(f"Supported loading modes: "
                   f"{', '.join(sorted(add_connector.supported_load_modes))}.")
        add_name = st.text_input(
            "Destination name", value="", key=f"{key_prefix}dest_add_name",
            help="Unique, non-empty name of the destination inside the "
                 "pipeline.")
        add_values = _render_connector_fields(
            add_connector.form_fields(),
            form_initial_values(add_connector, None),
            f"{key_prefix}{DEST_FORM_PREFIX}",
            supported_modes=add_connector.supported_load_modes)
        new_target, add_errors = build_target_from_form(
            add_connector, add_values, current_target=None)
        if new_target is not None and add_name.strip():
            new_target = {"name": add_name.strip(), **new_target}
        if not add_name.strip():
            add_errors.append("A destination needs a non-empty 'name'.")
        if add_errors:
            st.error("The new destination does not pass the connector "
                     "validation:\n- " + "\n- ".join(add_errors))
        elif new_target is not None:
            st.markdown("**New destination entry (preview):**")
            st.code(config_service.dump_document(new_target).rstrip(),
                    language="yaml")
        add_confirmed = st.checkbox(
            "I confirm appending this destination to config.yaml",
            key=f"{key_prefix}dest_add_confirmed")
        if st.button("Add destination", key=f"{key_prefix}dest_add_button",
                     disabled=(new_target is None or not add_confirmed)):
            def _apply_add(doc, _target=new_target):
                _scope_add_target(doc, _target)
            _save_configuration(
                _apply_add, "Destination added - the pipeline now loads the "
                            "transformed data into every configured "
                            "destination (nothing was executed).")


    # ---- Execution settings (Phase 3.4) ------------------------------------- #
    st.divider()
    section_label(f"EXECUTION SETTINGS - FLOW '{selected_flow}'"
                  if selected_flow else "EXECUTION SETTINGS")
    st.caption("Batch processing, bounded retries and the watermark state "
               "file (Phase 3.4)"
               + (" - PER FLOW: each flow may stream in batches while "
                  "another runs in full-DataFrame mode, and each flow's "
                  "watermarks live in the flow's own namespace."
                  if selected_flow else
                  ". Saving never runs the pipeline - and a disabled batch "
                  "section keeps the full-DataFrame behaviour."))
    execution = _scope_get_execution(document)
    batch_cfg = execution.get("batch") if isinstance(execution.get("batch"),
                                                     dict) else {}
    retries_cfg = execution.get("retries") if isinstance(
        execution.get("retries"), dict) else {}
    exec_enabled = st.checkbox(
        "Enable batch processing (streamed extraction and loading)",
        value=bool(batch_cfg.get("enabled", False)),
        key=f"{key_prefix}exec_batch_enabled",
        help="Supported sources stream bounded batches; the destination "
             "commits once at the end. Disabled = the complete dataset is "
             "extracted into one DataFrame (historical behaviour).")
    exec_size = st.text_input(
        "Batch size (records per batch)",
        value=str(batch_cfg.get("size", etl.DEFAULT_BATCH_SIZE)),
        key=f"{key_prefix}exec_batch_size",
        help="Positive integer. Default: 10,000.")
    exec_state_path = st.text_input(
        "Watermark state file",
        value=str(execution.get("state_path", etl.DEFAULT_STATE_PATH)),
        key=f"{key_prefix}exec_state_path",
        help="JSON file with the last watermark per source. Relative paths "
             "resolve against the configuration file's directory. Only used "
             "when at least one source enables incremental extraction.")
    exec_max_attempts = st.text_input(
        "Retry attempts (max)", value=str(retries_cfg.get("max_attempts", 3)),
        key=f"{key_prefix}exec_retry_attempts",
        help="Bounded retries for TRANSIENT failures only (connection "
             "drops, deadlocks). Configuration, SQL and constraint errors "
             "are never retried; append loads are never retried.")
    exec_initial_delay = st.text_input(
        "Retry initial delay (seconds)",
        value=str(retries_cfg.get("initial_delay_seconds", 1)),
        key=f"{key_prefix}exec_retry_delay")
    exec_backoff = st.text_input(
        "Retry backoff multiplier",
        value=str(retries_cfg.get("backoff_multiplier", 2)),
        key=f"{key_prefix}exec_retry_backoff")
    exec_max_delay = st.text_input(
        "Retry maximum delay (seconds)",
        value=str(retries_cfg.get("max_delay_seconds", 30)),
        key=f"{key_prefix}exec_retry_max_delay")

    def _build_execution_values() -> tuple[dict | None, list[str]]:
        """Assemble the execution section from the form (errors collected)."""
        values: dict[str, Any] = {}
        errors: list[str] = []
        size_text = str(exec_size or "").strip()
        if size_text and size_text != str(etl.DEFAULT_BATCH_SIZE):
            try:
                size = int(size_text)
            except ValueError:
                errors.append("The batch size must be a positive integer.")
            else:
                if size < 1:
                    errors.append("The batch size must be a positive integer.")
                else:
                    values.setdefault("batch", {})
                    values["batch"]["size"] = size
        if exec_enabled:
            values.setdefault("batch", {})
            values["batch"]["enabled"] = True
        delay_text = str(exec_initial_delay or "").strip()
        if delay_text and delay_text != "1":
            try:
                values.setdefault("retries", {})
                values["retries"]["initial_delay_seconds"] = float(delay_text)
            except ValueError:
                errors.append("The retry initial delay must be a number.")
        attempts_text = str(exec_max_attempts or "").strip()
        if attempts_text and attempts_text != "3":
            try:
                attempts = int(attempts_text)
            except ValueError:
                errors.append("The retry attempts must be an integer.")
            else:
                if attempts < 1:
                    errors.append("The retry attempts must be at least 1.")
                else:
                    values.setdefault("retries", {})
                    values["retries"]["max_attempts"] = attempts
        backoff_text = str(exec_backoff or "").strip()
        if backoff_text and backoff_text != "2":
            try:
                values.setdefault("retries", {})
                values["retries"]["backoff_multiplier"] = float(backoff_text)
            except ValueError:
                errors.append("The retry backoff multiplier must be a number.")
        max_delay_text = str(exec_max_delay or "").strip()
        if max_delay_text and max_delay_text != "30":
            try:
                values.setdefault("retries", {})
                values["retries"]["max_delay_seconds"] = float(max_delay_text)
            except ValueError:
                errors.append("The retry maximum delay must be a number.")
        state_text = str(exec_state_path or "").strip()
        if state_text and state_text != etl.DEFAULT_STATE_PATH:
            values["state_path"] = state_text
        return (values if not errors else None), errors

    exec_confirmed = st.checkbox(
        "I confirm saving the execution settings",
        key=f"{key_prefix}exec_save_confirmed")
    if st.button("Save Execution Settings", key=f"{key_prefix}exec_save_button",
                 disabled=not exec_confirmed):
        exec_values, exec_errors = _build_execution_values()
        if exec_errors:
            st.error("The execution settings do not pass validation:\n- "
                     + "\n- ".join(exec_errors))
        else:
            def _apply_exec(doc, _values=exec_values):
                _scope_set_execution(doc, _values)
            _save_configuration(
                _apply_exec,
                "Execution settings saved - the next run uses them (nothing "
                "was executed).")

    # ---- Manage Data Sources ------------------------------------------------ #
    st.divider()
    section_label(f"MANAGE DATA SOURCES - FLOW '{selected_flow}'"
                  if selected_flow else "MANAGE DATA SOURCES")
    st.caption("Removing a source only removes its configuration entry - "
               "files, database tables and records are NEVER touched. Adding "
               "or editing a source never extracts, profiles or loads data.")

    configured_sources = _scope_sources(document)
    for source in configured_sources:
        name = str(source.get("name", "(unnamed)"))
        type_name = str(source.get("type", "?"))
        display = SOURCE_LABELS.get(type_name, type_name)
        with st.expander(f"{name} — {display}"):
            detail_rows = _mask_source_config(source)
            if detail_rows:
                st.markdown("\n".join(
                    f"- **{key}:** `{value}`"
                    for key, value in detail_rows.items()))
            if st.button("Test availability", key=f"{key_prefix}src_test_{name}",
                         help="Read-only check; no data is read or modified."):
                _test_source_availability(source)

            # ---- Incremental extraction (Phase 3.4) ---------------------- #
            # Only for connectors that DECLARE watermark support; the
            # current watermark is read from the state file (read-only).
            source_connector_class = SOURCE_CONNECTORS.get(type_name)
            if source_connector_class is not None and \
                    source_connector_class.supports_incremental:
                existing_incremental = source.get("incremental") \
                    if isinstance(source.get("incremental"), dict) else {}
                with st.expander("Incremental extraction (watermark)",
                                 expanded=bool(existing_incremental)):
                    last_entry = None
                    try:
                        state_path = _resolved_state_path(
                            _scope_get_execution(document))
                        if state_path:
                            store = WatermarkStore(state_path)
                            last_entry = store.read_entry(
                                etl.flow_state_key(view["name"],
                                                   selected_flow), name)
                    except Exception:            # never break the page
                        last_entry = None
                    if last_entry:
                        st.markdown(
                            f"**Last successful watermark:** "
                            f"`{_format_scalar(last_entry.get('last_watermark'))}` "
                            f"(updated at {last_entry.get('updated_at', '?')})")
                    else:
                        st.caption("No watermark saved yet - the first "
                                   "incremental run starts from the initial "
                                   "value below (or extracts everything).")
                    inc_enabled = st.checkbox(
                        "Enable incremental extraction",
                        value=bool(existing_incremental.get("enabled", False)),
                        key=f"{key_prefix}inc_enabled_{name}")
                    inc_column = st.text_input(
                        "Watermark column",
                        value=str(existing_incremental.get("watermark_column",
                                                           "")),
                        key=f"{key_prefix}inc_column_{name}",
                        help="The source column that identifies the position "
                             "of a record (a unique, monotonically increasing "
                             "id or a timestamp).")
                    inc_initial = st.text_input(
                        "Initial watermark value (optional)",
                        value="" if existing_incremental.get("initial_value")
                        is None
                        else str(existing_incremental.get("initial_value")),
                        key=f"{key_prefix}inc_initial_{name}",
                        help="Starting position of the FIRST run (e.g. 0). "
                             "Leave empty to extract everything on the first "
                             "run. In query mode the query must contain the "
                             "named parameter :watermark.")
                    if st.button("Save incremental settings",
                                 key=f"{key_prefix}inc_save_{name}"):
                        if inc_enabled and not inc_column.strip():
                            st.error("A watermark column is required when "
                                     "incremental extraction is enabled.")
                        else:
                            incremental_values: dict[str, Any] = {
                                "enabled": inc_enabled}
                            if inc_column.strip():
                                incremental_values["watermark_column"] = \
                                    inc_column.strip()
                            initial_text = str(inc_initial or "").strip()
                            if initial_text:
                                initial_value: Any = initial_text
                                try:
                                    initial_value = int(initial_text)
                                except ValueError:
                                    try:
                                        initial_value = float(initial_text)
                                    except ValueError:
                                        pass
                                incremental_values["initial_value"] = \
                                    initial_value
                            if not inc_enabled and not incremental_values:
                                incremental_values = None

                            def _apply_inc(doc, _name=name, _inc=incremental_values):
                                _scope_update_incremental(doc, _name, _inc)
                            _save_configuration(
                                _apply_inc,
                                f"Incremental settings of source '{name}' "
                                f"saved (nothing was extracted).")
                    st.caption("The watermark is updated only AFTER the "
                               "destination load committed successfully. "
                               "Scalar watermarks are not change-data-capture: "
                               "late-arriving records older than the "
                               "watermark are never picked up.")

            # Edit: the connector's declared fields, prefilled.
            edit_connector_class = SOURCE_CONNECTORS.get(type_name)
            if edit_connector_class is not None:
                edit_connector = registry.get_source_connector(type_name)
                edit_values = _render_connector_fields(
                    edit_connector.form_fields(),
                    form_initial_values(edit_connector, source),
                    f"{key_prefix}src_edit_{name}_",
                    supported_modes=())
                edited, edit_errors = build_source_from_form(
                    edit_connector, edit_values, name_value=name,
                    current_source=source)
                if edit_errors:
                    st.error("The edited source does not pass the connector "
                             "validation:\n- " + "\n- ".join(edit_errors))
                edit_confirmed = st.checkbox(
                    "I confirm saving the edited source",
                    key=f"{key_prefix}{SRC_SAVE_CONFIRM_PREFIX}{name}")
                if st.button("Save changes to this source",
                             key=f"{key_prefix}src_save_{name}",
                             disabled=(edited is None or not edit_confirmed)):
                    def _apply_edit(doc, _name=name, _source=edited):
                        _scope_update_source(doc, _name, _source)
                    _save_configuration(
                        _apply_edit, f"Source '{name}' updated.")
            else:
                st.info(f"No form is declared for source type '{type_name}' "
                        f"- edit it directly in config.yaml.")

            remove_confirmed = st.checkbox(
                f"I confirm removing the ENTRY of '{name}' (no file, table "
                f"or record is deleted)",
                key=f"{key_prefix}{SRC_REMOVE_CONFIRM_PREFIX}{name}")
            if st.button("Remove this source", key=f"{key_prefix}src_remove_{name}",
                         disabled=not remove_confirmed):
                def _apply_remove(doc, _name=name):
                    _scope_remove_source(doc, _name)
                _save_configuration(
                    _apply_remove, f"Source '{name}' removed from the "
                                   f"configuration.")

    with st.expander("Add a new source"):
        add_type = st.selectbox(
            "Source type", sorted(SOURCE_CONNECTORS),
            format_func=lambda value: SOURCE_LABELS.get(value, value),
            key=f"{key_prefix}src_add_type",
            help="Discovered from the source connector registry.")
        add_connector_class = registry.get_source_connector(add_type)
        add_name = st.text_input(
            "Source name", value="", key=f"{key_prefix}src_new_name",
            help="Unique name of the source inside the pipeline (shown on "
                 "every page and in the reports).")
        add_values = _render_connector_fields(
            add_connector_class.form_fields(),
            form_initial_values(add_connector_class, None),
            f"{key_prefix}{SRC_NEW_FORM_PREFIX}", supported_modes=())
        new_source, add_errors = build_source_from_form(
            add_connector_class, add_values, name_value=add_name)
        if add_errors:
            st.error("The new source does not pass the connector "
                     "validation:\n- " + "\n- ".join(add_errors))
        elif new_source is not None:
            st.markdown("**New source entry (preview):**")
            st.code(config_service.dump_document(new_source).rstrip(),
                    language="yaml")
        add_confirmed = st.checkbox(
            "I confirm appending this source to config.yaml",
            key=f"{key_prefix}src_add_confirmed")
        if st.button("Add source", key=f"{key_prefix}src_add_button",
                     disabled=(new_source is None or not add_confirmed)):
            def _apply_add(doc, _source=new_source):
                _scope_add_source(doc, _source)
            _save_configuration(
                _apply_add, "Source added - it is now part of config.yaml "
                            "(nothing was extracted or loaded).")

    if selected_flow:
        # ---- Transformations of the selected flow (Phase D) ---------------- #
        st.divider()
        section_label(f"TRANSFORMATIONS - FLOW '{selected_flow}'")
        st.caption("The steps below belong to THIS flow only - the other "
                   "flows' transformations are never shown or changed here. "
                   "Saving validates the whole configuration and never "
                   "executes anything.")
        render_flow_transforms_editor(document, selected_flow)

        # ---- Quality rules: explicitly PROJECT-level (Phase D) ------------- #
        st.divider()
        section_label("QUALITY RULES (PROJECT-LEVEL)")
        st.caption("The deterministic quality rules are PROJECT-level "
                   "configuration (the configuration model keeps them "
                   "shared): they apply to EVERY flow's data - the selected "
                   "flow's sources and transformed result included. Edit "
                   "them on the Data Quality page (AI Data Quality "
                   "Assistant) or directly in config.yaml; the precedence "
                   "is always: flow data in, project rules judge. Saving "
                   "never runs the pipeline.")
