"""AI Schema Mapping page: AI-assisted source column -> destination
column mapping with deterministic validation, approval and save
through the configuration service. AI is optional and off by default.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)

from ui.components.widgets import (  # noqa: F401
    config_read_error,
    page_header,
    section_label,
    status_chip,
)

from ui.services.display import (  # noqa: F401
    DESTINATION_LABELS,
    configured_flow_names,
    describe_flow,
    describe_target_summary,
    format_column_mapping,
    is_multi_flow,
    sanitize_error,
)

from ui.state import (  # noqa: F401
    get_mapping_state,
)

import ui.pages.ai_settings as _ai_settings_svc  # noqa: F401
import ui.state as _ui_state  # noqa: F401

# Selection keys of the source dataset (the same vocabulary the Data
# Quality page uses, extended by a stage key the mapping engine needs).
ASM_TRANSFORMED = "transformed"

ASM_COMBINED = "combined"

# The mapping submodules are imported once here (they only pull the AI
# layer, which imports no SDK at module level - see ai/providers/__init__).
from ai.mapping import source as source_module  # noqa: E402

from ai.mapping import destination as destination_module  # noqa: E402

from ai.mapping import request as request_module  # noqa: E402

from ai.mapping.validation import validate_final_mapping  # noqa: E402

def _asm_dataset_options(view: dict) -> list[tuple[str, str]]:
    """Selectable datasets: transformed output, combined raw, each source.

    Returns ``(key, label)`` tuples; the key is the stage selector of
    :mod:`ai.mapping.source` (``transformed`` / ``combined``) or
    ``source:<name>``.
    """
    options = [(ASM_TRANSFORMED, "Transformed pipeline output (what the "
                                "destinations receive)")]
    options.append((ASM_COMBINED, "Combined raw data (before "
                                  "transformations)"))
    options += [(f"source:{source['name']}", f"Source: {source['name']}")
                for source in view["sources"]]
    return options

def _asm_profile_for(state: dict, key: str) -> dict | None:
    """The profile of the selected dataset from the loaded report."""
    report = state.get("report")
    if not report:
        return None
    if key == ASM_TRANSFORMED:
        return source_module.profile_for_stage(report, ASM_TRANSFORMED)
    if key == ASM_COMBINED:
        return source_module.profile_for_stage(report, ASM_COMBINED)
    return source_module.profile_for_source(report,
                                            key.split("source:", 1)[-1])

def _asm_load_source_dataset(key: str, flow: str | None = None) -> None:
    """Run the existing profiling engine for the selected scope (read-only).

    Reuses ``etl.profile_pipeline`` exactly like the Data Quality page -
    there is no second extraction or profiling implementation. Nothing is
    written anywhere (``write_files=False``) and no ETL is executed.
    Phase D: ``flow`` scopes the profiling to ONE flow - the schemas and
    profiles of other flows never enter the mapping request.
    """
    state = get_mapping_state(flow)
    state["report_error"] = None
    try:
        source_name = None
        if key.startswith("source:"):
            source_name = key.split("source:", 1)[1]
        with st.spinner("Extracting and profiling (read-only, no ETL "
                        "run)..."):
            report = etl.profile_pipeline(_ui_state.active_config_path(),
                                          source_name=source_name,
                                          write_files=False, flow=flow)
        state["report"] = report
        state["report_selection"] = key
    except etl.ETLError as exc:
        state["report"] = None
        state["report_error"] = sanitize_error(str(exc))
    except Exception as exc:  # keep the interface alive
        state["report"] = None
        state["report_error"] = sanitize_error(
            f"Unexpected profiling error ({type(exc).__name__}): {exc}")

def _asm_destination_key(target: dict) -> str:
    """Stable selection key of one configured destination."""
    return str(target.get("name", "")) or \
        f"type:{target.get('type')}"

def _asm_inspect_destination(target: dict) -> None:
    """Read-only destination schema through the destination connector."""
    state = get_mapping_state()
    state["dest_error"] = None
    schema = destination_module.extract_destination_schema(
        target, base_dir=_ui_state.active_config_path().parent, expand=etl._expand_env)
    state["dest_schema"] = schema
    state["dest_key"] = _asm_destination_key(target)
    if not schema.get("available"):
        state["dest_error"] = schema.get("error")

def _asm_existing_mapping(target: dict) -> dict:
    """The configured ``column_mapping`` of one destination (raw values)."""
    mapping = target.get("column_mapping")
    if not isinstance(mapping, dict):
        return {}
    return {str(source): str(dest) for source, dest in mapping.items()}

def _asm_build_payload(profile: dict, dataset_label: str,
                       destination_schema: dict, existing_mapping: dict,
                       include_samples: bool) -> dict | None:
    """The exact payload the mapping request will send (metadata by default).

    Sample values are OPT-IN (the interface asks for an explicit
    confirmation); they are the profiler's truncated top values, redacted
    by :mod:`ai.mapping.request`. Returns ``None`` when the source side
    has no columns.
    """
    source_schema = source_module.build_source_schema(profile, dataset_label)
    if not source_schema:
        return None
    columns = [column["name"] for column in source_schema["columns"]]
    samples = request_module.build_samples(profile, columns,
                                           enabled=include_samples)
    return request_module.build_payload(source_schema, destination_schema,
                                        existing_mapping=existing_mapping,
                                        samples=samples)

def _asm_source_dtypes(profile: dict | None) -> dict[str, str]:
    """The pandas dtype per source column (from the profiling report)."""
    if not profile:
        return {}
    return {str(name): str(column.get("dtype", ""))
            for name, column in (profile.get("columns") or {}).items()}

def _asm_status_label(entry: dict) -> str:
    """The display status of one mapping row (deterministic verdict first)."""
    decision = entry.get("decision")
    if decision == "approved":
        return "Approved"
    if decision == "rejected":
        return "Rejected"
    if entry.get("status") == "incompatible":
        return "Incompatible"
    if entry.get("status") == "conflict":
        return "Ambiguous"
    return "Suggested"

def _asm_status_kind(label: str) -> str:
    return {"Approved": "success", "Rejected": "failed",
            "Incompatible": "failed", "Ambiguous": "partial_failure"}.get(
        label, "running")

def render_ai_schema_mapping_page() -> None:
    """Phase 4.1: AI-assisted source column -> destination column mapping.

    The page ONLY proposes: every suggestion is displayed with its
    deterministic compatibility verdict and must be approved (or manually
    corrected) before it can be saved through the shared configuration
    service - saving changes the configuration, never the data, and never
    executes the ETL. With AI disabled the page explains what is
    unavailable and the rest of SmartETL (including manual column mappings)
    keeps working unchanged.
    """
    page_header(
        "AI Schema Mapping",
        "Proposes source column -> destination column mappings from the "
        "real schemas and profiling statistics. Suggestions must be "
        "approved and are validated locally; saving only updates the "
        "column mapping in config.yaml (with backup, atomic write) and "
        "never runs the pipeline.")

    try:
        document = config_service.load_document(_ui_state.active_config_path())
        raw_config = etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        config_read_error(exc, "before mapping")
        st.stop()

    # Phase D (strict flow isolation): the assistant works on ONE selected
    # flow - its source schemas/profiles and its OWN destinations. Schemas,
    # profiles or samples of other flows never enter the request.
    if is_multi_flow(raw_config):
        asm_flow = st.selectbox(
            "Flow to map", configured_flow_names(raw_config),
            key="asm_flow_selection",
            help="Only THIS flow's source schemas/profiles and its own "
                 "destinations are used. The AI Settings (provider, model, "
                 "key) stay global.")
        st.caption(f"Analyzing flow **{asm_flow}**: the request will contain "
                   f"only this flow's source metadata and its destinations.")
    else:
        asm_flow = None

    state = get_mapping_state(asm_flow)

    # ---- AI availability (global switch first) ------------------------------ #
    from ai.mapping.service import SchemaMappingService
    from ai.providers import PROVIDER_REGISTRY

    service = _ai_settings_svc._ai_service(document)
    if not service.enabled:
        st.warning(
            "AI is DISABLED - mapping generation is unavailable. No AI "
            "request is sent and nothing else on this page touches your "
            "data. The rest of SmartETL keeps working: manual column "
            "mappings in the Flow Editor remain fully "
            "functional.")
        st.caption("Enable AI in the AI Settings page to use the mapping "
                   "assistant. A disabled assistant never changes any "
                   "configuration.")
        return

    targets = (config_service.flow_targets(document, asm_flow)
               if asm_flow else config_service.get_targets(document))
    if not targets:
        st.error("No destination is configured - configure one in the "
                 "Flow Editor first.")
        return

    # ---- 1. Source dataset ---------------------------------------------------- #
    section_label("SOURCE DATASET")
    options = _asm_dataset_options(describe_flow(raw_config, asm_flow))
    selection_index = st.selectbox(
        "Dataset that feeds the destinations",
        range(len(options)),
        format_func=lambda index: options[index][1],
        key="asm_dataset_selection")
    dataset_key, _ = options[selection_index]

    load_col, info_col = st.columns([1, 3])
    with load_col:
        if st.button("Load source schema", key="asm_load_source",
                     type="primary"):
            _asm_load_source_dataset(dataset_key, flow=asm_flow)
    with info_col:
        st.caption("Runs the existing profiling engine (read-only "
                   "extraction, no ETL execution). Column names, types and "
                   "aggregate statistics are used to build the AI request.")

    if state.get("report_error"):
        st.error(f"Profiling failed: {sanitize_error(state['report_error'])}")

    profile = _asm_profile_for(state, dataset_key) \
        if state.get("report_selection") == dataset_key else None
    if state.get("report") and profile is None \
            and state.get("report_selection") == dataset_key:
        transform_error = (state["report"].get("error") or {}).get("message")
        if dataset_key == ASM_TRANSFORMED and transform_error:
            st.warning("The transformed stage failed during profiling: "
                       f"{sanitize_error(transform_error)}")
        else:
            st.warning("This dataset has no profile in the loaded report - "
                       "load it again after selecting it.")
    if profile:
        rows = []
        for column in (profile.get("columns") or {}).values():
            rows.append({
                "Column": column["name"], "pandas dtype": column["dtype"],
                "Kind": column.get("kind", "?"),
                "Missing %": column.get("missing_pct"),
                "Unique": column.get("unique")})
        st.dataframe(pd.DataFrame(rows), use_container_width=True,
                     hide_index=True, height=240)
    st.divider()

    # ---- 2. Destination -------------------------------------------------------- #
    section_label("DESTINATION")
    target_labels = []
    for target in targets:
        name = str(target.get("name", "")) or "(unnamed)"
        target_labels.append(f"{name} - "
                             f"{DESTINATION_LABELS.get(str(target.get('type')), target.get('type'))}"
                             f" - {describe_target_summary(target)}")
    dest_index = st.selectbox("Destination to map onto", range(len(targets)),
                              format_func=lambda index: target_labels[index],
                              key="asm_destination_selection")
    target = targets[dest_index]
    existing_mapping = _asm_existing_mapping(target)
    dest_key = _asm_destination_key(target)
    if state.get("dest_key") != dest_key:
        # A different destination was selected: the old schema and every
        # derived result (proposal, decisions) no longer apply.
        state.update({"dest_key": None, "dest_schema": None,
                      "dest_error": None, "payload": None,
                      "proposal_meta": None, "validation": None,
                      "decisions": {}, "generation_error": None,
                      "save_message": None, "final_validation": None})

    inspect_col, existing_col = st.columns([1, 3])
    with inspect_col:
        if st.button("Inspect destination schema", key="asm_inspect_dest",
                     type="primary"):
            _asm_inspect_destination(target)
    with existing_col:
        if existing_mapping:
            st.caption("Existing column mapping of this destination: "
                       + format_column_mapping(existing_mapping))
        else:
            st.caption("No column mapping is configured for this "
                       "destination yet.")

    dest_schema = state.get("dest_schema") \
        if state.get("dest_key") == dest_key else None
    if state.get("dest_key") == dest_key and state.get("dest_error"):
        st.warning("A reliable mapping cannot be generated from an "
                   "unavailable schema: "
                   f"{sanitize_error(state['dest_error'])}")
        st.caption("Create the destination (run the pipeline once so the "
                   "table or file exists) or fix the connection, then "
                   "inspect it again. Columns are never invented.")
    if dest_schema and dest_schema.get("available"):
        column_rows = [{"Destination column": column["name"],
                        "Type": column["type"],
                        "Nullable": column.get("nullable")}
                       for column in dest_schema.get("columns", [])]
        st.dataframe(pd.DataFrame(column_rows), use_container_width=True,
                     hide_index=True, height=240)
        if dest_schema.get("primary_key"):
            st.caption("Primary key: "
                       + ", ".join(dest_schema["primary_key"]))
        identity = destination_module.destination_label(dest_schema)
        st.caption(f"Inspected destination: {identity} (read-only "
                   f"inspection through its connector; no credential is "
                   f"displayed).")
    st.divider()

    # ---- 3. Provider ------------------------------------------------------------- #
    section_label("AI PROVIDER")
    eligible = [name for name in PROVIDER_REGISTRY
                if service.provider_status(name)["eligible_as_default"]]
    if not eligible:
        st.warning("No provider is eligible: enable one in the AI Settings "
                   "page, set a model ID and add an API key.")
        return
    provider = st.selectbox(
        "Provider for this mapping request", eligible,
        index=0 if eligible else None,
        format_func=lambda value: PROVIDER_REGISTRY[value].display_name,
        key="asm_provider")
    provider_settings = service.provider_settings(provider)
    st.caption(f"Model: {provider_settings.get('model')} (configured in AI "
               f"Settings; the request is tracked in the AI usage log as "
               f"task 'schema_mapping'). The answer is always validated "
               f"locally against the mapping schema.")
    st.divider()

    # ---- 4. Payload review ---------------------------------------------------------- #
    section_label("INFORMATION SENT TO THE PROVIDER")
    if not profile:
        st.caption("Load a source schema first - nothing is sent until the "
                   "request is built and reviewed.")
    elif not (dest_schema and dest_schema.get("available")):
        st.caption("Inspect an available destination first - nothing is "
                   "sent until the request is built and reviewed.")
    else:
        include_samples = st.toggle(
            "Include representative sample values",
            value=bool(st.session_state.get("asm_include_samples", False)),
            key="asm_include_samples",
            help="Adds a few of the profiler's most frequent values per "
                 "column (aggregate top values, truncated and redacted). "
                 "Off by default: schema and statistics are enough in most "
                 "cases.")
        confirmed = True
        if include_samples:
            st.caption("A basic redaction pass masks emails (local part), "
                       "URL/DSN-like values, long digit runs and values of "
                       "columns whose name suggests sensitive content "
                       "(password, token, ...). It is a safety net, not a "
                       "guarantee - review the preview below before "
                       "confirming.")
            confirmed = st.checkbox(
                "I confirm sending these redacted sample values to the "
                "selected provider", key="asm_samples_confirm")
        payload = _asm_build_payload(profile, options[selection_index][1],
                                     dest_schema, existing_mapping,
                                     include_samples and confirmed)
        if payload is None:
            st.warning("The selected dataset has no columns to map.")
        else:
            state["payload"] = payload
            with st.expander("Review the exact payload (opens as JSON)",
                             expanded=False):
                st.json(payload)
            st.caption("Never sent: database passwords, DSNs, API keys, "
                       "environment variables, full datasets. The payload "
                       "contains schema and profiling metadata only "
                       "(sample values only when confirmed above).")

            # ---- 5. Generate ---------------------------------------------------- #
            section_label("GENERATE MAPPING")
            if st.button("Generate mapping with AI", key="asm_generate",
                         type="primary"):
                assistant = SchemaMappingService(service)
                with st.spinner("Sending the mapping request..."):
                    result = assistant.generate(
                        payload, provider=provider, timeout=120.0)
                if not result.ok:
                    state["generation_error"] = (
                        f"{result.error}"
                        + (f" [category: {result.error_category}]"
                           if result.error_category else ""))
                    state.update({"proposal_meta": None, "validation": None,
                                  "decisions": {}})
                else:
                    state["generation_error"] = None
                    state["proposal_meta"] = result.response_meta
                    proposal_validation = assistant.validate(
                        result.proposal,
                        [column["name"]
                         for column in payload["source"]["columns"]],
                        dest_schema,
                        existing_mapping=existing_mapping,
                        source_dtypes=_asm_source_dtypes(profile))
                    state["validation"] = proposal_validation
                    state["decisions"] = {
                        entry.source_column: {"destination":
                                              entry.destination_column,
                                              "decision": None}
                        for entry in proposal_validation.mappings}
                    state["final_validation"] = None
                    state["save_message"] = None
                st.rerun()

            if state.get("generation_error"):
                st.error("The mapping request failed: "
                         f"{sanitize_error(state['generation_error'])} "
                         "No provider fallback, no retry - fix the AI "
                         "settings or try again.")

    # ---- 6. Suggestions and approval -------------------------------------------- #
    validation = state.get("validation")
    if validation is not None:
        st.divider()
        section_label("AI SUGGESTIONS - REVIEW, CORRECT, APPROVE")
        meta = state.get("proposal_meta") or {}
        st.caption(f"Proposed by {meta.get('provider')} "
                   f"({meta.get('model')}) in "
                   f"{meta.get('duration_ms')} ms"
                   + (f", {meta.get('total_tokens')} tokens"
                      if meta.get("total_tokens") else "")
                   + ". Confidence is a MODEL-REPORTED estimate, not a "
                     "calibrated probability; the 'Compatibility' column "
                     "is the deterministic check.")

        errors = validation.errors()
        if errors:
            for issue in errors:
                st.error(f"Rejected by the deterministic validation - "
                         f"{issue.message}")
            st.caption("Fix the rows below (or reject them) and validate "
                       "the final mapping again.")
        for issue in validation.warnings():
            st.warning(issue.message)

        decisions = state.setdefault("decisions", {})
        destination_names = [column["name"]
                             for column in dest_schema.get("columns", [])]

        # A destination suggested by several source rows is AMBIGUOUS until
        # the user keeps at most one (deterministic rule, not the model's).
        suggested_counts: dict[str, int] = {}
        for entry in validation.mappings:
            suggested_counts[entry.destination_column] = \
                suggested_counts.get(entry.destination_column, 0) + 1

        summary_rows = []
        for entry in validation.mappings:
            decision_entry = decisions.setdefault(
                entry.source_column,
                {"destination": entry.destination_column,
                 "decision": None})
            chosen = decision_entry.get("destination")
            summary_rows.append({
                "Source": entry.source_column,
                "Suggested": entry.destination_column,
                "Your choice": chosen or "(none)",
                "Compatibility": entry.status,
                "Confidence (model)": round(entry.confidence, 2),
                "Status": _asm_status_label({**decision_entry,
                                             "status":
                                             "conflict" if
                                             suggested_counts.get(
                                                 entry.destination_column, 0) > 1
                                             else entry.status}),
                "Explanation": entry.rationale})
        if summary_rows:
            st.dataframe(pd.DataFrame(summary_rows), use_container_width=True,
                         hide_index=True, height=260)

        with st.expander("Review and correct each suggestion", expanded=True):
            for entry in validation.mappings:
                decision_entry = decisions.get(entry.source_column, {})
                current = decision_entry.get("destination") \
                    or entry.destination_column
                choices = ["(none)"] + [name for name in destination_names
                                        if name != "(none)"]
                label_status = _asm_status_label(
                    {**decision_entry,
                     "status": "conflict" if
                     suggested_counts.get(entry.destination_column, 0) > 1
                     else entry.status})
                st.markdown(f"**{entry.source_column}** "
                            f"{status_chip(_asm_status_kind(label_status))} "
                            f"{label_status} - suggested: "
                            f"`{entry.destination_column}` "
                            f"(confidence {entry.confidence:.2f}, "
                            f"{entry.model_status})")
                if entry.rationale:
                    st.caption(entry.rationale)
                col_choice, col_decision = st.columns([2, 1])
                with col_choice:
                    chosen = st.selectbox(
                        "Destination column", choices,
                        index=choices.index(current)
                        if current in choices else 0,
                        key=f"asm_choice_{entry.source_column}")
                with col_decision:
                    approval = st.radio(
                        "Approval", ["Suggested", "Approved", "Rejected"],
                        index={"Approved": 1, "Rejected": 2}.get(
                            decision_entry.get("decision"), 0),
                        key=f"asm_approval_{entry.source_column}",
                        horizontal=True)
                decision_entry["destination"] = None \
                    if chosen == "(none)" else chosen
                decision_entry["decision"] = {"Suggested": None,
                                              "Approved": "approved",
                                              "Rejected": "rejected"
                                              }[approval]

        if st.button("Validate the final mapping", key="asm_validate_final"):
            final = SchemaMappingService.final_mapping(validation, decisions)
            state["final_validation"] = validate_final_mapping(
                final,
                [column["name"]
                 for column in (state.get("payload") or {})
                 .get("source", {}).get("columns", [])]
                or list(decisions),
                dest_schema,
                existing_mapping=existing_mapping,
                source_dtypes=_asm_source_dtypes(profile))

        final_validation = state.get("final_validation")
        if final_validation is not None:
            if final_validation.valid:
                st.success("The final mapping passed the deterministic "
                           "validation.")
            else:
                for issue in final_validation.errors():
                    st.error(f"{issue.message}")
            for issue in final_validation.warnings():
                st.warning(issue.message)

        # ---- 7. Preview and save ----------------------------------------------- #
        section_label("PROPOSED CONFIGURATION")
        final_mapping = SchemaMappingService.final_mapping(validation,
                                                           decisions)
        if final_mapping:
            preview_rows = [{"Source": source_value,
                             "Destination": destination_value}
                            for source_value, destination_value
                            in final_mapping.items()]
            st.dataframe(pd.DataFrame(preview_rows),
                         use_container_width=True, hide_index=True)
        else:
            st.caption("No approved mapping yet - approve at least one "
                       "suggestion above.")
        changed = []
        for source_value, destination_value in final_mapping.items():
            if existing_mapping.get(source_value) != destination_value:
                changed.append(f"{source_value}: "
                               f"{existing_mapping.get(source_value, '(new)')}"
                               f" -> {destination_value}")
        for source_value, destination_value in existing_mapping.items():
            if source_value not in final_mapping:
                changed.append(f"{source_value}: {destination_value} -> "
                               f"(removed)")
        if changed:
            st.caption("Changes to the existing mapping: " + "; ".join(changed))
        else:
            st.caption("The approved mapping equals the existing one - "
                       "saving changes nothing.")

        can_save = bool(final_mapping) and (
            final_validation is not None and final_validation.valid)
        if not can_save:
            st.caption("Saving is possible after the final mapping passed "
                       "the deterministic validation (button above).")
        confirm = st.checkbox("I approve saving this mapping to config.yaml "
                              "(the pipeline is NOT executed)",
                              key="asm_save_confirm")
        if st.button("Save approved mapping", key="asm_save",
                     type="primary",
                     disabled=not (can_save and confirm)):
            def _apply_mapping(mutated_document) -> None:
                if asm_flow:
                    config_service.set_flow_target_column_mapping(
                        mutated_document, asm_flow,
                        str(target.get("name", "")), final_mapping)
                else:
                    config_service.set_target_column_mapping(
                        mutated_document, str(target.get("name", "")),
                        final_mapping)

            try:
                fresh = config_service.load_document(_ui_state.active_config_path())
                _apply_mapping(fresh)
                result = config_service.save_config(fresh, _ui_state.active_config_path())
            except etl.ConfigError as exc:
                st.error(sanitize_error(str(exc)))
            except OSError as exc:
                st.error(f"The configuration file could not be written: "
                         f"{exc}")
            else:
                backup = result.get("backup")
                state["save_message"] = (
                    "The approved mapping was saved to "
                    f"{_ui_state.active_config_path().name} for destination "
                    f"'{target.get('name') or target.get('type')}'. "
                    + (f"A backup of the previous configuration is at "
                       f"`{backup}`." if backup else "")
                    + " The pipeline was NOT executed - run it from the "
                      "Pipeline Overview page when ready.")
                st.rerun()
        if state.get("save_message"):
            st.success(state["save_message"])
        st.caption("Only this destination's column_mapping changes: "
                   "sources, transforms, quality rules, other destinations "
                   "and the AI settings are preserved, and the save is "
                   "atomic with a timestamped backup. Existing manual "
                   "mappings stay functional for every pipeline run.")
