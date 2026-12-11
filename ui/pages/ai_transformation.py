"""AI Transformation Assistant page: registry-grounded transformation
recommendations with deterministic validation, a dry-run preview and
explicit approval before any configuration change.
"""

from __future__ import annotations

import json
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

from ui.pages.ai_mapping import (  # noqa: F401
    _asm_destination_key,
    _asm_existing_mapping,
    _asm_inspect_destination,
    source_module,
)

from ui.services.display import (  # noqa: F401
    DESTINATION_LABELS,
    configured_flow_names,
    describe_flow,
    describe_target_summary,
    format_column_mapping,
    is_multi_flow,
    sanitize_error,
    transform_display,
)

from ui.state import (  # noqa: F401
    get_transformation_state,
)

import ui.pages.ai_settings as _ai_settings_svc  # noqa: F401
import ui.state as _ui_state  # noqa: F401

# The transformation submodules are imported once here (they pull only the
# AI layer; the engine is imported lazily inside their functions - see
# ai/transformation/registry and ai/transformation/preview).
from ai.transformation import preview as transform_preview  # noqa: E402

from ai.transformation import registry as transform_registry  # noqa: E402

from ai.transformation import request as transform_request  # noqa: E402

from ai.transformation import validation as transform_validation  # noqa: E402

from ai.transformation.service import (TransformationAssistantService,  # noqa: E402,E501
                                       TransformationResult)  # noqa: E402

def _ata_dataset_options(view: dict) -> list[tuple[str, str]]:
    """Selectable datasets: the combined raw data and each source.

    Transformation recommendations run on the RAW data (the pipeline
    transforms it) - exactly the "source or combined dataset" scope.
    """
    options = [("combined", "Combined raw data (before transformations)")]
    options += [(f"source:{source['name']}", f"Source: {source['name']}")
                for source in view["sources"]]
    return options

def _ata_profile_for(state: dict, key: str) -> dict | None:
    """The profile of the selected dataset from the loaded report."""
    report = state.get("report")
    if not report:
        return None
    if key == "combined":
        return source_module.profile_for_stage(report, "combined")
    return source_module.profile_for_source(report,
                                            key.split("source:", 1)[-1])

def _ata_load_source_dataset(key: str, flow: str | None = None) -> None:
    """Run the existing profiling engine for the selected scope (read-only).

    Reuses ``etl.profile_pipeline`` exactly like the Data Quality and
    Schema Mapping pages - there is no second extraction or profiling
    implementation. Nothing is written anywhere and no ETL is executed.
    """
    state = get_transformation_state(flow)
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

def _ata_status_label(entry, flow: str | None = None) -> str:
    """The display status of one recommendation card (deterministic first)."""
    decision = state_decision(entry, flow=flow)
    if decision.get("decision") == "approved":
        return "Approved"
    if decision.get("decision") == "rejected":
        return "Rejected"
    if not entry.valid:
        return "Invalid"
    if entry.already_configured:
        return "Already configured"
    return "Suggested"

def state_decision(entry, flow: str | None = None) -> dict:
    """The session review decision of one recommendation (auto-created)."""
    state = get_transformation_state(flow)
    return state.setdefault("decisions", {}).setdefault(
        entry.index,
        {"decision": None, "parameters": None, "replace_index": None})

def _ata_status_kind(label: str) -> str:
    return {"Approved": "success", "Rejected": "failed",
            "Invalid": "failed"}.get(label, "partial_failure"
                                     if label == "Already configured"
                                     else "running")

def _ata_step_label(step: dict, index: int, marker: str = "") -> str:
    """One readable line for an ordered step of the proposed list."""
    display = transform_display(step)
    detail = f" - {display['detail']}" if display.get("detail") else ""
    return (f"{index}. {marker}{display['title']} "
            f"(`{step.get('step')}`){detail}")

def render_ai_transformation_page() -> None:
    """Phase 4.2: AI-assisted transformation recommendations.

    The page ONLY proposes transformations from the REAL registry,
    justified by the actual profiling statistics and quality findings.
    Every suggestion is displayed with its deterministic validation
    verdict, must be approved (or corrected or rejected) individually,
    can be previewed with a DRY RUN (safe copy, engine functions only,
    nothing written anywhere) and reaches config.yaml only through an
    explicit save with backup and atomic write. With AI disabled the
    page explains what is unavailable; the rest of SmartETL - manual
    transformation editing included - keeps working unchanged.
    """
    page_header(
        "AI Transformation Assistant",
        "Recommends transformations from real profiling statistics, "
        "quality findings and destination requirements. Only "
        "transformations of the existing registry can be proposed; "
        "every suggestion is validated locally, previewed as a dry run "
        "on request and saved to config.yaml only after explicit "
        "approval (backup, atomic write, no pipeline execution).")

    try:
        document = config_service.load_document(_ui_state.active_config_path())
        raw_config = etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        config_read_error(exc, "first")
        st.stop()

    # Phase D (strict flow isolation): recommendations are grounded in ONE
    # selected flow - its source/transformed profiles and its current
    # transformation registry/configuration. Other flows' profiles are
    # never read and their configurations never modified.
    if is_multi_flow(raw_config):
        ata_flow = st.selectbox(
            "Flow to improve", configured_flow_names(raw_config),
            key="ata_flow_selection",
            help="Only THIS flow's profiles and transformations are used; "
                 "an approved list is saved to THIS flow only. The AI "
                 "Settings (provider, model, key) stay global.")
        st.caption(f"Analyzing flow **{ata_flow}**: the request will contain "
                   f"only this flow's profiles and its current "
                   f"transformation configuration.")
    else:
        ata_flow = None

    state = get_transformation_state(ata_flow)

    # ---- AI availability (global switch first) ------------------------------ #
    from ai.providers import PROVIDER_REGISTRY

    service = _ai_settings_svc._ai_service(document)
    if not service.enabled:
        st.warning(
            "AI is DISABLED - transformation recommendations are "
            "unavailable. No AI request is sent and nothing else on this "
            "page touches your data. The rest of SmartETL keeps working: "
            "the manual transformation editor in the Flow "
            "Editor remains fully functional.")
        st.caption("Enable AI in the AI Settings page to use the "
                   "transformation assistant. A disabled assistant never "
                   "changes any configuration.")
        return

    existing_transforms = (config_service.get_flow_transforms(document,
                                                              ata_flow)
                           if ata_flow
                           else config_service.get_transforms(document))
    view = describe_flow(raw_config, ata_flow)

    # ---- 0. Existing transformation configuration ---------------------------- #
    section_label("EXISTING TRANSFORMATION CONFIGURATION")
    if existing_transforms:
        with st.expander(f"The pipeline currently applies "
                         f"{len(existing_transforms)} transformation "
                         f"step(s), in order", expanded=False):
            for index, step in enumerate(existing_transforms, start=1):
                st.markdown(_ata_step_label(step, index))
        st.caption("Recommendations respect this configuration: a "
                   "suggestion that only repeats an existing step is "
                   "flagged, and the assistant sees these steps as the "
                   "context the new steps will run in.")
    else:
        st.caption("No transformation is configured yet - the "
                   "recommendations will form the first steps of the "
                   "pipeline.")

    # ---- 0b. Queued steps from the Data Quality page (Phase 4.3) ----------- #
    queued_steps = [dict(step) for step in (state.get("queued_steps") or [])
                    if isinstance(step, dict)]
    if queued_steps:
        section_label("QUEUED STEPS FROM THE DATA QUALITY PAGE")
        st.caption("These steps were approved in the AI Data Quality "
                   "Assistant and are waiting for the EXISTING preview and "
                   "save workflow of this page - they are NOT executed and "
                   "NOT saved automatically. They pass through the same "
                   "dry run, the full-list validation and the explicit "
                   "save as every other recommendation.")
        for index, step in enumerate(queued_steps, start=1):
            st.markdown(_ata_step_label(step, index, "[queued] "))
        include_col, clear_col = st.columns([1, 1])
        with include_col:
            include_queued = st.checkbox(
                "Include the queued steps in the proposal, dry run and "
                "save", value=True, key="ata_include_queued")
        with clear_col:
            if st.button("Discard queued steps", key="ata_clear_queued"):
                state["queued_steps"] = []
                st.rerun()
    else:
        include_queued = False
    queued_included = queued_steps if include_queued else []

    # ---- 1. Source dataset ---------------------------------------------------- #
    section_label("SOURCE DATASET")
    options = _ata_dataset_options(view)
    selection_index = st.selectbox(
        "Dataset the recommendations should analyze",
        range(len(options)),
        format_func=lambda index: options[index][1],
        key="ata_dataset_selection")
    dataset_key, dataset_label = options[selection_index]

    load_col, info_col = st.columns([1, 3])
    with load_col:
        if st.button("Load dataset profile", key="ata_load_source",
                     type="primary"):
            _ata_load_source_dataset(dataset_key, flow=ata_flow)
    with info_col:
        st.caption("Runs the existing profiling engine (read-only "
                   "extraction, no ETL execution). Column names, types, "
                   "aggregate statistics and the deterministic quality "
                   "findings are used to build the AI request.")

    if state.get("report_error"):
        st.error(f"Profiling failed: {sanitize_error(state['report_error'])}")

    profile = _ata_profile_for(state, dataset_key) \
        if state.get("report_selection") == dataset_key else None
    if state.get("report") and profile is None \
            and state.get("report_selection") == dataset_key:
        st.warning("This dataset has no profile in the loaded report - "
                   "load it again after selecting it.")
    source_columns: list[str] = []
    if profile:
        source_columns = transform_request.column_names_of(profile)
        rows = []
        for column in (profile.get("columns") or {}).values():
            rows.append({
                "Column": column["name"], "pandas dtype": column["dtype"],
                "Kind": column.get("kind", "?"),
                "Missing %": column.get("missing_pct"),
                "Unique": column.get("unique")})
        st.dataframe(pd.DataFrame(rows), use_container_width=True,
                     hide_index=True, height=240)
        findings = transform_request.build_quality_findings(profile)
        if findings:
            with st.expander(f"Deterministic quality findings "
                             f"({len(findings)})", expanded=False):
                for finding in findings:
                    where = f" ({finding['column']})" if finding.get(
                        "column") else ""
                    st.markdown(f"- **{finding['category']}**{where}: "
                                f"{finding['detail']}")
        else:
            st.caption("The profiler found no quality issues in this "
                       "dataset.")
    st.divider()

    # ---- 2. Destination (optional) ---------------------------------------------- #
    section_label("DESTINATION (OPTIONAL)")
    targets = (config_service.flow_targets(document, ata_flow)
               if ata_flow else config_service.get_targets(document))
    destination_labels = ["(no destination context - data cleaning only)"]
    for target in targets:
        name = str(target.get("name", "")) or "(unnamed)"
        destination_labels.append(
            f"{name} - "
            f"{DESTINATION_LABELS.get(str(target.get('type')), target.get('type'))}"
            f" - {describe_target_summary(target)}")
    dest_index = st.selectbox(
        "Destination the data must stay compatible with (used for "
        "compatibility findings; the destination itself is never "
        "changed)",
        range(len(destination_labels)),
        format_func=lambda index: destination_labels[index],
        key="ata_destination_selection")
    selected_target = targets[dest_index - 1] if dest_index > 0 else None
    existing_mapping: dict = {}
    if selected_target is not None:
        existing_mapping = _asm_existing_mapping(selected_target)
        dest_key = _asm_destination_key(selected_target)
        if state.get("dest_key") != dest_key:
            state.update({"dest_key": None, "dest_schema": None,
                          "dest_error": None, "payload": None,
                          "proposal_meta": None, "validation": None,
                          "decisions": {}, "generation_error": None,
                          "dry_run": None, "dry_run_error": None,
                          "final_steps": None, "final_errors": None,
                          "save_message": None})
        inspect_col, mapping_col = st.columns([1, 3])
        with inspect_col:
            if st.button("Inspect destination schema",
                         key="ata_inspect_dest", type="primary"):
                _asm_inspect_destination(selected_target)
        with mapping_col:
            if existing_mapping:
                st.caption("Approved column mapping of this destination: "
                           + format_column_mapping(existing_mapping))
            else:
                st.caption("No column mapping is configured for this "
                           "destination.")
        dest_schema = state.get("dest_schema") \
            if state.get("dest_key") == dest_key else None
        if state.get("dest_key") == dest_key and state.get("dest_error"):
            st.warning("The destination schema is not available "
                       f"({sanitize_error(state['dest_error'])}) - "
                       "compatibility findings are limited to the "
                       "configured column mapping. Columns are never "
                       "invented.")
        if dest_schema and dest_schema.get("available"):
            column_rows = [{"Destination column": column["name"],
                            "Type": column["type"],
                            "Nullable": column.get("nullable")}
                           for column in dest_schema.get("columns", [])]
            st.dataframe(pd.DataFrame(column_rows),
                         use_container_width=True, hide_index=True,
                         height=200)
    else:
        state.update({"dest_key": None, "dest_schema": None,
                      "dest_error": None})
        dest_schema = None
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
        "Provider for this recommendation request", eligible,
        index=0 if eligible else None,
        format_func=lambda value: PROVIDER_REGISTRY[value].display_name,
        key="ata_provider")
    provider_settings = service.provider_settings(provider)
    st.caption(f"Model: {provider_settings.get('model')} (configured in AI "
               f"Settings; the request is tracked in the AI usage log as "
               f"task 'transformation_recommendation'). The answer is "
               f"always validated locally against the recommendation "
               f"schema AND the real transformation registry.")
    st.divider()

    # ---- 4. Registry + payload review ----------------------------------------------- #
    section_label("INFORMATION SENT TO THE PROVIDER")
    catalog = transform_registry.transformation_catalog()
    with st.expander(f"Transformation registry the AI may use "
                     f"({len(catalog)} registered transformations, read "
                     f"from the engine)", expanded=False):
        for entry in catalog:
            options_text = (f" - options: {', '.join(entry['options'])}"
                            if entry["options"] else "")
            st.markdown(f"- `{entry['name']}`{options_text} - "
                        f"{entry['description']}")

    if not profile:
        st.caption("Load a dataset profile first - nothing is sent until "
                   "the request is built and reviewed.")
    else:
        include_samples = st.toggle(
            "Include representative sample values",
            value=bool(st.session_state.get("ata_include_samples", False)),
            key="ata_include_samples",
            help="Adds a few of the profiler's most frequent values per "
                 "column (aggregate top values, truncated and redacted). "
                 "Off by default: schema, statistics and quality findings "
                 "are enough in most cases.")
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
                "selected provider", key="ata_samples_confirm")
        source_schema = source_module.build_source_schema(profile,
                                                          dataset_label)
        samples = transform_request.build_samples(
            profile, source_columns, enabled=include_samples and confirmed)
        payload = transform_request.build_payload(
            source_schema,
            transform_request.build_quality_findings(profile),
            catalog,
            existing_transforms=existing_transforms,
            destination_context=transform_request.build_destination_context(
                dest_schema, existing_mapping)
            if selected_target is not None else None,
            samples=samples)
        state["payload"] = payload
        with st.expander("Review the exact payload (opens as JSON)",
                         expanded=False):
            st.json(payload)
        st.caption("Never sent: database passwords, DSNs, API keys, "
                   "environment variables, full datasets. The payload "
                   "contains schema and profiling metadata, the registry "
                   "and the configured transformations only (sample "
                   "values only when confirmed above).")

        # ---- 5. Generate ---------------------------------------------------- #
        section_label("GENERATE RECOMMENDATIONS")
        if st.button("Generate recommendations with AI", key="ata_generate",
                     type="primary"):
            assistant = TransformationAssistantService(service)
            with st.spinner("Sending the recommendation request..."):
                result = assistant.generate(payload, provider=provider,
                                            timeout=120.0)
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
                state["validation"] = assistant.validate(
                    result.proposal, source_columns,
                    existing_transforms=existing_transforms,
                    source_profile=profile,
                    destination_schema=dest_schema
                    if (selected_target is not None
                        and dest_schema and dest_schema.get("available"))
                    else None,
                    approved_mapping=existing_mapping
                    if selected_target is not None else None)
                state["decisions"] = {
                    entry.index: {"decision": None, "parameters": None,
                                  "replace_index": None}
                    for entry in state["validation"].recommendations}
                state["dry_run"] = None
                state["dry_run_error"] = None
                state["final_steps"] = None
                state["final_errors"] = None
                state["save_message"] = None
            st.rerun()

        if state.get("generation_error"):
            st.error("The recommendation request failed: "
                     f"{sanitize_error(state['generation_error'])} "
                     "No provider fallback, no retry - fix the AI "
                     "settings or try again.")

    # ---- 6. Recommendation cards ------------------------------------------------- #
    validation = state.get("validation")
    if validation is not None:
        st.divider()
        section_label("AI RECOMMENDATIONS - REVIEW, CORRECT, APPROVE")
        meta = state.get("proposal_meta") or {}
        st.caption(f"Proposed by {meta.get('provider')} "
                   f"({meta.get('model')}) in "
                   f"{meta.get('duration_ms')} ms"
                   + (f", {meta.get('total_tokens')} tokens"
                      if meta.get("total_tokens") else "")
                   + ". Confidence is a MODEL-REPORTED estimate, not a "
                     "calibrated probability; the validation status "
                     "comes from the deterministic checks against the "
                     "real registry and schemas.")

        for issue in validation.errors():
            st.error(f"Rejected by the deterministic validation - "
                     f"{issue.message}")
        for issue in validation.warnings():
            st.warning(issue.message)

        summary_rows = []
        for entry in validation.recommendations:
            decision = state_decision(entry, flow=ata_flow)
            summary_rows.append({
                "Step": entry.transformation,
                "Column": entry.column or "(dataset)",
                "Confidence (model)": round(entry.confidence, 2),
                "Status": _ata_status_label(entry, flow=ata_flow),
                "Reason": entry.reason})
        if summary_rows:
            st.dataframe(pd.DataFrame(summary_rows),
                         use_container_width=True, hide_index=True,
                         height=220)

        with st.expander("Review and approve each recommendation",
                         expanded=True):
            for entry in validation.recommendations:
                decision = state_decision(entry, flow=ata_flow)
                label = _ata_status_label(entry, flow=ata_flow)
                st.markdown(
                    f"**{entry.transformation}** "
                    f"{status_chip(_ata_status_kind(label))} {label}"
                    + (f" - column: `{entry.column}`"
                       if entry.column else " - dataset level"))
                if entry.reason:
                    st.caption(f"Why: {entry.reason}")
                if entry.expected_benefit:
                    st.caption(f"Expected benefit: {entry.expected_benefit}")
                if entry.risks:
                    st.caption("Risks: " + "; ".join(entry.risks))
                st.caption(f"Confidence (model estimate): "
                           f"{entry.confidence:.2f}")
                for issue in entry.issues:
                    if issue.level == "error":
                        st.error(issue.message)
                    else:
                        st.warning(issue.message)

                col_decision, col_params = st.columns([1, 2])
                with col_decision:
                    approval = st.radio(
                        "Approval", ["Suggested", "Approved", "Rejected"],
                        index={"Approved": 1, "Rejected": 2}.get(
                            decision.get("decision"), 0),
                        key=f"ata_approval_{entry.index}",
                        horizontal=True)
                    decision["decision"] = {
                        "Suggested": None, "Approved": "approved",
                        "Rejected": "rejected"}[approval]
                with col_params:
                    if decision.get("decision") == "approved":
                        current_text = decision.get("parameters_text")
                        if current_text is None:
                            current_text = json.dumps(entry.parameters,
                                                      indent=2,
                                                      default=str)
                        edited = st.text_area(
                            f"Parameters of '{entry.transformation}' "
                            "(JSON - validated before it can be saved)",
                            value=current_text,
                            key=f"ata_params_{entry.index}",
                            height=110)
                        decision["parameters_text"] = edited
                        try:
                            parsed = json.loads(edited) if edited.strip() \
                                else {}
                            if not isinstance(parsed, dict):
                                raise ValueError(
                                    "the parameters must be a JSON object")
                            decision["parameters"] = parsed
                            step_preview = {
                                "step": entry.transformation, **parsed}
                            errors = transform_registry.validate_step(
                                step_preview)
                            if errors:
                                for message in errors:
                                    st.error(message)
                        except (json.JSONDecodeError, ValueError) as exc:
                            decision["parameters"] = None
                            st.error(f"Invalid parameters JSON: {exc}")

        # ---- 7. Dry-run preview ------------------------------------------------ #
        section_label("DRY-RUN PREVIEW")
        st.caption("Applies the EXISTING configuration followed by the "
                   "accepted recommendations to a SAFE COPY of the real "
                   "dataset, with the engine's own deterministic "
                   "functions. Nothing is written: no source is modified, "
                   "no file is written, no destination is loaded. The "
                   "profiling metrics are recalculated on the full "
                   "result - never on a hidden subset.")
        approved_map = transform_validation.approved_step_map(
            validation, state["decisions"])
        approved = [approved_map[index] for index in sorted(approved_map)]
        if st.button("Preview accepted transformations (dry run)",
                     key="ata_dry_run", type="primary"):
            if not approved:
                st.warning("Approve at least one recommendation first - "
                           "the dry run has nothing to preview.")
            else:
                source_name = None
                if dataset_key.startswith("source:"):
                    source_name = dataset_key.split("source:", 1)[1]
                try:
                    with st.spinner("Extracting the dataset (read-only) "
                                    "and applying the steps to a safe "
                                    "copy..."):
                        frame = etl.extract_for_dry_run(
                            _ui_state.active_config_path(), source_name=source_name,
                            flow=ata_flow)
                        quality = (document.get("pipeline") or {}).get(
                            "quality") or {}
                        dry = transform_preview.run_dry_run(
                            frame,
                            list(existing_transforms) + list(approved)
                            + list(queued_included),
                            quality_rules=quality.get("checks") or [],
                            duplicate_keys=quality.get("duplicate_keys")
                            or [])
                    state["dry_run"] = dry
                    state["dry_run_error"] = None
                except etl.ETLError as exc:
                    state["dry_run"] = None
                    state["dry_run_error"] = sanitize_error(str(exc))
                except Exception as exc:  # keep the interface alive
                    state["dry_run"] = None
                    state["dry_run_error"] = sanitize_error(
                        f"Unexpected error ({type(exc).__name__}): {exc}")

        if state.get("dry_run_error"):
            st.error("The dry run could not be completed: "
                     f"{sanitize_error(state['dry_run_error'])}")
        dry = state.get("dry_run")
        if dry is not None:
            st.markdown("**DRY RUN - no data was written anywhere.**")
            if dry.error:
                st.error(sanitize_error(dry.error))
            if dry.steps_not_previewed:
                st.warning("Steps that could NOT be previewed (the run "
                           "stopped before them): "
                           + ", ".join(dry.steps_not_previewed))
            count_col, profile_col = st.columns([1, 2])
            with count_col:
                st.markdown("**Row and column counts**")
                st.markdown(f"- Rows: {dry.original_rows} -> "
                            f"{dry.result_rows}")
                st.markdown(f"- Columns: {dry.original_columns} -> "
                            f"{dry.result_columns}")
                if dry.executed_steps:
                    st.markdown("**Executed steps**")
                    for name in dry.executed_steps:
                        st.markdown(f"- `{name}`")
            with profile_col:
                st.markdown("**Dataset metrics before -> after**")
                comparison = dry.comparison or {"rows": []}
                for row in comparison.get("rows", []):
                    change = ""
                    if row.get("change") is not None:
                        change = f" (change {row['change']})"
                    st.markdown(f"- {row['metric']}: "
                                f"{row['before']} -> {row['after']}"
                                f"{change}")
                for row in comparison.get("metrics", []):
                    if row.get("before") is None and row.get("after") is None:
                        continue
                    change = ""
                    if row.get("change") is not None:
                        change = f" (change {row['change']})"
                    st.markdown(f"- {row['metric']}: "
                                f"{row['before']} -> {row['after']}"
                                f"{change}")
            if dry.original_sample is not None:
                st.markdown("**Original data sample**")
                st.dataframe(dry.original_sample, use_container_width=True,
                             height=180)
            if dry.result_sample is not None:
                st.markdown("**Transformed data sample**")
                st.dataframe(dry.result_sample, use_container_width=True,
                             height=180)
            st.caption("These numbers come from the actual execution of "
                       "the registered transformations on the real "
                       "dataset - they are measured effects, not "
                       "promises.")

        # ---- 8. Proposed configuration and save ---------------------------------- #
        section_label("PROPOSED CONFIGURATION")
        save_mode = st.radio(
            "How should the approved steps be stored?",
            ["Append to the existing transformation list",
             "Replace selected existing steps",
             "Keep the existing steps unchanged"],
            index=0, key="ata_save_mode")

        replacements: dict[int, dict] = {}
        replaced_rec_indices: set[int] = set()
        if save_mode == "Replace selected existing steps":
            if not approved:
                st.caption("No approved recommendation is available to "
                           "replace an existing step with.")
            if not existing_transforms:
                st.caption("There is no existing transformation step to "
                           "replace.")
            for index, step in enumerate(existing_transforms):
                choices = ["(keep existing step)"] + [
                    f"#{rec_index}: {step_dict.get('step')}"
                    for rec_index, step_dict in sorted(approved_map.items())]
                choice = st.selectbox(
                    f"Existing step {index + 1} "
                    f"({transform_display(step).get('title')})",
                    choices, key=f"ata_replace_{index}")
                if choice.startswith("#"):
                    rec_index = int(choice.split(":")[0][1:])
                    replacements[index] = approved_map[rec_index]
                    replaced_rec_indices.add(rec_index)

        if save_mode == "Keep the existing steps unchanged":
            final_steps = list(existing_transforms)
            step_markers = [""] * len(final_steps)
            st.caption("Nothing is saved in this mode - the existing "
                       "transformation configuration stays exactly as it "
                       "is. Use this to review recommendations without "
                       "changing the pipeline.")
        else:
            approved_new = [approved_map[rec_index]
                            for rec_index in sorted(approved_map)
                            if rec_index not in replaced_rec_indices]
            appended = ([dict(step) for step in approved_new]
                        + [dict(step) for step in queued_included])
            final_steps = transform_validation.merged_steps(
                existing_transforms, appended, replacements)
            step_markers = ["[replaced] " if index in replacements else ""
                            for index in range(len(existing_transforms))]
            step_markers += ["[new] "] * len(approved_new)
            step_markers += ["[queued] "] * len(queued_included)

        if final_steps:
            st.markdown("**Complete proposed transformation order**")
            for index, step in enumerate(final_steps):
                st.markdown(_ata_step_label(step, index + 1,
                                            step_markers[index]))
        else:
            st.caption("No transformation step to save.")

        if st.button("Validate the full transformation list",
                     key="ata_validate_final"):
            state["final_steps"] = final_steps
            state["final_errors"] = transform_validation \
                .validate_step_sequence(final_steps, source_columns) \
                if final_steps else ["There is no transformation to save."]

        if state.get("final_errors"):
            for message in state["final_errors"]:
                st.error(f"Validation failed - {message}")
        elif state.get("final_steps") is not None:
            st.success("The full transformation list passed the "
                       "deterministic validation (registry names, "
                       "parameter validators, column availability at "
                       "every position).")

        can_save = (save_mode != "Keep the existing steps unchanged"
                    and bool(final_steps)
                    and state.get("final_steps") is not None
                    and not state.get("final_errors"))
        confirm = st.checkbox(
            "I approve saving this transformation list to config.yaml "
            "(the pipeline is NOT executed)", key="ata_save_confirm")
        if st.button("Save approved transformation list", key="ata_save",
                     type="primary",
                     disabled=not (can_save and confirm)):
            try:
                fresh = config_service.load_document(_ui_state.active_config_path())
                if ata_flow:
                    config_service.set_flow_transforms(fresh, ata_flow,
                                                       final_steps)
                else:
                    config_service.set_transforms(fresh, final_steps)
                result = config_service.save_config(fresh, _ui_state.active_config_path())
            except etl.ConfigError as exc:
                st.error(sanitize_error(str(exc)))
            except OSError as exc:
                st.error(f"The configuration file could not be written: "
                         f"{exc}")
            else:
                backup = result.get("backup")
                state["save_message"] = (
                    "The approved transformation list was saved to "
                    f"{_ui_state.active_config_path().name}. "
                    + (f"A backup of the previous configuration is at "
                       f"`{backup}`. " if backup else "")
                    + "The pipeline was NOT executed - run it from the "
                      "Pipeline Overview page when ready; the saved "
                      "steps work through the CLI and the interface "
                      "alike.")
                st.rerun()
        if state.get("save_message"):
            st.success(state["save_message"])
        st.caption("Only pipeline.transforms changes: sources, "
                   "destination configurations, column mappings, quality "
                   "rules, execution settings and the AI settings are "
                   "preserved. The save is atomic with a timestamped "
                   "backup, and the full list is validated with the "
                   "engine's own configuration rules before it is "
                   "written.")
