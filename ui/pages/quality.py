"""Data Quality page: deterministic profiling/quality widgets plus the
optional AI quality assistant (suggestions are locally validated and
require human approval before anything is saved).
"""

from __future__ import annotations

import html as _html
import json
import pandas as pd
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
import config_service  # noqa: E402  (shared configuration service)

from ui.components.widgets import (  # noqa: F401
    _inline,
    config_read_error,
    page_header,
    section_label,
    status_chip,
)

from ui.pages.ai_transformation import (  # noqa: F401
    transform_registry,
)

from ui.services.display import (  # noqa: F401
    configured_flow_names,
    describe_config,
    describe_flow,
    is_multi_flow,
    sanitize_error,
)

from ui.services.quality_widgets import (  # noqa: F401
    DQ_TRANSFORMED,
    _dq_dataset_options,
    _dq_selected_profile,
    _dq_severity_chip,
    render_quality_charts,
    render_quality_column_table,
    render_quality_comparison,
    render_quality_export,
    render_quality_issues,
    render_quality_overview,
    render_quality_rules,
    run_data_profiling,
)

from ui.state import (  # noqa: F401
    get_quality_ai_state,
    get_quality_state,
    new_transformation_state,
)

import ui.pages.ai_settings as _ai_settings_svc  # noqa: F401
import ui.state as _ui_state  # noqa: F401

# Submodules imported once here (they pull only the AI layer; the engine
# is imported lazily inside their functions - see ai/transformation/registry).
from ai.quality import request as quality_request  # noqa: E402

from ai.quality import validation as quality_validation  # noqa: E402

from ai.quality import history as quality_history  # noqa: E402

from ai.quality.service import QualityAssistantService  # noqa: E402

# AI-recommended priority -> chip class of the dark theme. The priority is
# a MODEL RECOMMENDATION - the deterministic severity stays authoritative.
AQA_PRIORITY_CHIP = {"critical": "failed", "high": "partial_failure",
                     "medium": "running", "low": "success"}

AQA_PRIORITY_LABEL = {"critical": "PRIORITY: CRITICAL",
                      "high": "PRIORITY: HIGH", "medium": "PRIORITY: MEDIUM",
                      "low": "PRIORITY: LOW"}

# The decision vocabulary of every recommended action (PART 7).
AQA_DECISION_OPTIONS = ["Pending", "Approved", "Rejected"]

AQA_DECISION_VALUES = {"Pending": None, "Approved": "approved",
                       "Rejected": "rejected"}

def _aqa_reset_analysis(state: dict) -> None:
    """Drop the current analysis (dataset or report changed underneath)."""
    for key in ("analysis_timestamp", "dataset_label", "stage",
                "deterministic_results", "metrics", "dataset_columns",
                "existing_check_names", "payload", "proposal_meta",
                "validation", "decisions", "generation_error",
                "save_message", "route_message"):
        state[key] = None if key != "decisions" else {}

def _aqa_stage_and_label(selection: str) -> tuple[str | None, str]:
    """(pipeline stage, dataset label) of the selected DQ dataset entry."""
    if selection == DQ_TRANSFORMED:
        return "transformed", "transformed output"
    if selection.startswith("Source: "):
        return "source", selection.split("Source: ", 1)[-1]
    return "combined", "combined raw data"

def _aqa_decision_for(state: dict, key: str) -> dict:
    """The session review decision of one action (auto-created)."""
    return state.setdefault("decisions", {}).setdefault(
        key, {"decision": None, "recorded_decision": None})

def _aqa_record_decision(assistant, state: dict, finding, action,
                         decision: dict) -> None:
    """Append one decision record to the JSONL history (best effort).

    Called when the user CHANGES a decision (pending -> approved or
    rejected). The record carries identifiers only - never a record value.
    A write failure is silently ignored: history must never break the
    interface.
    """
    if decision.get("decision") == decision.get("recorded_decision"):
        return
    if decision.get("decision") is None:
        decision["recorded_decision"] = None
        return
    meta = state.get("proposal_meta") or {}
    entry = quality_history.make_entry(
        finding_id=finding.finding_id, rule_name=finding.rule_name,
        column=finding.column, stage=finding.stage,
        provider=meta.get("provider"), model=meta.get("model"),
        analysis_timestamp=state.get("analysis_timestamp"),
        action_type=action.action_type, recommendation=action.description,
        transformation=action.transformation,
        rule_name_proposed=(action.rule or {}).get("type")
        if action.rule else None,
        priority=finding.priority, decision=decision.get("decision"))
    assistant.record_decisions([entry], _ui_state.active_config_path())
    decision["recorded_decision"] = decision.get("decision")

def _aqa_render_finding(finding, decision_getter) -> None:
    """One finding card: deterministic facts first, AI interpretation after."""
    # ---- detected facts (deterministic, from the real report) ----
    st.markdown(f"**{finding.rule_name}** "
                f"{_dq_severity_chip(finding.severity)} "
                f"{status_chip(AQA_PRIORITY_CHIP[finding.priority])} "
                f"{AQA_PRIORITY_LABEL[finding.priority]}")
    fact_rows = [
        ("Affected", "—" if finding.affected is None else str(finding.affected)),
        ("Checked", "—" if finding.checked is None else str(finding.checked)),
        ("Affected %", "—" if finding.affected_pct is None
         else f"{finding.affected_pct}%"),
        ("Severity (deterministic)", finding.severity.upper()),
        ("Column", finding.column or "(whole dataset)"),
        ("Stage", finding.stage or "—"),
    ]
    facts_text = " · ".join(
        f"**{_html.escape(label)}:** {_html.escape(value)}"
        for label, value in fact_rows)
    st.markdown(f"{facts_text} - these facts come from the deterministic "
                "quality engine, not from the model.", unsafe_allow_html=True)
    if finding.deterministic_explanation:
        st.markdown("**Deterministic explanation:** "
                    + _inline(finding.deterministic_explanation),
                    unsafe_allow_html=True)

    # ---- AI interpretation (labeled as such) ----
    with st.container(border=True):
        st.markdown("**AI interpretation** (model-generated, hypotheses are "
                    "not verified facts)")
        st.markdown(f"**Summary:** {_inline(finding.summary)}",
                    unsafe_allow_html=True)
        st.markdown(f"**Explanation:** {_inline(finding.explanation)}",
                    unsafe_allow_html=True)
        if finding.causes:
            st.markdown("**Possible causes** (each one is a hypothesis):")
            for cause in finding.causes:
                st.markdown(f'- <span class="etl-tag process">hypothesis - '
                            f'not verified</span> {_inline(cause)}',
                            unsafe_allow_html=True)
        if finding.consequences:
            st.markdown("**Possible consequences:**")
            for consequence in finding.consequences:
                st.markdown(f"- {_inline(consequence)}",
                            unsafe_allow_html=True)
        priority_text = (f"**Priority:** {finding.priority.upper()} - "
                         f"{finding.priority_reason or 'no reason given'} "
                         f"(a model recommendation; the deterministic severity "
                         f"'{finding.severity}' stays authoritative). "
                         f"**Confidence (model estimate):** {finding.confidence:.2f}")
        st.markdown(_inline(priority_text), unsafe_allow_html=True)

    # ---- recommended actions (approve individually) ----
    if finding.actions:
        st.markdown("**Recommended actions** (approve or reject each one "
                    "individually)")
        for action in finding.actions:
            decision = decision_getter(action.key())
            header = (f"{action.action_type}"
                      + (f" - `{action.transformation}`"
                         if action.transformation else "")
                      + (f" - rule `{(action.rule or {}).get('type', '')}`"
                         if action.rule else ""))
            st.markdown(f"- **{_html.escape(header)}**: "
                        f"{_inline(action.description)}",
                        unsafe_allow_html=True)
            for issue in action.issues:
                if issue.level == "error":
                    st.error(issue.message)
                else:
                    st.warning(issue.message)
            if not action.supported and action.unsupported_reason:
                st.warning("Marked unsupported by the model: "
                           + action.unsupported_reason)
            if action.step:
                st.caption("Transformation step that would be queued for "
                           "the AI Transformation Assistant (not executed "
                           "here): `" + json.dumps(action.step) + "`")
            if action.rule:
                st.caption("Quality rule that would be added to config.yaml "
                           "after your approval (not active until saved):")
                st.json(action.rule, expanded=False)
            approval = st.radio(
                "Decision", AQA_DECISION_OPTIONS,
                index={"approved": 1, "rejected": 2}.get(
                    decision.get("decision"), 0),
                key=f"aqa_approval_{action.key()}", horizontal=True)
            decision["decision"] = AQA_DECISION_VALUES[approval]

def render_quality_ai_assistant(profile: dict | None, selection: str,
                                flow: str | None = None) -> None:
    """Phase 4.3: AI interpretation of the DETERMINISTIC quality results.

    Optional, explicit, never automatic: nothing runs on page load. The
    deterministic facts stay in the sections above; this section only
    explains them. With AI disabled the whole section reduces to one
    notice and the rest of the page keeps working unchanged.

    Phase D (strict flow isolation): the assistant receives ONLY the
    selected flow's deterministic findings and metrics (the profile passed
    in was produced flow-scoped) and only THAT flow's destinations - the
    findings, profiles or samples of other flows never enter the request.
    The AI Settings stay global; saved quality rules remain project-level
    (stated explicitly below the save button).
    """
    try:
        document = config_service.load_document(_ui_state.active_config_path())
    except Exception as exc:  # keep the DQ page alive
        st.warning("The AI Data Quality Assistant is unavailable because "
                   f"config.yaml could not be read: {sanitize_error(exc)}")
        return

    service = _ai_settings_svc._ai_service(document)
    if not service.enabled:
        st.warning(
            "AI is DISABLED - the quality findings above stay fully "
            "available without any AI interpretation. Enable AI in the "
            "AI Settings page to use the assistant. No AI request is sent "
            "and nothing on this page touches your data.")
        return

    if profile is None:
        st.caption("Run Data Profiling above to produce the deterministic "
                   "results the AI assistant explains.")
        return

    state = get_quality_ai_state()
    stage, dataset_label = _aqa_stage_and_label(selection)
    results = [dict(result) for result in
               (profile.get("quality") or {}).get("results", [])
               if isinstance(result, dict)]
    metrics = (profile.get("quality") or {}).get("metrics") or {}
    columns = quality_request.column_names_of(profile)

    # An analysis belongs to ONE deterministic run: invalidate it when the
    # selected dataset (or its results) changed underneath.
    if state.get("validation") is not None and (
            state.get("dataset_label") != dataset_label
            or state.get("deterministic_results") != results):
        _aqa_reset_analysis(state)
        st.info("The selected dataset or its results changed - run the AI "
                "analysis again for the current findings.")

    section_label("ANALYZE DATA QUALITY WITH AI")
    st.caption("Sends the deterministic quality report (rule names, "
               "counts, severities, metrics), the dataset schema with its "
               "aggregate statistics, the rule-type and action registries "
               "and the safe destination metadata to the selected "
               "provider. The model explains the findings, prioritizes "
               "them and recommends actions - it NEVER changes the "
               "detected counts, never executes anything and never "
               "replaces the deterministic severity.")

    # ---- provider ----------------------------------------------------------- #
    from ai.providers import PROVIDER_REGISTRY

    eligible = [name for name in PROVIDER_REGISTRY
                if service.provider_status(name)["eligible_as_default"]]
    if not eligible:
        st.warning("No provider is eligible: enable one in the AI Settings "
                   "page, set a model ID and add an API key.")
        return
    provider = st.selectbox(
        "Provider for this quality analysis", eligible,
        format_func=lambda value: PROVIDER_REGISTRY[value].display_name,
        key="aqa_provider")
    provider_settings = service.provider_settings(provider)
    st.caption(f"Model: {provider_settings.get('model')} (configured in AI "
               f"Settings; tracked in the AI usage log as task "
               f"'quality_analysis'). The answer is always validated "
               f"locally against the analysis schema, the real quality "
               f"report and the real registries.")
    st.divider()

    # ---- evidence review ------------------------------------------------------ #
    section_label("INFORMATION SENT TO THE PROVIDER")
    if not results:
        st.info("No quality rule results exist for this dataset (no rule "
                "is configured or none applies here) - the assistant only "
                "analyzes REAL deterministic findings, so there is nothing "
                "to send.")
        return

    include_samples = st.toggle(
        "Include representative sample values",
        value=bool(st.session_state.get("aqa_include_samples", False)),
        key="aqa_include_samples",
        help="Adds a few of the profiler's most frequent values per "
             "column (aggregate top values, truncated and redacted). "
             "Off by default: the quality report and statistics are "
             "enough in most cases.")
    confirmed = True
    if include_samples:
        st.caption("A basic redaction pass masks emails (local part), "
                   "URL/DSN-like values, long digit runs and values of "
                   "columns whose name suggests sensitive content "
                   "(password, token, ...). It is a safety net, not a "
                   "guarantee - review the payload preview below before "
                   "confirming.")
        confirmed = st.checkbox(
            "I confirm sending these redacted sample values to the "
            "selected provider", key="aqa_samples_confirm")
    samples = quality_request.build_samples(
        profile, columns, enabled=include_samples and confirmed)
    catalog = transform_registry.transformation_catalog()
    destinations = quality_request.build_destination_config(
        config_service.flow_targets(document, flow)
        if flow else config_service.get_targets(document))
    payload = quality_request.build_payload(
        profile, dataset_label, stage, catalog, destinations=destinations,
        samples=samples)
    if flow:
        payload["flow"] = str(flow)
    state["payload"] = payload
    if flow:
        destination_names = ", ".join(str(d.get("name"))
                                      for d in destinations) or "none"
        st.caption(f"Analyzing flow **{flow}**: the request contains only "
                   f"THIS flow's deterministic findings, metrics and "
                   f"destinations ({destination_names}) - never another "
                   f"flow's data.")
    with st.expander("Review the exact payload (opens as JSON)",
                     expanded=False):
        st.json(payload)
    st.caption("Never sent: API keys, database passwords, DSNs, "
               "environment variables, complete datasets. Raw record "
               "values are only included when you opt in above "
               "(redacted, after explicit confirmation).")

    # ---- generate ------------------------------------------------------------- #
    section_label("GENERATE AI ANALYSIS")
    if st.button("Analyze Data Quality with AI", key="aqa_generate",
                 type="primary"):
        assistant = QualityAssistantService(service)
        with st.spinner("Sending the quality analysis request..."):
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
            existing_names = [str(check.get("name"))
                              for check in
                              config_service.get_quality_checks(document)]
            state["generation_error"] = None
            state["proposal_meta"] = result.response_meta
            state["analysis_timestamp"] = quality_history.utc_now_iso()
            state["dataset_label"] = dataset_label
            state["stage"] = stage
            state["deterministic_results"] = results
            state["metrics"] = metrics
            state["dataset_columns"] = columns
            state["existing_check_names"] = existing_names
            state["validation"] = assistant.validate(
                result.analysis, results, dataset_columns=columns,
                dataset_label=dataset_label, stage=stage, metrics=metrics,
                existing_check_names=existing_names)
            state["decisions"] = {}
            state["save_message"] = None
            state["route_message"] = None
        st.rerun()

    if state.get("generation_error"):
        st.error("The analysis request failed: "
                 f"{sanitize_error(state['generation_error'])} "
                 "No provider fallback, no retry - the deterministic "
                 "results above are unaffected.")

    # ---- analysis display ------------------------------------------------------- #
    validation = state.get("validation")
    if validation is None:
        return

    meta = state.get("proposal_meta") or {}
    st.divider()
    section_label("AI ANALYSIS - EXPLANATIONS, PRIORITIES, ACTIONS")
    st.caption(f"Proposed by {meta.get('provider')} ({meta.get('model')}) "
               f"in {meta.get('duration_ms')} ms"
               + (f", {meta.get('total_tokens')} tokens"
                  if meta.get("total_tokens") else "")
               + ". Detected facts are shown exactly as the deterministic "
                 "engine reported them; everything labeled AI is "
                 "model-generated.")

    for issue in validation.errors():
        st.error(f"Rejected by the deterministic validation - "
                 f"{issue.message}")
    for issue in validation.warnings():
        st.warning(issue.message)
    if validation.metrics:
        m = validation.metrics
        st.caption(f"Dataset metrics (deterministic): completeness "
                   f"{m.get('completeness_pct', '—')}% · duplicate rate "
                   f"{m.get('duplicate_rate_pct', '—')}% · validation rate "
                   f"{m.get('validation_rate_pct', '—')}% - reported "
                   "separately; no overall quality score exists.")
    if not validation.findings:
        st.success("The model produced no finding analyses (for example "
                   "because every rule passed).")
        return

    assistant = QualityAssistantService(service)

    # Deterministic facts table first (the facts stay first-class).
    fact_frame_rows = []
    for finding in validation.findings:
        fact_frame_rows.append({
            "Rule": finding.rule_name, "Column": finding.column,
            "Affected": finding.affected, "Checked": finding.checked,
            "Affected %": finding.affected_pct,
            "Severity": finding.severity.upper(),
            "AI priority": finding.priority,
            "Stage": finding.stage or "—"})
    st.markdown("**Detected facts (deterministic) with the AI-recommended "
                "priority**")
    st.dataframe(pd.DataFrame(fact_frame_rows), use_container_width=True,
                 hide_index=True, height=200)

    with st.expander("Review each finding: facts, explanation, causes, "
                     "actions", expanded=True):
        for finding in validation.findings:
            st.divider()
            _aqa_render_finding(
                finding,
                lambda key: _aqa_decision_for(state, key))
            for action in finding.actions:
                decision = _aqa_decision_for(state, action.key())
                _aqa_record_decision(assistant, state, finding, action,
                                     decision)

    if state.get("analysis_timestamp"):
        st.caption(f"Analysis generated at {state['analysis_timestamp']} "
                   "(UTC, recorded with the decision history).")

    # ---- save approved quality rules --------------------------------------------- #
    approved_rules = quality_validation.approved_quality_rules(
        validation, state["decisions"])
    section_label("SAVE APPROVED QUALITY RULES")
    if state.get("save_message"):
        st.success(state["save_message"])
    elif not approved_rules:
        st.caption("No quality-rule recommendation is approved - approve "
                   "one above to enable the save.")
    else:
        st.markdown("**Proposed configuration** (appended to "
                    "pipeline.quality.checks; execution_mode, "
                    "duplicate_keys and every other section stay "
                    "untouched)")
        st.json(approved_rules, expanded=False)
        existing_now = config_service.get_quality_checks(document)
        collisions = [str(rule.get("name")) for rule in approved_rules
                      if str(rule.get("name"))
                      in {str(check.get("name")) for check in existing_now}]
        if collisions:
            st.error("A rule with the same name is already configured: "
                     + ", ".join(collisions)
                     + " - rename the proposed rule or remove the "
                       "duplicate before saving.")
        confirm = st.checkbox(
            "I approve adding these quality rules to config.yaml (nothing "
            "is executed - rules only report)", key="aqa_save_confirm")
        if st.button("Save approved quality rules", key="aqa_save",
                     disabled=not (confirm and not collisions),
                     type="primary"):
            try:
                fresh = config_service.load_document(_ui_state.active_config_path())
                fresh_checks = config_service.get_quality_checks(fresh)
                config_service.set_quality_checks(
                    fresh, fresh_checks + approved_rules)
                result = config_service.save_config(fresh, _ui_state.active_config_path())
            except etl.ConfigError as exc:
                st.error(sanitize_error(str(exc)))
            except OSError as exc:
                st.error(f"The configuration file could not be written: "
                         f"{exc}")
            else:
                backup = result.get("backup")
                state["save_message"] = (
                    "The approved quality rules were saved to "
                    f"{_ui_state.active_config_path().name}. "
                    + ("Quality rules are PROJECT-level: they apply to "
                       "every configured flow. " if flow else "")
                    + (f"A backup of the previous configuration is at "
                       f"`{backup}`. " if backup else "")
                    + "The rules only REPORT - they never modify data and "
                      "never change how the ETL behaves unless you set "
                      "execution_mode to fail_on_error yourself.")
                st.rerun()
    st.caption("Only pipeline.quality.checks changes: sources, "
               "destinations, transformations, column mappings, "
               "execution settings and AI settings are preserved. The "
               "save is atomic with a timestamped backup, and the full "
               "configuration is validated with the engine's own rules "
               "before it is written.")

    # ---- route approved transformations to Phase 4.2 -------------------------- #
    approved_steps = quality_validation.approved_transformation_steps(
        validation, state["decisions"])
    section_label("SEND APPROVED TRANSFORMATIONS TO THE TRANSFORMATION "
                  "ASSISTANT")
    if not approved_steps:
        st.caption("No transformation recommendation is approved - "
                   "approve one above to enable the routing.")
    else:
        st.markdown("**Steps queued for the AI Transformation Assistant** "
                    "(previewed with the existing dry-run workflow there; "
                    "nothing is executed here)")
        for step in approved_steps:
            st.markdown("- `" + json.dumps(step) + "`")
        if st.button("Send approved transformation steps to the AI "
                     "Transformation Assistant", key="aqa_route",
                     type="primary"):
            ata_state = st.session_state.setdefault(
                "ata_state", new_transformation_state())
            queued = ata_state.setdefault("queued_steps", [])
            queued.extend(dict(step) for step in approved_steps)
            state["route_message"] = (
                f"{len(approved_steps)} step(s) queued. Open the "
                "AI Transformation Assistant page to preview them with "
                "the dry run, validate the full transformation list and "
                "save - nothing is executed or saved from here.")
    if state.get("route_message"):
        st.success(state["route_message"])

    # ---- decision history -------------------------------------------------------- #
    recent = assistant.history_recent(_ui_state.active_config_path(), limit=8)
    if recent:
        with st.expander("Recent decision history (identifiers only, "
                         "no record values)", expanded=False):
            for record in recent:
                st.markdown(
                    f"- {record.get('recorded_at')} - "
                    f"`{record.get('rule_name')}` "
                    f"({record.get('action_type')}) - "
                    f"decision: **{record.get('decision')}**")

def render_data_quality_page() -> None:
    """Data Quality page: deterministic profiling of the pipeline data."""
    page_header("Data Quality",
                "Read-only profiling and quality rules for the data configured "
                "in config.yaml - nothing is modified, nothing is loaded into "
                "PostgreSQL.")

    try:
        raw_config = etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        config_read_error(exc)
        st.stop()

    # Phase D: profiling and quality checks are FLOW-SCOPED - only the
    # selected flow's sources are extracted and profiled; the sources of the
    # other flows are never connected to. The quality rules themselves stay
    # PROJECT-level (documented precedence: flow data in, project rules
    # judge); the report and its exports record which flow was checked.
    if is_multi_flow(raw_config):
        flow_names = configured_flow_names(raw_config)
        dq_flow = st.selectbox(
            "Flow to profile and check", flow_names,
            key="dq_flow_selection",
            help="Profiling and the quality rules run against THIS flow's "
                 "configured sources and transformed result only. The rules "
                 "themselves are project-level and judge every flow.")
        view = describe_flow(raw_config, dq_flow)
        state = get_quality_state(dq_flow)
    else:
        dq_flow = None
        view = describe_config(raw_config)
        state = get_quality_state()

    controls = st.columns([3, 2])
    with controls[0]:
        selection = st.selectbox("Dataset to profile", _dq_dataset_options(view),
                                 key=f"dq_dataset_selection"
                                     f"{'_' + dq_flow if dq_flow else ''}",
                                 help="The combined raw data and the "
                                      "transformed output come from one full "
                                      "run; a source entry profiles that "
                                      "source alone.")
    with controls[1]:
        st.write("")
        if st.button("Run Data Profiling", key=f"dq_run_button"
                                                 f"{'_' + dq_flow if dq_flow else ''}",
                     type="primary"):
            run_data_profiling(selection, flow=dq_flow)
            state["ran"] = True

    if state["error"]:
        st.error(f"Profiling failed: {state['error']}")

    report = state.get("report")
    if not report:
        # Informative empty state - no profiling happens on page load.
        st.info("No profiling has been run yet in this session. Choose a "
                "dataset above and click **Run Data Profiling**.")
        st.markdown("**What this page computes once you run it:**")
        st.markdown(
            "- general dataset statistics (rows, columns, missing cells, "
            "duplicate rows, completeness),\n"
            "- per-column statistics (types, missing values, uniqueness, "
            "numeric and text detail),\n"
            "- the deterministic quality issues (missing values, duplicates, "
            "e-mail format, whitespace, categorical inconsistencies, mixed "
            "types),\n"
            "- the configured quality rules and the transparent quality "
            "metrics,\n"
            "- a before/after comparison between the combined raw data and "
            "the transformed pipeline output.")
        return

    meta = report.get("meta", {})
    st.caption(f"Last run: {meta.get('generated_at')} - "
               + (f"flow: {meta.get('flow')} - " if meta.get("flow") else "")
               + f"scope: "
               f"{meta.get('scope')} - rules configured: "
               f"{meta.get('rules_configured')}")

    for error in report.get("source_errors", []):
        st.warning(f"Source '{error['name']}' could not be read, so it is "
                   f"not part of this profile: "
                   f"{sanitize_error(error['error'])}")

    profile = _dq_selected_profile(report, selection)
    if profile is None:
        if selection == DQ_TRANSFORMED:
            st.info("The transformed output is not part of the last run "
                    "(no transformation configured, or the run covered a "
                    "single source). Run the full profiling to compare raw "
                    "and transformed data.")
        else:
            st.info("This dataset was not profiled in the last run. Click "
                    "Run Data Profiling to include it.")
        return

    section_label("OVERVIEW")
    render_quality_overview(profile)

    section_label("COLUMN OVERVIEW")
    render_quality_column_table(profile)

    section_label("DATA-QUALITY ISSUES")
    render_quality_issues(profile)

    section_label("QUALITY CHARTS")
    render_quality_charts(profile)

    section_label("QUALITY RULES AND METRICS")
    render_quality_rules(profile)

    section_label("BEFORE / AFTER COMPARISON")
    render_quality_comparison(report)

    section_label("REPORT EXPORT")
    render_quality_export(report)

    # Phase 4.3: optional AI interpretation of the deterministic results
    # above - explicit execution controls only, never automatic.
    section_label("AI DATA QUALITY ASSISTANT")
    render_quality_ai_assistant(profile, selection, flow=dq_flow)
