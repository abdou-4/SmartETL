"""Runs & Activity page (Phase 4 Stage 5): the dedicated place to execute
the active project's pipelines and to watch this session's activity.

There is NO second execution engine here: every run goes through the ONE
existing execution layer (``ui.services.execution`` ->
``execute_pipeline`` -> the shared ``etl.run``), with the same validation,
destructive-load confirmations, event/progress callbacks and synchronous
behavior as the Pipeline Overview page and the CLI. The run controls below
are the ESTABLISHED components reused verbatim - execution only ever starts
from an explicit button press, never while the page renders.

The Activity section is deliberately honest: SmartETL has no persistent
run-history storage (no database, no history service, no audit log), so it
shows ONLY the runs that finished in the current browser session and says
so explicitly. Everything shown is copied from the real run state the
engine reported - nothing is invented.
"""

from __future__ import annotations

import html as _html

import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)

from ui.services.activity import (  # noqa: F401  (shared activity recorder)
    MAX_ACTIVITY_ENTRIES,
    config_label,
    describe_activity_times,
    record_finished_runs,
)

from ui.components.multiflow import (  # noqa: F401
    render_multi_flow_cards,
    render_multi_flow_metrics,
    render_multi_flow_run_control,
)

from ui.components.widgets import (  # noqa: F401
    config_read_error,
    page_header,
    render_final_output,
    render_flow_strip,
    render_metrics,
    render_result_summary,
    render_run_control,
    render_sources,
    render_transforms,
    section_label,
    status_chip,
)

from ui.services.display import (  # noqa: F401
    LOAD_MODE_LABELS,
    configured_flow_names,
    describe_config,
    describe_flow,
    destructive_flow_targets,
    is_multi_flow,
    sanitize_error,
)

from ui.state import (  # noqa: F401
    get_activity_state,
    get_multi_flow_state,
    get_state,
)

import ui.state as _ui_state  # noqa: F401

_config_label = config_label  # kept for the page's internal call sites


def render_runs_activity_page() -> None:
    """The Runs & Activity page: execution summary, run controls, live
    results and the current-session activity - never an execution by
    itself (every run needs the explicit Run action below)."""
    try:
        raw_config = etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        page_header("Runs & Activity",
                    "Execute the active pipeline and watch this session's "
                    "activity")
        config_read_error(exc, "- nothing can run until it is fixed")
        render_activity_section()
        st.stop()

    if is_multi_flow(raw_config):
        _render_multi_flow_runs(raw_config)
    else:
        _render_legacy_runs(raw_config)

    render_activity_section()


# --------------------------------------------------------------------------- #
# Execution summary (before anything starts - read-only description)
# --------------------------------------------------------------------------- #


def _mode_label(mode: str) -> str:
    return LOAD_MODE_LABELS.get(mode, mode)


def _render_execution_summary_legacy(view: dict) -> None:
    """What will execute for a legacy single pipeline - before it starts."""
    section_label("EXECUTION SUMMARY")
    with st.container(border=True):
        st.markdown(
            f"Pipeline **{_html.escape(view['name'])}** - the run below "
            "uses the SAME engine as the CLI (`etl.run`). Nothing executes "
            "until you press the Run button.")
        destination_text = ", ".join(
            f"{_html.escape(str(target.get('name', 'destination')))} "
            f"({_mode_label(str(target.get('mode', 'append')))})"
            for target in (view.get("targets") or [view["target"]]))
        rows = (
            ("1. Validate", "the active configuration is validated again "
             "before anything executes"),
            ("2. Extract", f"{len(view['sources'])} source(s): "
             + ", ".join(f"{_html.escape(source['name'])} "
                         f"({_html.escape(source['type'])})"
                         for source in view["sources"])),
            ("3. Transform", f"{len(view['transforms'])} configured "
             "step(s) - the combined sources pass through them in order"
             if view["transforms"] else
             "no configured transformation - the combined sources pass "
             "through unchanged"),
            ("4. Load", destination_text),
        )
        for title, text in rows:
            st.markdown(f"- **{title}**: {text}")
        st.caption("Execution is synchronous - the page shows the real "
                   "events of the run while it happens. The engine's "
                   "validation, rollback and recovery behavior stay "
                   "authoritative.")


def _render_execution_summary_multi_flow(raw_config: dict,
                                         flow_names: list[str]) -> None:
    """Which flows will execute, in which order, with which modes."""
    section_label("EXECUTION SUMMARY")
    with st.container(border=True):
        st.markdown(
            f"**{len(flow_names)}** configured flow(s) will execute "
            "SEQUENTIALLY in the configured order - each flow uses its own "
            "sources, transformations, destinations and loading modes.")
        for flow_name in flow_names:
            flow_view = describe_flow(raw_config, flow_name)
            targets = (flow_view.get("targets")
                       or [flow_view.get("target", {})])
            destination_text = ", ".join(
                f"{_html.escape(str(target.get('name', 'destination')))} "
                f"({_mode_label(str(target.get('mode', 'append')))})"
                for target in targets)
            st.markdown(
                f"- **{_html.escape(flow_name)}**: "
                f"{len(flow_view['sources'])} source(s), "
                f"{len(flow_view['transforms'])} transformation(s) - "
                f"loads into {destination_text}")
        if destructive_flow_targets(raw_config, flow_names):
            st.warning("Destructive loading modes are configured "
                       "(refresh/overwrite): every affected "
                       "flow/destination needs its own confirmation below "
                       "before it can run.")
        st.caption("One flow's failure does not stop the other flows - the "
                   "engine reports every flow's outcome separately. Quality "
                   "rules are project-level and apply to every flow.")


# --------------------------------------------------------------------------- #
# Run experience (the ESTABLISHED run controls, reused verbatim)
# --------------------------------------------------------------------------- #


def _render_legacy_runs(raw_config: dict) -> None:
    """Legacy single pipeline: summary, run control, live results."""
    view = describe_config(raw_config)
    state = get_state()

    page_header(
        "Runs & Activity",
        f"Pipeline `{view['name']}` - configuration `{_config_label()}`")

    _render_execution_summary_legacy(view)

    section_label("RUN")
    metrics_slot = st.empty()
    render_metrics(metrics_slot, state, view)
    strip_slot = st.empty()
    strip_slot.markdown(render_flow_strip(state, view),
                        unsafe_allow_html=True)
    empty_slot = st.empty()
    if state["run_state"] == "idle":
        empty_slot.caption("No execution yet. Start a run below - the live "
                           "progress and the results appear here.")

    with st.container(border=True):
        render_run_control(state, view, metrics_slot=metrics_slot,
                           empty_slot=empty_slot, strip_slot=strip_slot)

    tab_result, tab_sources, tab_transforms, tab_output = st.tabs(
        ["Result", "Sources", "Transformations", "Output"])
    with tab_result:
        if state["run_state"] == "idle":
            st.caption("The execution summary appears here after a run.")
        render_result_summary(state)
    with tab_sources:
        render_sources(state, view)
    with tab_transforms:
        render_transforms(state, view)
    with tab_output:
        render_final_output(state, view)


def _render_multi_flow_runs(raw_config: dict) -> None:
    """Multi-Flow configuration: per-flow cards, run controls, details."""
    flow_names = configured_flow_names(raw_config)
    mf_state = get_multi_flow_state()

    page_header(
        "Runs & Activity",
        f"{len(flow_names)} configured flow(s) - configuration "
        f"`{_config_label()}`")

    _render_execution_summary_multi_flow(raw_config, flow_names)

    section_label("RUN")
    metrics_slot = st.empty()
    cards_slot = st.container()
    empty_slot = st.empty()
    render_multi_flow_metrics(metrics_slot, mf_state, flow_names)
    render_multi_flow_cards(cards_slot, mf_state, raw_config, flow_names)
    if mf_state["run_state"] == "idle":
        empty_slot.caption("No execution yet. Run all flows or one selected "
                           "flow below - the per-flow progress appears in "
                           "the cards.")

    with st.container(border=True):
        render_multi_flow_run_control(mf_state, raw_config, flow_names,
                                      metrics_slot=metrics_slot,
                                      cards_slot=cards_slot,
                                      empty_slot=empty_slot)

    section_label("FLOW DETAILS")
    detail_flow = st.selectbox(
        "Flow to inspect", flow_names, key="ra_mf_detail_flow",
        help="The execution summary of THIS flow: its own destinations, "
             "sources, transformations and output - never another flow's.")
    flow_state = (mf_state.get("flow_states") or {}).get(detail_flow)
    if flow_state is None or flow_state.get("run_state") == "idle":
        st.info(f"No execution of flow '{detail_flow}' in this session yet. "
                "Run it above to see its results.")
        return
    flow_view = describe_flow(raw_config, detail_flow)
    tab_result, tab_sources, tab_transforms, tab_output = st.tabs(
        ["Result", "Sources", "Transformations", "Output"])
    with tab_result:
        render_result_summary(flow_state)
    with tab_sources:
        render_sources(flow_state, flow_view)
    with tab_transforms:
        render_transforms(flow_state, flow_view)
    with tab_output:
        render_final_output(flow_state, flow_view)


# --------------------------------------------------------------------------- #
# Activity (current session ONLY - honest about what is not persisted)
# --------------------------------------------------------------------------- #
# The recording itself lives in ui.services.activity (shared with the
# execution completion path, so runs started on the Pipeline Overview are
# recorded immediately too); this page renders it and keeps calling the
# recorder on render as a safety net (recording is idempotent).


def render_activity_section() -> None:
    """Current-session activity: real entries only, honest empty state."""
    record_finished_runs()
    section_label("ACTIVITY - CURRENT SESSION")
    # The unavailable-history explanation is ALWAYS shown: it distinguishes
    # "history is not persisted" from "this session simply has no runs yet".
    st.info("SmartETL does not persist run history: there is no run "
            "database, history service or audit log. The entries below "
            "mirror ONLY the runs that finished in this browser session. "
            "Activity is limited to the current browser session: it is "
            "cleared when that session ends, when the application session "
            "resets, or when the active project changes.")
    entries = get_activity_state().get("entries") or []
    if not entries:
        st.caption("No runs recorded in this session yet. Start a run on "
                   "this page (or on the Pipeline Overview) and its result "
                   "will appear here - this session only.")
        return
    for entry in entries:
        _render_activity_entry(entry)


def _render_activity_entry(entry: dict) -> None:
    """One activity entry: status, counts, duration, errors - real only."""
    with st.container(border=True):
        head = st.columns([3, 2])
        head[0].markdown(f"**{_html.escape(str(entry['label']))}**")
        head[1].markdown(status_chip(str(entry["run_state"])),
                         unsafe_allow_html=True)
        caption = (f"Configuration `{_html.escape(str(entry['config']))}` - "
                   f"{describe_activity_times(entry)}")
        duration = entry.get("duration")
        if isinstance(duration, (int, float)):
            caption += f" - duration {duration:.3f} s"
        loaded = entry.get("loaded")
        if loaded is not None:
            caption += f" - {loaded} record(s) loaded"
        st.caption(caption)
        for flow in entry.get("flows") or []:
            line = (f"- Flow **{_html.escape(str(flow['flow']))}**: "
                    f"{_html.escape(str(flow['state']))}")
            if flow.get("loaded") is not None:
                line += f" - {flow['loaded']} record(s)"
            flow_started = flow.get("started_at")
            flow_finished = flow.get("finished_at")
            if flow_started and flow_finished:
                line += (f" - {_html.escape(str(flow_started))} to "
                         f"{_html.escape(str(flow_finished))}")
            st.markdown(line)
        for destination in entry.get("destinations") or []:
            line = (f"- Destination "
                    f"**{_html.escape(str(destination['destination']))}**: "
                    f"{_html.escape(str(destination['status']))}")
            if destination.get("records") is not None:
                line += f" - {destination['records']} record(s)"
            if destination.get("rolled_back"):
                line += " - rolled back"
            st.markdown(line)
        if entry.get("failed_stage") or entry.get("error") \
                or any(flow.get("error") for flow in entry.get("flows") or []):
            with st.expander("Failure details"):
                if entry.get("failed_stage"):
                    st.markdown(f"**Failed stage:** "
                                f"{_html.escape(str(entry['failed_stage']))}")
                if entry.get("error"):
                    st.error(_html.escape(str(entry["error"])))
                for flow in entry.get("flows") or []:
                    if flow.get("error"):
                        st.error(f"{_html.escape(str(flow['flow']))}: "
                                 f"{_html.escape(str(flow['error']))}")
        if entry.get("rolled_back"):
            st.warning("The failed load was rolled back - the destination "
                       "keeps its previous data.")
