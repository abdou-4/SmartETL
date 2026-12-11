"""Reusable Multi-Flow components: per-flow metric cards, the Multi-Flow
overview and the Multi-Flow run control.
"""

from __future__ import annotations

import html as _html
import streamlit as st

from ui.components.widgets import (  # noqa: F401
    _on_confirmation_change,
    page_header,
    render_final_output,
    render_result_summary,
    render_sources,
    render_transforms,
    section_label,
    status_chip,
)

from ui.services.display import (  # noqa: F401
    LOAD_MODE_LABELS,
    _quality_rules_count,
    configured_flow_names,
    describe_flow,
    destructive_flow_targets,
)

from ui.state import (  # noqa: F401
    get_multi_flow_state,
    new_state,
)

import ui.state as _ui_state  # noqa: F401

def render_multi_flow_metrics(slot, mf_state: dict,
                              flow_names: list[str]) -> None:
    """Aggregate metric row of the flow dashboard (truthful, per run)."""
    meta = mf_state.get("flow_meta") or {}
    counts = {"success": 0, "failed": 0, "running": 0, "pending": 0}
    for name in flow_names:
        counts[(meta.get(name) or {}).get("state", "pending")] += 1
    row = slot.columns(5)
    overall = mf_state.get("overall_status")
    label = ("Not run yet" if mf_state["run_state"] == "idle"
             else "Running..." if mf_state["run_state"] == "running"
             else {"success": "Success", "failed": "Failed",
                   "partial_failure": "Partial failure"}
             .get(overall, mf_state["run_state"]))
    row[0].metric("Pipeline status", label)
    row[1].metric("Flows", str(len(flow_names)))
    row[2].metric("Succeeded", str(counts["success"]))
    row[3].metric("Failed", str(counts["failed"]))
    summary = mf_state.get("summary")
    duration = mf_state.get("duration")
    if summary is not None and duration is not None:
        row[4].metric("Total loaded",
                      str(summary.get("loaded", "-")))
        row[4].metric("Duration", f"{duration:.3f} s")
    else:
        row[4].metric("Duration",
                      "running" if mf_state["run_state"] == "running" else "-")

def render_multi_flow_cards(container, mf_state: dict, raw_config: dict,
                            flow_names: list[str]) -> None:
    """One card per flow: its own status, counts, destinations and errors.

    Every value comes from that flow's OWN state (its isolated event
    stream) - a progress update for one flow can never update another
    flow's card.
    """
    meta = mf_state.get("flow_meta") or {}
    flow_states = mf_state.get("flow_states") or {}
    with container:
        for flow_name in flow_names:
            info = meta.get(flow_name) or {}
            state_entry = flow_states.get(flow_name) or new_state()
            flow_view = describe_flow(raw_config, flow_name)
            targets = (flow_view.get("targets")
                       or [flow_view.get("target", {})])
            destination_text = ", ".join(
                f"{target.get('name', 'destination')}"
                f" ({LOAD_MODE_LABELS.get(str(target.get('mode', 'append')),
                                          str(target.get('mode', 'append')))})"
                for target in targets)
            quality = _quality_rules_count(raw_config)
            with st.container(border=True):
                head = st.columns([3, 2])
                head[0].markdown(
                    f"**{_html.escape(flow_name)}**")
                head[1].markdown(status_chip(
                    str(info.get("state", "pending"))),
                    unsafe_allow_html=True)
                cols = st.columns(5)
                sources = state_entry.get("sources") or {}
                loaded = (info.get("loaded")
                          if info.get("loaded") is not None else "-")
                cols[0].metric("Sources",
                               f"{len(sources)}/{len(flow_view['sources'])}")
                cols[1].metric("Transformations",
                               str(len(flow_view["transforms"])))
                cols[2].metric("Destinations", destination_text
                               if len(targets) == 1
                               else f"{len(targets)}")
                cols[3].metric("Records loaded", str(loaded))
                duration = info.get("duration")
                cols[4].metric("Duration",
                               f"{duration:.3f} s"
                               if duration is not None else "-")
                if quality:
                    st.caption(f"Project quality rules configured: {quality}"
                               " (quality rules are project-level and apply "
                               "to every flow).")
                else:
                    st.caption("No project quality rules configured.")
                destinations = state_entry.get("destinations") or {}
                if destinations:
                    rows = []
                    for name, entry in destinations.items():
                        rows.append(f"- **{_html.escape(str(name))}**: "
                                    f"{_html.escape(str(entry.get('status',
                                        'pending')))}"
                                    + (f" - {entry.get('records', 0)} "
                                       f"record(s)"
                                       if entry.get("records") is not None
                                       else ""))
                    st.markdown("\n".join(rows))
                if info.get("failed_stage") or info.get("error"):
                    with st.expander("Failure details"):
                        if info.get("failed_stage"):
                            st.markdown(f"**Failed stage:** "
                                        f"{_html.escape(str(info['failed_stage']))}")
                        if info.get("error"):
                            st.error(_html.escape(str(info["error"])))
                if info.get("state") == "running":
                    st.caption("Extracting, transforming and loading - the "
                               "chip turns success/failed only after this "
                               "flow's destinations committed or failed.")

def render_multi_flow_overview(raw_config: dict) -> None:
    """Pipeline Overview for a Multi-Flow configuration (Phase D).

    Dashboard (one card per flow, aggregate counts) + three real actions,
    all going through the Phase C orchestrator (execute_pipeline -> etl.run):
    run every flow, run ONE selected flow, view one flow's details. The
    destructive confirmations are scoped to exactly the flows about to run.
    """
    flow_names = configured_flow_names(raw_config)
    pipeline_name = str((raw_config.get("pipeline") or {})
                        .get("name", "(unnamed)"))
    mf_state = get_multi_flow_state()

    page_header(
        "SmartETL",
        f"Pipeline `{pipeline_name}` - {len(flow_names)} flow(s) - "
        f"configuration `{_ui_state.active_config_path().name}`")

    metrics_slot = st.empty()
    cards_slot = st.container()
    empty_slot = st.empty()
    render_multi_flow_metrics(metrics_slot, mf_state, flow_names)
    render_multi_flow_cards(cards_slot, mf_state, raw_config, flow_names)
    if mf_state["run_state"] == "idle":
        empty_slot.caption("No execution yet. Run all flows or one selected "
                           "flow to see the results.")

    # ---- Run panel -------------------------------------------------------- #
    with st.container(border=True):
        render_multi_flow_run_control(mf_state, raw_config, flow_names,
                                      metrics_slot=metrics_slot,
                                      cards_slot=cards_slot,
                                      empty_slot=empty_slot)

    # ---- Per-flow details ------------------------------------------------- #
    section_label("FLOW DETAILS")
    detail_flow = st.selectbox(
        "Flow to inspect", flow_names, key="mf_detail_flow",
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

def render_multi_flow_run_control(mf_state: dict, raw_config: dict,
                                  flow_names: list[str], *,
                                  metrics_slot, cards_slot, empty_slot,
                                  ) -> None:
    """Run all / run one selected flow, with flow-scoped confirmations.

    The destructive confirmations are enumerated from the CONFIGURED modes
    of exactly the selected flows: running ONE flow only ever asks for
    (and changes) that flow's own confirmations. Each flow uses its own
    configured loading mode - there is no global mode override here.
    """
    from ui.services.execution import run_flows_live  # lazy import: breaks an import cycle
    section_label("RUN CONTROL")

    # ---- Run EVERY flow -------------------------------------------------- #
    all_destructive = destructive_flow_targets(raw_config, flow_names)
    all_confirmed = True
    if all_destructive:
        st.warning("Some configured flows use a destructive loading mode "
                   "(refresh/overwrite). Confirm every affected "
                   "flow/destination below before Run all flows is enabled.")
        for entry in all_destructive:
            verb = "refresh" if entry["mode"] == "refresh" else "overwrite"
            st.markdown(f"- Flow **{_html.escape(entry['flow'])}** - "
                        f"destination **{_html.escape(entry['destination'])}** "
                        f"({verb} of `{_html.escape(str(entry['subject']))}`)")
            ticked = st.checkbox(
                f"I confirm the {verb} of `{entry['subject']}` "
                f"(flow {entry['flow']}, destination {entry['destination']})",
                key=f"mf_refresh_confirmed_all_{entry['flow']}_"
                    f"{entry['destination']}",
                on_change=_on_confirmation_change)
            if not (ticked and not st.session_state.get("refresh_consumed",
                                                        False)):
                all_confirmed = False
    else:
        st.caption("No configured flow uses a destructive loading mode "
                   "(refresh/overwrite) - Run all flows needs no "
                   "confirmation.")
    clicked_all = st.button("Run all flows", type="primary",
                            use_container_width=True,
                            disabled=not all_confirmed)
    st.caption("Runs every configured flow SEQUENTIALLY (configured order) "
               "through the Phase C orchestrator. Each flow uses its own "
               "configured loading mode, batch and incremental settings; "
               "one flow's failure does not stop the others.")
    if clicked_all:
        if not all_confirmed:
            st.error("Every destructive flow/destination must be confirmed "
                     "above before running all flows. Nothing was executed.")
            return
        run_flows_live(mf_state, raw_config, flow_names, flow=None,
                       confirm_refresh=True, confirm_overwrite=True,
                       metrics_slot=metrics_slot, cards_slot=cards_slot,
                       empty_slot=empty_slot)
        return

    st.divider()

    # ---- Run ONE selected flow ------------------------------------------- #
    selected = st.selectbox("Flow to run", flow_names,
                            key="mf_run_flow_selection",
                            help="Only THIS flow executes; the other flows' "
                                 "destinations, states and results are not "
                                 "touched.")
    own_destructive = destructive_flow_targets(raw_config, [selected])
    own_confirmed = True
    if own_destructive:
        for entry in own_destructive:
            verb = "refresh" if entry["mode"] == "refresh" else "overwrite"
            st.warning(f"Flow **{selected}** - destination "
                       f"**{entry['destination']}** runs in {verb.upper()} "
                       f"mode: `{entry['subject']}` will be replaced. "
                       f"Confirm below to enable the button.")
            ticked = st.checkbox(
                f"I confirm the {verb} of `{entry['subject']}` "
                f"(destination {entry['destination']})",
                key=f"mf_refresh_confirmed_one_{entry['destination']}",
                on_change=_on_confirmation_change)
            if not (ticked and not st.session_state.get("refresh_consumed",
                                                        False)):
                own_confirmed = False
    clicked_one = st.button(f"Run flow '{selected}'", type="secondary",
                            use_container_width=True,
                            disabled=not own_confirmed)
    st.caption("Runs exactly this flow through the same orchestrator as "
               "Run all flows - no other flow is started, confirmed or "
               "touched.")
    if clicked_one:
        if not own_confirmed:
            st.error("The destructive destination of this flow must be "
                     "confirmed above first. Nothing was executed.")
            return
        run_flows_live(mf_state, raw_config, flow_names, flow=selected,
                       confirm_refresh=True, confirm_overwrite=True,
                       metrics_slot=metrics_slot, cards_slot=cards_slot,
                       empty_slot=empty_slot)
