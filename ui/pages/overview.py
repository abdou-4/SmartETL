"""Pipeline Overview page: configuration description, run controls,
live progress and results for the legacy single pipeline.
"""

from __future__ import annotations

import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)

from ui.components.multiflow import (  # noqa: F401
    render_multi_flow_overview,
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
)

from ui.services.display import (  # noqa: F401
    describe_config,
    is_multi_flow,
    sanitize_error,
)

from ui.state import (  # noqa: F401
    get_state,
)

import ui.state as _ui_state  # noqa: F401

def render_overview_page() -> None:
    """Main page: header, key numbers, flow, run panel, then detail tabs."""
    # The interface renders the raw YAML configuration (no DSN, no environment
    # variable needed to display it) and validates it again at execution time.
    try:
        raw_config = etl.load_config(_ui_state.active_config_path())
    except etl.ConfigError as exc:
        page_header("SmartETL", "Visual data integration pipeline")
        config_read_error(exc)
        st.stop()

    # Phase D: a Multi-Flow configuration gets the flow dashboard; a legacy
    # pipeline keeps the EXACT historical page (its one implicit flow).
    if is_multi_flow(raw_config):
        render_multi_flow_overview(raw_config)
        return

    view = describe_config(raw_config)

    state = get_state()

    page_header(
        "SmartETL",
        f"Pipeline `{view['name']}` · configuration `{_ui_state.active_config_path().name}` · "
        "batch, incremental and Upsert supported")

    # ---- Key numbers and live flow (both update during execution) ----------- #
    metrics_slot = st.empty()
    render_metrics(metrics_slot, state, view)
    strip_slot = st.empty()
    strip_slot.markdown(render_flow_strip(state, view), unsafe_allow_html=True)
    empty_slot = st.empty()
    if state["run_state"] == "idle":
        empty_slot.caption("No execution yet. Run your pipeline to see the "
                           "results.")

    # ---- Run panel -------------------------------------------------------- #
    with st.container(border=True):
        render_run_control(state, view, metrics_slot=metrics_slot,
                           empty_slot=empty_slot, strip_slot=strip_slot)

    # ---- Detail tabs ------------------------------------------------------ #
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
