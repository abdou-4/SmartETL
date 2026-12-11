"""Execution service for the interface: wraps ``etl.run`` with the
progress callback, applies events to the session state and renders
progress - there is no second ETL engine here.
"""

from __future__ import annotations

import html as _html
from datetime import datetime

import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)

from ui.services.activity import record_finished_runs

from ui.components.multiflow import (  # noqa: F401
    render_multi_flow_cards,
    render_multi_flow_metrics,
)

from ui.components.widgets import (  # noqa: F401
    render_flow_strip,
    render_metrics,
)

from ui.services.display import (  # noqa: F401
    describe_event,
    event_line,
    sanitize_error,
)

from ui.state import (  # noqa: F401
    ProgressCallback,
    _mark_in_progress_load_failed,
    _register_flows,
    apply_event,
    new_multi_flow_state,
    new_state,
)

import ui.state as _ui_state  # noqa: F401

def _now_stamp() -> str:
    """Wall-clock observation of a real run boundary (start or finish).

    Captured by the execution layer around the actual ``etl.run`` call -
    never derived, never fabricated: the engine reports durations, while
    these stamps answer WHEN a run started and finished.
    """
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def _progress_total_units(view: dict) -> int:
    """Number of terminal units emitted by the non-batch ETL path.

    Full mode emits: validation, one extraction per source, combination, one
    completion per transformation, and one completion per destination. There
    is no additional generic load-completion event.
    """
    targets = view.get("targets") or [view.get("target", {})]
    return (1 + len(view.get("sources") or []) + 1
            + len(view.get("transforms") or []) + len(targets))

def _progress_for_event(event: dict, view: dict, completed: set,
                        previous: float = 0.0) -> tuple[float, str]:
    """Return monotonic progress and truthful text for one ETL event.

    Batch events repeat extraction/transformation successes for each chunk,
    so batch progress is based only on the engine-reported batch counter and
    reserves the final 10% for destination commit and pipeline completion.
    When total batches are unknown, the bar stays in its initial indeterminate
    portion and the text reports actual records/batches without inventing a
    percentage.
    """
    stage = event.get("stage")
    status = event.get("status")
    batch_mode = bool(view.get("batch_enabled"))

    if stage == "retry":
        attempt = event.get("attempt")
        maximum = event.get("max_retries")
        description = str(event.get("description") or "operation")
        if attempt is not None and maximum is not None:
            label = f"Retrying {description} · attempt {attempt}/{maximum}"
        elif attempt is not None:
            label = f"Retrying {description} · attempt {attempt}"
        else:
            label = f"Retrying {description}"
        return previous, label

    if stage == "pipeline" and status in {"success", "partial_failure", "failed"}:
        if status == "partial_failure":
            return previous, "Execution finished with partial destination failure"
        if status == "failed":
            return previous, "Execution finished with destination failures"
        return 1.0, "Pipeline completed"

    if batch_mode:
        if stage == "validate" and status == "success":
            return max(previous, 0.05), "Configuration validated; preparing batches"
        if stage == "load" and event.get("batch") is not None:
            batch = event.get("batch")
            total = event.get("total_batches")
            records = event.get("records")
            if total is not None and int(total) > 0:
                value = 0.05 + 0.85 * min(max(int(batch or 0), 0) / int(total), 1.0)
                shown_batch = min(max(int(batch or 0), 0), int(total))
                label = f"Batch {shown_batch}/{total} processed"
            else:
                value = max(previous, 0.05)
                label = f"Processed batch {batch}; total batch count unavailable"
            if records is not None:
                label += f" · {records} transformed record(s)"
            return max(previous, min(value, 0.90)), label
        if stage == "load" and status == "success":
            return max(previous, 0.95), "Destination load committed; finalizing pipeline"
        if stage == "load" and status == "failed":
            return previous, "Destination load failed"
        return previous, "Processing batches" if previous >= 0.05 else "Pipeline starting"

    token = None
    if status == "success":
        if stage == "validate":
            token = ("validate",)
        elif stage == "extract" and not event.get("partial"):
            token = ("extract", str(event.get("source")))
        elif stage == "combine":
            token = ("combine",)
        elif stage == "transform":
            token = ("transform", str(event.get("index")))
        elif stage == "load":
            token = ("load", str(event.get("destination") or "legacy"))
    if token is not None:
        completed.add(token)
    total = max(_progress_total_units(view), 1)
    value = min(0.95 * len(completed) / total, 0.95)
    label = f"{len(completed)}/{total} execution steps completed"
    if status == "failed":
        label = f"Pipeline failed at: {describe_event(event)}"
    return max(previous, value), label

def execute_pipeline(emit: ProgressCallback, load_mode: str | None = None,
                     confirm_refresh: bool = False,
                     confirm_overwrite: bool = False,
                     flow: str | None = None) -> dict:
    """Run the existing ETL pipeline and forward its events to ``emit``.

    The interface reuses etl.run() directly - the same validation, extraction,
    transformation and loading code as the CLI - so both interfaces behave
    identically. The load mode and its confirmations come from the
    interface's mode selector, exactly like --load-mode / --confirm-refresh
    / --confirm-overwrite on the CLI.

    Phase D: ``flow`` selects ONE flow of a Multi-Flow configuration (the
    engine validates the name before anything executes); ``None`` runs
    every flow - or, for a legacy configuration, the pipeline exactly as
    before. There is no second execution implementation here.
    """
    etl.setup_logging()
    return etl.run(_ui_state.active_config_path(), progress=emit, load_mode=load_mode,
                   confirm_refresh=confirm_refresh,
                   confirm_overwrite=confirm_overwrite, flow=flow)

def run_pipeline_live(state: dict, view: dict, load_mode: str = "append",
                      confirm_refresh: bool = False,
                      confirm_overwrite: bool = False, metrics_slot=None,
                      empty_slot=None, strip_slot=None) -> None:
    """Execute the pipeline with live, event-driven visualization.

    Every UI update below is triggered by a real event from etl.run(); there
    are no delays and no simulated stages. On failure the failed stage stays
    red and the error is shown with its diagnostics. The live updates reuse
    the slots of the top-of-page overview when they are given, so the user
    sees the pipeline progress where they first looked at it.
    """
    state.clear()
    state.update(new_state())
    state["run_state"] = "running"
    configured_targets = view.get("targets") or [view.get("target", {})]
    state["expected_destinations"] = [
        str(target.get("name") or f"destination_{index + 1}")
        for index, target in enumerate(configured_targets)
    ]
    if metrics_slot is None:
        metrics_slot = st.empty()
    if empty_slot is None:
        empty_slot = st.empty()
    if strip_slot is None:
        strip_slot = st.empty()
    completed_units: set[tuple[str, ...]] = set()
    progress_value = 0.0

    empty_slot.empty()
    render_metrics(metrics_slot, state, view)
    strip_slot.markdown(render_flow_strip(state, view), unsafe_allow_html=True)

    progress_bar = st.progress(0.0, text="Pipeline starting...")

    def emit(event: dict) -> None:
        nonlocal progress_value
        apply_event(state, event)
        progress_value, progress_text = _progress_for_event(
            event, view, completed_units, progress_value)
        progress_bar.progress(progress_value, text=progress_text)
        strip_slot.markdown(render_flow_strip(state, view), unsafe_allow_html=True)
        render_metrics(metrics_slot, state, view)
        with log_slot:
            st.markdown(event_line(event), unsafe_allow_html=True)

    try:
        with st.status("Running the ETL pipeline...", expanded=True) as status_box:
            st.caption("Each line below is a real event from the pipeline "
                       "execution - nothing is simulated.")
            log_slot = st.container()
            # The run's REAL wall-clock boundaries wrap the actual
            # execution call - NOT the progress rendering around it.
            state["started_at"] = _now_stamp()
            summary = execute_pipeline(emit, load_mode=load_mode,
                                       confirm_refresh=confirm_refresh,
                                       confirm_overwrite=confirm_overwrite)
            state["finished_at"] = _now_stamp()
        # Phase 3.7: a multi-destination run returns a summary even when
        # destinations failed - the interface reports the truth: which
        # destinations succeeded (and stay committed) and which failed.
        overall = (summary or {}).get("overall_status") or "success"
        state["run_state"] = ("success" if overall == "success" else
                              "partial_failure" if overall == "partial_failure"
                              else "failed")
        state["summary"] = summary
        state["overall_status"] = overall
        if overall == "success":
            status_box.update(label="Pipeline completed successfully",
                              state="complete", expanded=False)
            progress_bar.progress(1.0,
                                  text=f"Pipeline completed in "
                                       f"{summary['duration']:.3f} s")
        elif overall == "partial_failure":
            status_box.update(label="Pipeline completed with a PARTIAL "
                                    "FAILURE", state="error", expanded=False)
            progress_bar.progress(progress_value,
                                  text=f"Partial failure: "
                                       f"{summary.get('destinations_succeeded', 0)}"
                                       f"/{summary.get('destinations_total', 0)} "
                                       f"destination(s) succeeded - see the "
                                       f"summary below")
        else:
            status_box.update(label="Pipeline FAILED for all destinations",
                              state="error", expanded=False)
            progress_bar.progress(progress_value,
                                  text="All destinations failed - see the "
                                       "summary below")
    except etl.ETLError as exc:
        # The execution call RAISED: capture the real finish time first.
        if state.get("finished_at") is None:
            state["finished_at"] = _now_stamp()
        status_box.update(label="Pipeline failed", state="error", expanded=True)
        state["run_state"] = "failed"
        state["error"] = sanitize_error(str(exc))
        _mark_in_progress_load_failed(state, exc)
        progress_bar.progress(progress_value,
                              text="Pipeline failed - see the error below")
    except Exception as exc:  # unexpected: keep diagnostics, never fake success
        if state.get("finished_at") is None:
            state["finished_at"] = _now_stamp()
        status_box.update(label="Pipeline failed", state="error", expanded=True)
        state["run_state"] = "failed"
        # Class name + normalized message: never a raw exception repr, which
        # can embed record values or connection strings.
        state["error"] = sanitize_error(
            f"Unexpected error ({type(exc).__name__}): {exc}")
        _mark_in_progress_load_failed(state, exc)
        if not state.get("failed_stage"):
            state["failed_stage"] = "Unexpected error"
        progress_bar.progress(progress_value,
                              text="Pipeline failed - see the error below")

    # The confirmation is consumed by the run it protected: the next refresh
    # execution must be confirmed again (plain key, not widget-backed).
    st.session_state["refresh_consumed"] = True
    # The run has reached a terminal outcome and its timestamps are
    # finalized (started/finished captured around the actual execution
    # call): record it in the session activity IMMEDIATELY (exactly once -
    # idempotent recorder), no matter which page started the run.
    record_finished_runs()

    # Refresh the live slots one last time so they show the final state.
    strip_slot.markdown(render_flow_strip(state, view), unsafe_allow_html=True)
    render_metrics(metrics_slot, state, view)
    empty_slot.empty()

def run_flows_live(mf_state: dict, raw_config: dict, flow_names: list[str],
                   flow: str | None = None, confirm_refresh: bool = False,
                   confirm_overwrite: bool = False, *, metrics_slot,
                   cards_slot, empty_slot) -> None:
    """Execute one flow (or all flows) with live, flow-scoped updates.

    Every UI update is driven by a REAL event from etl.run. Events carry a
    stable ``flow`` name (Phase C): each event updates ONLY its own flow's
    isolated state and card - a progress update for one flow can never
    update another flow's indicator. The overall progress is monotonic and
    reaches 100% only after every selected flow's destination committed or
    failed and the final aggregate event arrived.
    """
    selected = [flow] if flow is not None else list(flow_names)
    mf_state.clear()
    mf_state.update(new_multi_flow_state())
    mf_state["run_state"] = "running"
    _register_flows(mf_state, selected)

    empty_slot.empty()
    render_multi_flow_metrics(metrics_slot, mf_state, flow_names)
    render_multi_flow_cards(cards_slot, mf_state, raw_config, flow_names)

    progress_bar = st.progress(0.0, text="Flows starting...")
    total_units = len(selected)
    finished_units = 0

    def emit(event: dict) -> None:
        nonlocal finished_units
        flow_name = event.get("flow")
        if flow_name is not None and flow_name in mf_state["flow_states"]:
            # Per-flow event: routed to THIS flow's isolated state only.
            flow_state = mf_state["flow_states"][flow_name]
            apply_event(flow_state, event)
            info = mf_state["flow_meta"][flow_name]
            if info.get("started_at") is None:
                # Real observation of when THIS flow actually started.
                info["started_at"] = _now_stamp()
            info["state"] = "running"
            if event.get("stage") == "flow":
                info["state"] = str(event.get("status", "running"))
                if event.get("status") in {"success", "failed"}:
                    info["finished_at"] = _now_stamp()
                    info["duration"] = event.get("duration")
                    info["failed_stage"] = event.get("failed_stage")
                    info["error"] = (sanitize_error(event["error"])
                                     if event.get("error") else None)
                    finished_units += 1
            elif event.get("stage") == "pipeline":
                info["loaded"] = event.get("records")
                info["duration"] = event.get("duration")
        elif event.get("stage") == "pipeline" and event.get("flows"):
            # Final aggregate event of a Multi-Flow run (no flow key).
            for entry in event["flows"]:
                info = mf_state["flow_meta"].get(str(entry.get("flow")))
                if info is not None:
                    info["loaded"] = entry.get("loaded")
                    info["duration"] = entry.get("duration")
                    info["error"] = (sanitize_error(entry["error"])
                                     if entry.get("error") else None)
                    if entry.get("state") and info["state"] in {
                            "pending", None}:
                        info["state"] = str(entry["state"])
        progress_value = min(1.0, finished_units / total_units
                             if total_units else 1.0)
        progress_bar.progress(progress_value,
                              text=f"Flows finished: {finished_units}"
                                   f"/{total_units}")
        render_multi_flow_metrics(metrics_slot, mf_state, flow_names)
        render_multi_flow_cards(cards_slot, mf_state, raw_config, flow_names)
        with log_slot:
            label = (f"[{_html.escape(str(flow_name))}] "
                     if flow_name is not None else "")
            st.markdown(label + event_line(event), unsafe_allow_html=True)

    try:
        with st.status("Running the flows...", expanded=True) as status_box:
            st.caption("Each line below is a real event from the pipeline "
                       "execution, prefixed with its flow - nothing is "
                       "simulated.")
            log_slot = st.container()
            # The run's REAL wall-clock boundaries wrap the actual
            # execution call - NOT the progress rendering around it.
            mf_state["started_at"] = _now_stamp()
            summary = execute_pipeline(emit, load_mode=None,
                                       confirm_refresh=confirm_refresh,
                                       confirm_overwrite=confirm_overwrite,
                                       flow=flow)
            mf_state["finished_at"] = _now_stamp()
            # The engine's OWN per-flow timestamps are authoritative: copy
            # the actual started_at/finished_at values it reported in
            # summary["flows"] over the UI event observations (which stay
            # only as a fallback for flows the engine did not timestamp).
            # Values are preserved EXACTLY as returned - never reformatted,
            # never re-derived.
            for flow_result in (summary or {}).get("flows") or []:
                info = mf_state["flow_meta"].get(str(flow_result.get("flow")))
                if info is not None:
                    if flow_result.get("started_at"):
                        info["started_at"] = flow_result["started_at"]
                    if flow_result.get("finished_at"):
                        info["finished_at"] = flow_result["finished_at"]
        overall = (summary or {}).get("overall_status") or "success"
        mf_state["run_state"] = ("success" if overall == "success" else
                                 "partial_failure" if overall ==
                                 "partial_failure" else "failed")
        mf_state["summary"] = summary
        mf_state["overall_status"] = overall
        mf_state["duration"] = summary.get("duration")
        if overall == "success":
            status_box.update(label="All flows completed successfully",
                              state="complete", expanded=False)
            progress_bar.progress(1.0, text=f"All flows completed in "
                                            f"{summary['duration']:.3f} s")
        elif overall == "partial_failure":
            status_box.update(label="Flows completed with a PARTIAL FAILURE",
                              state="error", expanded=False)
            progress_bar.progress(1.0, text="Partial failure: some flows "
                                            "succeeded, some failed - see "
                                            "the cards above")
        else:
            status_box.update(label="All flows failed", state="error",
                              expanded=False)
            progress_bar.progress(1.0, text="Every flow failed - see the "
                                            "cards above")
    except etl.ETLError as exc:
        # The execution call RAISED: capture the real finish time first.
        if mf_state.get("finished_at") is None:
            mf_state["finished_at"] = _now_stamp()
        status_box.update(label="Flow execution failed", state="error",
                          expanded=True)
        mf_state["run_state"] = "failed"
        mf_state["error"] = sanitize_error(str(exc))
        _mark_running_flows_failed(mf_state, str(exc))
        progress_bar.progress(progress_value_placeholder(mf_state, selected),
                              text="Execution failed before completion - "
                                   "see the cards above")
    except Exception as exc:  # unexpected: keep diagnostics, never fake success
        if mf_state.get("finished_at") is None:
            mf_state["finished_at"] = _now_stamp()
        status_box.update(label="Flow execution failed", state="error",
                          expanded=True)
        mf_state["run_state"] = "failed"
        mf_state["error"] = sanitize_error(
            f"Unexpected error ({type(exc).__name__}): {exc}")
        _mark_running_flows_failed(mf_state, mf_state["error"])
        progress_bar.progress(progress_value_placeholder(mf_state, selected),
                              text="Execution failed - see the cards above")

    # The confirmation is consumed by the run it protected (shared with the
    # legacy run control: a new destructive run always needs a fresh tick).
    st.session_state["refresh_consumed"] = True
    # Terminal outcome reached and the run-level timestamps are finalized
    # (started/finished captured around the actual execution call; per-flow
    # timestamps taken from the engine's summary): record the run in the
    # session activity IMMEDIATELY (exactly once - idempotent recorder),
    # regardless of the page that started it.
    record_finished_runs()

    render_multi_flow_metrics(metrics_slot, mf_state, flow_names)
    render_multi_flow_cards(cards_slot, mf_state, raw_config, flow_names)
    empty_slot.empty()

def progress_value_placeholder(mf_state: dict, selected: list[str]) -> float:
    """Monotonic progress after an early failure (no flow ever faked)."""
    meta = mf_state.get("flow_meta") or {}
    finished = sum(1 for name in selected
                   if (meta.get(name) or {}).get("state")
                   in {"success", "failed"})
    return (finished / len(selected)) if selected else 1.0

def _mark_running_flows_failed(mf_state: dict, error: str) -> None:
    """A flow that was mid-flight when the run aborted is reported failed.

    Never overwritten to success; a flow that already committed keeps its
    committed result (there is no cross-flow transaction to undo it).
    """
    for name, info in (mf_state.get("flow_meta") or {}).items():
        if info.get("state") == "running" or info.get("started_at"):
            if info.get("state") not in {"success", "failed"}:
                info["state"] = "failed"
                info["error"] = error
