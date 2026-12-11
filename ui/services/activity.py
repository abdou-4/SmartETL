"""Session-activity recording (Phase 4 Stage 5 follow-up).

This module owns the recording of finished runs into the current-session
activity, so EVERY execution entry point can record terminal results
IMMEDIATELY when the run completes - not only when the Runs & Activity
page happens to render next. ``ui.services.execution`` (the ONE shared
execution layer used by the Pipeline Overview and the Runs & Activity
page alike) calls :func:`record_finished_runs` at the end of a run;
``ui.pages.runs_activity`` re-exports it for its Activity section.

There is deliberately NO persistence here: SmartETL has no run-history
database, history service or audit log. Entries are plain-value snapshots
of what the engine actually reported, kept in the session state only
(``ra_activity``, a configuration-dependent key - a project switch drops
them with the rest of the project context).

Import discipline: this module must depend ONLY on ``ui.state`` - never
on pages or run-control components - so the execution service can call
it without creating an import cycle.
"""

from __future__ import annotations

import html as _html
from datetime import datetime

from ui.state import (
    get_activity_state,
    get_multi_flow_state,
    get_state,
)

import ui.state as _ui_state

# The activity list is bounded: a long session cannot grow it without end.
MAX_ACTIVITY_ENTRIES = 20

_TERMINAL_RUN_STATES = {"success", "partial_failure", "failed"}


def config_label() -> str:
    """Human-readable label of the ACTIVE configuration (no import of
    ui.app - the recorder must not create an import cycle)."""
    path = _ui_state.active_config_path()
    try:
        return path.relative_to(_ui_state.PROJECT_ROOT).as_posix()
    except ValueError:
        return str(path)


def record_finished_runs() -> None:
    """Copy the terminal results of finished runs into the session activity.

    Called at the shared execution completion path (the end of
    ``run_pipeline_live`` / ``run_flows_live`` in ``ui.services.execution``),
    so a run is recorded IMMEDIATELY when it finishes - no matter whether
    it was started on the Pipeline Overview or on the Runs & Activity
    page. The Activity section keeps calling it on render as a safety
    net; recording is IDEMPOTENT either way: the guard flag lives INSIDE
    the run state and disappears with the fresh state of the next run, so
    every completed run is recorded exactly once. Nothing is recorded
    while merely rendering: only a state in a terminal outcome (success /
    partial failure / failed) that was not recorded yet produces an
    entry. Only values the engine actually reported are copied - the
    state objects are cleared/reused by the next run, so the entry must
    own its values.
    """
    for kind, state in (("pipeline", get_state()),
                        ("flows", get_multi_flow_state())):
        if state.get("run_state") not in _TERMINAL_RUN_STATES:
            continue
        if state.get("activity_recorded"):
            continue
        state["activity_recorded"] = True
        entries = get_activity_state().setdefault("entries", [])
        entries.insert(0, _activity_entry(kind, state))
        del entries[MAX_ACTIVITY_ENTRIES:]


def _activity_entry(kind: str, state: dict) -> dict:
    """One bounded, plain-value snapshot of a finished run (no references
    into the live state - the next run clears and reuses that state).

    Timestamps are the REAL observations the execution layer made: the
    run's actual start and finish wall-clock times are captured by
    ``ui.services.execution`` around ``etl.run`` and copied here verbatim
    (never fabricated, never re-derived). ``recorded_at`` stays as the
    moment the snapshot was taken.
    """
    duration = state.get("duration")
    started_at = state.get("started_at")
    finished_at = state.get("finished_at")
    if kind == "flows":
        meta = state.get("flow_meta") or {}
        selected = [str(name) for name in
                    (state.get("flow_order") or list(meta))]
        label = (f"Flow '{selected[0]}'" if len(selected) == 1
                 else f"All flows ({len(selected)})")
        flows = []
        for name in selected:
            info = meta.get(name) or {}
            flows.append({"flow": name,
                          "state": str(info.get("state", "unknown")),
                          "loaded": info.get("loaded"),
                          "duration": info.get("duration"),
                          "started_at": info.get("started_at"),
                          "finished_at": info.get("finished_at"),
                          "error": info.get("error")})
        loaded = (state.get("summary") or {}).get("loaded")
        destinations = None
        rolled_back = None
    else:
        label = "Single-pipeline run"
        destinations = []
        total = 0
        for name, entry in (state.get("destinations") or {}).items():
            destinations.append({
                "destination": str(name),
                "status": str(entry.get("status", "pending")),
                "records": entry.get("records"),
                "mode": entry.get("mode"),
                "rolled_back": bool(entry.get("rolled_back")),
                "error": entry.get("error")})
            if entry.get("records") is not None:
                total += entry["records"]
        loaded = (total if state.get("destinations")
                  else (state.get("load") or {}).get("records"))
        flows = None
        rolled_back = (bool(state["rolled_back"])
                       if state.get("rolled_back") is not None else None)
    return {
        "recorded_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "started_at": started_at,
        "finished_at": finished_at,
        "kind": kind,
        "label": label,
        "config": config_label(),
        "run_state": str(state.get("run_state")),
        "overall_status": state.get("overall_status"),
        "duration": duration,
        "loaded": loaded,
        "failed_stage": state.get("failed_stage"),
        "error": state.get("error"),
        "rolled_back": rolled_back,
        "flows": flows,
        "destinations": destinations,
    }


def describe_activity_times(entry: dict) -> str:
    """The real start/finish times of a recorded run, for display.

    Shows the actual run start and finish wall-clock observations; falls
    back to the recording time only when an entry predates the timestamp
    capture (defensive - entries made by this version always carry both).
    """
    started = entry.get("started_at")
    finished = entry.get("finished_at")
    if started and finished:
        return f"started {_html.escape(str(started))} - " \
               f"finished {_html.escape(str(finished))}"
    return (f"recorded {_html.escape(str(entry.get('recorded_at', '')))}")
