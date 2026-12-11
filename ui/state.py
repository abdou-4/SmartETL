"""Streamlit session state: the pipeline, Multi-Flow, quality, AI
quality, mapping and transformation state objects, kept in
``st.session_state`` so they survive Streamlit reruns. Also owns the
default configuration path (``CONFIG_PATH``) and the ACTIVE project
context (``active_config_path``). No rendering here.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)

from ui.services.display import (  # noqa: F401
    describe_event,
    sanitize_error,
)

from ui.theme import (  # noqa: F401
    _status_class,
)

# Make etl.py (project root) importable no matter where streamlit is started
# from, then reuse the existing pipeline - there is no second ETL engine here.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

CONFIG_PATH = PROJECT_ROOT / "config.yaml"  # default configuration

# Session key of an explicitly selected configuration. Stage 1 only defines
# the key and its state-isolation contract; the selection UI arrives with
# the project-selection stage. No production code writes it yet.
ACTIVE_CONFIG_KEY = "active_config_path"

# Configuration-dependent session state. Everything below belongs to ONE
# configuration/project: when the active configuration changes, these keys
# MUST be dropped so a run, report, proposal or decision of project A can
# never be reused against project B. Per-flow variants use the
# "<key>::flow::<name>" suffix (see get_quality_state and friends).
STATE_KEY = "pipeline_state"
CONFIG_DEPENDENT_STATE_KEYS = (
    "pipeline_state",      # single-pipeline run state (STATE_KEY)
    "multi_flow_state",    # Multi-Flow run state (MF_STATE_KEY)
    "quality_state",      # Data Quality reports (+ ::flow:: variants)
    "aqa_state",           # AI quality assistant
    "asm_state",           # AI Schema Mapping (+ ::flow:: variants)
    "ata_state",           # AI Transformation Assistant (+ ::flow::)
    "ra_activity",         # Runs & Activity current-session log (Stage 5)
)

# Configuration-dependent state that comes in OPEN-ENDED families rather
# than a fixed set of base keys: every key starting with one of these
# prefixes is dropped when the project context changes.
#
# "fe_" is the WHOLE Flow Editor namespace (Phase 4 Stage 4, mirrored by
# flow_editor.EDITOR_STATE_PREFIX): the per-flow transformation drafts
# ("fe_transform_draft::<config-identity>_<flow>"), the flow selection
# ("fe_flow_selection") and every flow-dependent widget key
# ("fe_step_*", "fe_add_step_*", "fe_exec_*", "fe_transforms_*", ...).
# Clearing the namespace guarantees an unsaved draft or widget value of
# project A can never appear in project B - not even when both projects
# contain a flow with the same name (Stage 4 follow-up C2).
CONFIG_DEPENDENT_STATE_KEY_PREFIXES = (
    "fe_",                   # the whole Flow Editor namespace (drafts,
)                            # selection and flow-dependent widget state)


def active_config_path() -> Path:
    """The configuration file the interface works on RIGHT NOW.

    Resolution order:

    1. an explicit session selection (``ACTIVE_CONFIG_KEY``; Stage 2 adds
       the selection UI - the key already isolates state today);
    2. the ``CONFIG_PATH`` module attribute - the ESTABLISHED compatibility
       patch point (``app.CONFIG_PATH = ...`` is forwarded to this module
       attribute by the facade, and many tests patch it);
    3. implicitly: the default root ``config.yaml`` (item 2's initial
       value).

    Services and pages call THIS function instead of reading the
    ``CONFIG_PATH`` attribute directly, so both the future session
    selection and the historical patch point keep working unchanged.
    """
    selected = st.session_state.get(ACTIVE_CONFIG_KEY)
    if selected:
        return Path(selected)
    return Path(CONFIG_PATH)


def reset_project_context() -> None:
    """Drop every configuration-dependent session state key.

    Includes the per-flow variants (``<key>::flow::<name>``) AND the whole
    Flow Editor namespace (``fe_``: transformation drafts, flow selection
    and flow-dependent widget state - follow-up C2), so an unsaved Flow
    Editor draft of project A can never appear in project B. Lazy
    accessors (``get_state`` & co.) recreate fresh state on the next
    visit, so nothing else needs to be restored here.
    """
    for key in list(st.session_state.keys()):
        if any(key == base or key.startswith(f"{base}::flow::")
               for base in CONFIG_DEPENDENT_STATE_KEYS) \
                or any(key.startswith(prefix) for prefix
                       in CONFIG_DEPENDENT_STATE_KEY_PREFIXES):
            del st.session_state[key]


def set_active_config_path(path: str | Path) -> None:
    """Explicitly switch the active configuration (Stage 2 entry point).

    Stores the resolved path in the session and clears ALL
    configuration-dependent UI state, so switching a project can never
    reuse the previous project's run, quality or AI-assistant state.
    Opening/validating the configuration is NOT done here - the selection
    stage owns that workflow.
    """
    st.session_state[ACTIVE_CONFIG_KEY] = str(Path(path).resolve())
    reset_project_context()


ProgressCallback = Callable[[dict], None]

def new_state() -> dict:
    """State of the pipeline as seen by the interface, before any execution."""
    return {
        "run_state": "idle",        # idle | running | success | partial_failure | failed
        "summary": None,            # etl.run() result, including partial failures
        "error": None,              # sanitized error text after a failure
        "failed_stage": None,       # human-readable label of the failed stage
        "rolled_back": None,        # True when a failed refresh rolled back
        "validate": "pending",
        "sources": {},              # source name -> {status, records}
        "combine": "pending",
        "combine_records": None,
        "steps": {},                # step index -> {status, records, name}
        "load": {"status": "pending", "records": None, "mode": None,
                 "refresh": None, "batch": None, "total_batches": None,
                 "processed": None, "extracted": None, "inserted": None,
                 "updated": None, "removed": None, "committed": None,
                 "table": None, "file": None},
        "expected_destinations": [],
        # Phase 3.7: per-destination fan-out state. One entry per configured
        # destination, filled ONLY by real pipeline events.
        "destinations": {},         # destination name -> {status, records, ...}
        "overall_status": None,     # success | partial_failure | failed
        "retries": 0,               # transient failures recovered so far
        "duration": None,
        # Real wall-clock observations of the run boundaries, captured by
        # the execution layer around the actual etl.run call (Stage 5
        # follow-up). None while idle - never fabricated.
        "started_at": None,
        "finished_at": None,
    }

def get_state() -> dict:
    """Return the session state, creating it on the first visit."""
    if STATE_KEY not in st.session_state:
        st.session_state[STATE_KEY] = new_state()
    return st.session_state[STATE_KEY]

def _sync_load_from_destinations(state: dict) -> None:
    """Derive the visible load status from actual destination outcomes.

    A legacy single target and a one-entry ``targets`` list both expose the
    destination event through the historical ``state['load']`` fields. For
    fan-out, the aggregate remains running until every configured target has
    reported a terminal outcome; partial success is never rendered as full
    success.
    """
    destinations = state.get("destinations") or {}
    expected = [str(name) for name in state.get("expected_destinations") or []]
    names = expected or list(destinations)
    if not names:
        return

    entries = [destinations.get(name, {"status": "pending"}) for name in names]
    statuses = [_status_class(entry.get("status")) for entry in entries]
    load = state.setdefault("load", {})

    if len(entries) == 1:
        entry = entries[0]
        for key in ("status", "records", "mode", "refresh", "inserted",
                    "updated", "removed", "committed", "table", "file",
                    "rolled_back", "error", "duration"):
            if key in entry:
                load[key] = entry[key]
        if "rolled_back" in entry:
            state["rolled_back"] = bool(entry["rolled_back"])
        return

    success_count = sum(status == "success" for status in statuses)
    failed_count = sum(status == "failed" for status in statuses)
    terminal_count = success_count + failed_count
    if terminal_count < len(names):
        aggregate = "running" if terminal_count or "running" in statuses else "pending"
    elif failed_count and success_count:
        aggregate = "partial_failure"
    elif failed_count:
        aggregate = "failed"
    elif success_count == len(names):
        aggregate = "success"
    else:
        aggregate = "pending"

    load["status"] = aggregate
    known_records = [entry.get("records") for entry, status in zip(entries, statuses)
                     if status == "success" and entry.get("records") is not None]
    load["records"] = sum(known_records) if known_records else None
    modes = {entry.get("mode") for entry in entries if entry.get("mode")}
    load["mode"] = next(iter(modes)) if len(modes) == 1 else (
        "multiple" if modes else load.get("mode"))

def apply_event(state: dict, event: dict) -> None:
    """Fold one pipeline event (from the etl.run progress callback) into state.

    A stage is only marked 'success' when the event says so - the interface
    never invents a status the pipeline did not report. Phase 3.4: retry
    events are counted, and batch progress (current batch, total when known,
    records processed) is folded into the load entry - only values the
    pipeline actually reported, never fabricated ones.
    """
    stage = event.get("stage")
    status = event.get("status", "running")

    if stage == "validate":
        state["validate"] = status
    elif stage == "retry":
        try:
            state["retries"] = max(int(event.get("attempt") or 0),
                                   int(state.get("retries") or 0))
        except (TypeError, ValueError):
            pass
    elif stage == "extract":
        entry = state["sources"].setdefault(
            str(event.get("source")), {"status": "pending", "records": None})
        entry["status"] = status
        if status == "success":
            entry["records"] = event.get("records")
    elif stage == "combine":
        state["combine"] = status
        if status == "success":
            state["combine_records"] = event.get("records")
    elif stage == "transform":
        try:
            index = int(event.get("index"))
        except (TypeError, ValueError):
            index = 0
        entry = state["steps"].setdefault(index, {"status": "pending",
                                                  "records": None, "name": ""})
        entry["status"] = status
        entry["name"] = str(event.get("name", entry["name"]))
        if status == "success":
            entry["records"] = event.get("records")
    elif stage == "load":
        if event.get("destination") is not None:
            # Phase 3.7: a per-destination fan-out event. Every destination
            # gets its OWN entry - a failed destination never changes the
            # state of another one.
            entry = state["destinations"].setdefault(
                str(event["destination"]),
                {"status": "pending", "records": None, "mode": None,
                 "inserted": None, "updated": None, "removed": None,
                 "refresh": None, "error": None, "committed": None,
                 "rolled_back": False, "duration": None, "table": None,
                 "file": None, "type": None})
            entry["status"] = status
            entry["mode"] = event.get("mode", entry.get("mode"))
            entry["table"] = event.get("table", entry.get("table"))
            entry["file"] = event.get("file", entry.get("file"))
            entry["type"] = event.get("destination_type", entry.get("type"))
            if status == "success":
                entry["records"] = event.get("records")
                entry["inserted"] = event.get("inserted")
                entry["updated"] = event.get("updated")
                entry["removed"] = event.get("records_removed")
                entry["committed"] = event.get("committed")
                if event.get("before") is not None:
                    entry["refresh"] = {key: event[key] for key in
                                        ("before", "deleted", "inserted",
                                         "committed", "final_count")
                                        if key in event} or None
                entry["duration"] = event.get("duration_s", entry.get("duration"))
            elif status == "failed":
                raw_error = event.get("error")
                entry["error"] = sanitize_error(raw_error) if raw_error else None
                entry["rolled_back"] = bool(event.get("rolled_back"))
        else:
            load = state["load"]
            load["status"] = status
            load["mode"] = event.get("mode", load.get("mode"))
            # Phase 3.4 batch progress: only real values are stored.
            if event.get("batch") is not None:
                load["batch"] = event.get("batch")
                load["total_batches"] = event.get("total_batches")
                load["processed"] = event.get("records")
                load["extracted"] = event.get("extracted")
            if status == "success":
                load["records"] = event.get("records")
                load["batches"] = event.get("batches")
                load["inserted"] = event.get("inserted")
                load["updated"] = event.get("updated")
                load["refresh"] = {key: event[key] for key in
                                   ("before", "deleted", "inserted",
                                    "committed", "final_count")
                                   if key in event} or None
            elif status == "failed":
                state["rolled_back"] = bool(event.get("rolled_back"))
        if event.get("destination") is not None:
            _sync_load_from_destinations(state)

    if stage == "pipeline":
        # Phase 3.7: the final pipeline event carries the overall status and
        # the complete per-destination result list (only real values).
        if event.get("overall_status"):
            state["overall_status"] = event["overall_status"]
        if event.get("destinations") is not None:
            # Authoritative final per-destination results (durations,
            # transaction outcomes) - they replace the incremental event
            # state without inventing anything.
            for result in event["destinations"]:
                entry = state["destinations"].setdefault(
                    str(result.get("name")),
                    {"status": "pending", "records": None, "mode": None,
                     "inserted": None, "updated": None, "removed": None,
                     "refresh": None, "error": None, "committed": None,
                     "rolled_back": False, "duration": None, "table": None,
                     "file": None, "type": None})
                entry["status"] = result.get("status", entry["status"])
                entry["records"] = result.get("records_written",
                                               entry["records"])
                entry["inserted"] = result.get("records_inserted",
                                               entry["inserted"])
                entry["updated"] = result.get("records_updated",
                                              entry["updated"])
                entry["removed"] = result.get("records_removed",
                                              entry["removed"])
                entry["committed"] = result.get("committed",
                                                entry["committed"])
                entry["rolled_back"] = bool(result.get("rolled_back",
                                                       entry["rolled_back"]))
                raw_error = result.get("error")
                entry["error"] = (sanitize_error(raw_error) if raw_error
                                   else entry["error"])
                entry["duration"] = result.get("duration_s", entry["duration"])
                entry["mode"] = result.get("mode", entry["mode"])
                entry["table"] = result.get("table", entry["table"])
                entry["file"] = result.get("file", entry["file"])
                entry["type"] = result.get("type", entry["type"])
                details = result.get("details")
                if isinstance(details, dict) and details:
                    entry["refresh"] = details if result.get("mode") == "refresh" else entry.get("refresh")
            _sync_load_from_destinations(state)
        if status in {"success", "partial_failure", "failed"}:
            state["duration"] = event.get("duration")

    if status == "running":
        state["run_state"] = "running"
        state["failed_stage"] = None
        state["rolled_back"] = None
    elif status in {"failed", "partial_failure"}:
        state["run_state"] = status
        state["failed_stage"] = describe_event(event)
    elif stage == "pipeline" and status == "success":
        # Only the terminal pipeline event can mark the complete run as
        # successful. A successful extraction/load event must not do so.
        state["run_state"] = "success"
        state["overall_status"] = event.get("overall_status") or "success"
        state["failed_stage"] = None
        state["error"] = None
        state["rolled_back"] = None

def _mark_in_progress_load_failed(state: dict, error: Any) -> bool:
    """Close a load stage when a streaming/batch exception bypasses its event.

    Full-mode destination loads emit explicit failed events. In batch mode,
    extraction/transformation happens inside the destination's streaming load
    call; an exception can therefore unwind the connector without a terminal
    load callback. Only convert a load that is still running, never a pending
    load or one that has already committed.
    """
    load = state.get("load") or {}
    if load.get("status") != "running":
        return False

    message = sanitize_error(error)
    # Batch mode saves its watermark AFTER the destination transaction has
    # committed but emits the final load-success event only after that save.
    # A StateStoreError explicitly reports this split outcome: the destination
    # is successful while pipeline finalization failed. Never label committed
    # destination data as a failed load or claim it was rolled back.
    if isinstance(error, etl.StateStoreError):
        load["status"] = "success"
        load["committed"] = True
        state["failed_stage"] = "Watermark persistence"
    else:
        load["status"] = "failed"
        state["failed_stage"] = (state.get("failed_stage")
                                 or "Loading / batch processing")
    load["error"] = message
    state["load"] = load
    state["run_state"] = "failed"
    return True

MF_STATE_KEY = "multi_flow_state"

def new_multi_flow_state() -> dict:
    """Aggregated state of a Multi-Flow run (per-flow states + metadata)."""
    return {"run_state": "idle", "summary": None, "error": None,
            "overall_status": None, "duration": None,
            "started_at": None, "finished_at": None,
            "flow_order": [], "flow_states": {}, "flow_meta": {}}

def get_multi_flow_state() -> dict:
    """Session state of the Multi-Flow overview (survives Streamlit reruns)."""
    if MF_STATE_KEY not in st.session_state:
        st.session_state[MF_STATE_KEY] = new_multi_flow_state()
    return st.session_state[MF_STATE_KEY]

RA_STATE_KEY = "ra_activity"

def new_activity_state() -> dict:
    """Current-session run activity of the Runs & Activity page (Stage 5).

    This is NOT a persistent history store: SmartETL has no run-history
    database. ``entries`` only mirrors the runs that finished during the
    CURRENT browser session (newest first) and is configuration-dependent
    state - a project switch drops it with everything else, so the
    activity of project A can never be shown for project B.
    """
    return {"entries": []}

def get_activity_state() -> dict:
    """Session activity state (survives Streamlit reruns, never a project
    switch - it is part of CONFIG_DEPENDENT_STATE_KEYS)."""
    if RA_STATE_KEY not in st.session_state:
        st.session_state[RA_STATE_KEY] = new_activity_state()
    return st.session_state[RA_STATE_KEY]

def _register_flows(mf_state: dict, flow_names: list[str]) -> None:
    """One fresh, isolated state per selected flow (pending until it runs)."""
    mf_state["flow_order"] = list(flow_names)
    mf_state["flow_states"] = {name: new_state() for name in flow_names}
    mf_state["flow_meta"] = {
        name: {"state": "pending", "started_at": None, "finished_at": None,
               "duration": None, "failed_stage": None, "error": None,
               "loaded": None, "overall_status": None}
        for name in flow_names}

DQ_STATE_KEY = "quality_state"

def new_quality_state() -> dict:
    """State of the Data Quality page before the first profiling run."""
    return {"report": None, "error": None, "ran": False}

def get_quality_state(flow: str | None = None) -> dict:
    """Session state of the Data Quality page (survives Streamlit reruns).

    Phase D: the state is per FLOW - each flow keeps its own report and
    error, so flow A's profile can never be shown as flow B's result. A
    legacy pipeline keeps the historical session key unchanged.
    """
    key = DQ_STATE_KEY if not flow else f"{DQ_STATE_KEY}::flow::{flow}"
    if key not in st.session_state:
        st.session_state[key] = new_quality_state()
    return st.session_state[key]

AQA_STATE_KEY = "aqa_state"

def new_quality_ai_state() -> dict:
    """Session state of the AI quality assistant before the first analysis."""
    return {"analysis_timestamp": None,
            "dataset_label": None, "stage": None,
            "deterministic_results": None,   # snapshot of the REAL results
            "metrics": None,
            "dataset_columns": None,
            "existing_check_names": None,
            "payload": None,                 # exact payload sent (review)
            "proposal_meta": None,           # provider/model/tokens
            "validation": None,              # QualityValidation
            "decisions": {},                 # "f{i}:a{j}" -> decision dict
            "generation_error": None,
            "save_message": None,
            "route_message": None}

def get_quality_ai_state() -> dict:
    """Session state of the AI quality assistant (survives reruns)."""
    if AQA_STATE_KEY not in st.session_state:
        st.session_state[AQA_STATE_KEY] = new_quality_ai_state()
    return st.session_state[AQA_STATE_KEY]

def new_mapping_state() -> dict:
    """Interface state of the AI Schema Mapping page (session only)."""
    return {"report": None,          # profiling-engine report (read-only)
            "report_selection": None,
            "report_error": None,
            "dest_key": None,        # destination the schema belongs to
            "dest_schema": None,     # connector-inspected destination schema
            "dest_error": None,
            "payload": None,         # the exact payload preview
            "proposal_meta": None,   # provider/model/tokens of the request
            "validation": None,      # MappingValidation of the proposal
            "decisions": {},         # source column -> {destination, decision}
            "generation_error": None,
            "save_message": None,
            "final_validation": None}

def get_mapping_state(flow: str | None = None) -> dict:
    """Session state of the Schema Mapping page (per FLOW, Phase D).

    One isolated state per flow: a proposal, decision or loaded profile of
    flow A can never leak into flow B's request or approval workflow. A
    legacy pipeline keeps the historical session key.
    """
    key = "asm_state" if not flow else f"asm_state::flow::{flow}"
    return st.session_state.setdefault(key, new_mapping_state())

def new_transformation_state() -> dict:
    """Interface state of the AI Transformation Assistant page (session)."""
    return {"report": None,          # profiling-engine report (read-only)
            "report_selection": None,
            "report_error": None,
            "dest_key": None,        # destination the schema belongs to
            "dest_schema": None,     # connector-inspected destination schema
            "dest_error": None,
            "payload": None,         # the exact payload preview
            "proposal_meta": None,   # provider/model/tokens of the request
            "validation": None,      # TransformationValidation
            "decisions": {},         # proposal index -> review decision
            "generation_error": None,
            "dry_run": None,         # DryRunResult of the preview
            "dry_run_error": None,
            "final_steps": None,     # ordered list proposed for saving
            "final_errors": None,    # validation errors of the full list
            "queued_steps": [],      # steps sent by the Data Quality page (4.3)
            "save_message": None}

def get_transformation_state(flow: str | None = None) -> dict:
    """Session state of the Transformation Assistant (per FLOW, Phase D)."""
    key = "ata_state" if not flow else f"ata_state::flow::{flow}"
    return st.session_state.setdefault(key, new_transformation_state())
