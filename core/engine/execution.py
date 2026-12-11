"""The authoritative ETL engine: multi-source extraction, transformation,
batch processing, multi-destination loading, multi-flow orchestration
and the execution summary. There is exactly ONE engine - the CLI and
the Streamlit interface both call :func:`run`.

Legacy single-flow pipelines keep their historical behaviour and event
stream; Multi-Flow configurations execute their flows sequentially,
each through the same single-flow path, with per-flow results in the
aggregate summary.
"""

from __future__ import annotations

import math
import time
from datetime import datetime
from itertools import chain
from pathlib import Path
from typing import Any
import pandas as pd
# Phase 2: the Data Profiling and Quality Engine lives in the profiling/
# package - pure pandas, deterministic, no database access and no Streamlit.
# etl.py orchestrates it with the existing extractors and transformers; the
# profiling package never imports etl, so there is no import cycle.
from profiling import failed_error_rules, run_quality_checks, stage_rules
# Phase 3.1: the connector architecture. The source and destination
# implementations (and the generic SQLAlchemy helpers) moved into the
# connectors/ package; this engine resolves them through the registries.
# The public function names are re-exported below so every existing caller
# (tests, app.py) keeps working unchanged.
from connectors import get_destination_connector, get_source_connector
from connectors.base import ConfigError, ETLError, ExtractError, LoadError
from connectors.database import sanitize_error_text

from core.recovery.retry import RetryPolicy, run_with_retries
from core.state.watermarks import StateStoreError

from core.engine.config_loading import (  # noqa: F401
    load_config,
)

from core.engine.events import (  # noqa: F401
    ProgressCallback,
    _emit,
)

from core.engine.extraction import (  # noqa: F401
    _flow_state_key,
    _incremental_sources,
    _max_watermark_value,
    _open_watermark_store,
    _watermark_before,
)

from core.engine.load_modes import (  # noqa: F401
    check_overwrite_confirmation,
    check_refresh_confirmation,
    resolve_load_mode,
)

from core.engine.logging_setup import (  # noqa: F401
    log,
)

from core.engine.quality_gate import (  # noqa: F401
    QualityGateError,
    _evaluate_quality,
    _quality_enforcement_error,
    _quality_section,
    _run_quality_gate,
)

from core.engine.reporting import (  # noqa: F401
    _safe_display,
)

from core.engine.settings import (  # noqa: F401
    DEFAULT_BATCH_SIZE,
    PREVIEW_ROWS,
)

from core.engine.validation import (  # noqa: F401
    _pipeline_targets,
    _select_flows,
    validate_config,
)

from transformations.registry import (  # noqa: F401
    _SeenKeyStore,
)

import core.engine.extraction as extraction  # noqa: F401
import transformations.registry as transformations  # noqa: F401

def run(config_path: str | Path,
        progress: ProgressCallback | None = None,
        load_mode: str | None = None,
        confirm_refresh: bool = False,
        confirm_overwrite: bool = False,
        batch_size: int | None = None,
        flow: str | None = None) -> dict:
    """Run the pipeline: extract -> transform -> load.

    Returns a summary dictionary used for the terminal output (and by the
    visual interface). Any failure raises an :class:`ETLError` subclass, which
    the CLI turns into a clear message and a non-zero exit code.

    Phase C (Multi-Flow execution): the complete configuration - EVERY flow
    of it - is loaded and validated before any data operation starts. A
    LEGACY pipeline runs exactly as before, as its ONE implicit flow, and
    keeps the historical summary shape and event stream. A Multi-Flow
    configuration ('pipeline.flows') executes its flows SEQUENTIALLY in
    configured order, each flow through the same single-flow engine as a
    legacy run, and returns an aggregate summary with per-flow results
    ('flows', 'overall_status': success | partial_failure | failed). One
    flow's failure does not stop the later flows; a committed flow result is
    never erased by another flow's failure.

    ``flow`` (Phase C) optionally selects ONE flow by name. An unknown or
    empty name fails BEFORE anything executes; ``None`` selects every flow.
    The selection API is engine-level here - CLI flags and interface wiring
    for it come later (Phase D).

    ``load_mode`` optionally overrides ``target.mode`` from the YAML ('append',
    'refresh', 'upsert' or 'overwrite', depending on the destination's declared
    capabilities). Refresh additionally requires ``confirm_refresh=True`` and
    a Parquet overwrite requires ``confirm_overwrite=True``; an unconfirmed
    destructive load stops with a clear explanation before anything is
    touched. The confirmation is scoped to the SELECTED flows' destinations
    only - running one flow never requires a confirmation for another flow's
    destination, and never touches that destination.

    ``batch_size`` (Phase 3.4) overrides the YAML batch configuration: a
    positive value ENABLES batch processing with that size, whatever the
    ``execution.batch`` section says. Without it, batch processing is used
    when the (pipeline- or flow-level) ``execution.batch.enabled`` is true
    (default size 10,000). Batch settings are per flow: one flow may stream
    while another runs in full-DataFrame mode.

    ``progress`` is an optional callback (used by app.py, never by the CLI):
    it receives one small dictionary per execution event, so a caller can
    follow every stage while it actually happens:

    - validate:  running | success | failed(error)   (the WHOLE configuration)
    - flow:      running | success | failed          (one flow lifecycle,
                 Multi-Flow runs only; carries the flow name)
    - extract:   running | success(records) | failed(error)
                 (extract events also carry 'source' and 'source_type')
    - combine:   running | success(records)   (full mode only)
    - transform: running | success(records) | failed(error)
                 (transform events also carry 'index' and the step 'name')
    - load:      running[, batch, total_batches, records, inserted, updated]
                 | success(records, table|file, mode[, refresh/upsert
                 numbers]) | failed(error, rolled_back)
    - retry:     attempt, max_retries, error - one event per retry decision
    - pipeline:  success(records, duration[, batches, watermark info]),
                 emitted once per flow, plus ONE final aggregate event for a
                 Multi-Flow run

    Every event of a Multi-Flow run carries the stable ``flow`` name in
    addition to the existing stage/source/destination fields, so two flows
    that both contain a source named 'students_mysql' never collide. A
    legacy single-flow run keeps its exact historical event stream (the
    flow identity is implicit there - the pipeline itself).

    A stage is marked 'success' only once the corresponding operation really
    succeeded; on failure the event carries the error message, the exception
    is re-raised (legacy single flow) or recorded on that flow while the
    remaining flows continue (Multi-Flow).
    """
    started = time.perf_counter()

    _emit(progress, {"stage": "validate", "status": "running"})
    try:
        # Phase C: the WHOLE configuration - every flow - is validated
        # before ANY data operation. A configuration error in the LAST flow
        # still prevents the FIRST flow from starting.
        config = validate_config(load_config(config_path), config_path)
    except ETLError as exc:
        _emit(progress, {"stage": "validate", "status": "failed",
                         "error": str(exc)})
        raise
    _emit(progress, {"stage": "validate", "status": "success"})

    pipeline = config["pipeline"]
    pipeline_name = pipeline["name"]
    # Phase B normalization: the in-memory config ALWAYS carries 'flows'
    # (one implicit flow for the legacy form - its YAML is never rewritten).
    flows = pipeline["flows"]
    if flows and not flows[0].get("implicit"):
        # ---- Multi-Flow execution (Phase C) ---------------------------- #
        selected = _select_flows(flows, flow)
        return _run_flows(config, pipeline, selected,
                          load_mode=load_mode,
                          confirm_refresh=confirm_refresh,
                          confirm_overwrite=confirm_overwrite,
                          batch_size=batch_size,
                          progress=progress, started=started)

    # ---- Legacy single-pipeline form: exact historical behaviour -------- #
    # The implicit flow REFERENCES the pipeline's own sections, so executing
    # it through the Phase C flow boundary is the very same run as before -
    # same summary shape, same event stream, same watermark key format.
    if flow is not None:
        if not isinstance(flow, str) or not flow.strip():
            raise ConfigError(
                "No flow was selected: give the pipeline name to run the "
                f"single implicit flow of '{pipeline_name}'. Nothing was "
                f"executed.")
        if flow.strip() != pipeline_name:
            raise ConfigError(
                f"Unknown flow '{flow.strip()}': the pipeline "
                f"'{pipeline_name}' is a legacy single-pipeline configuration "
                f"(its one implicit flow is named after the pipeline). "
                f"Nothing was executed.")
    return _execute_single_flow(
        config, flows[0], pipeline_name=pipeline_name,
        state_key=pipeline_name, load_mode=load_mode,
        confirm_refresh=confirm_refresh,
        confirm_overwrite=confirm_overwrite, batch_size=batch_size,
        progress=progress, started=started, config_path=config_path)

def _flow_progress(progress: ProgressCallback | None, flow_name: str,
                   tracker: dict) -> ProgressCallback | None:
    """A callback wrapper stamping every event with the flow name (Phase C).

    Multi-Flow runs ONLY: every event forwarded to the caller additionally
    carries ``flow`` = the executing flow's stable name, so consumers can
    attribute events when two flows contain identically named sources. The
    tracker records the last active stage (for the flow's failure report).
    A legacy single-flow run passes its callback through UNWRAPPED - the
    historical event stream stays exactly as it was.
    """
    if progress is None:
        return None

    def _stamped(event: dict) -> None:
        stage = event.get("stage")
        if stage and stage != "flow":      # lifecycle events are not stages
            tracker["last_stage"] = stage
            if event.get("status") == "failed":
                tracker["failed_stage"] = stage
        _emit(progress, {**event, "flow": flow_name})

    return _stamped

def _flow_batch_settings(flow: dict, batch_size: int | None) -> tuple[bool,
                                                                       int]:
    """The effective batch decision of ONE flow (Phase C).

    ``batch_size`` (the engine-level override) forces batch mode with that
    size; otherwise the flow's own ``execution.batch`` section decides
    (the implicit flow's section is the pipeline-level one, so the legacy
    behaviour is unchanged). Returns ``(batch_enabled, effective_size)``.
    """
    execution = flow.get("execution") or {}
    batch_settings = execution.get("batch") or {}
    batch_enabled = bool(batch_settings.get("enabled", False)) \
        or batch_size is not None
    effective_size = (int(batch_size) if batch_size is not None
                      else int(batch_settings.get("size", DEFAULT_BATCH_SIZE)))
    return batch_enabled, effective_size

def _execute_single_flow(config: dict, flow: dict, *,
                         pipeline_name: str, state_key: str,
                         load_mode: str | None = None,
                         confirm_refresh: bool = False,
                         confirm_overwrite: bool = False,
                         batch_size: int | None = None,
                         progress: ProgressCallback | None = None,
                         started: float | None = None,
                         config_path: str | Path | None = None) -> dict:
    """The reusable SINGLE-FLOW execution boundary (Phase C).

    One normalized flow section in, one flow summary out - this is the
    exact unit of work the Multi-Flow orchestrator runs once per flow, and
    the very path a legacy pipeline has always taken (it passes its
    implicit flow, whose sources/transforms/execution ARE the pipeline
    sections). Nothing here is duplicated logic: mode resolution,
    confirmation checks, batch gating and the full/batch dispatch were
    extracted from the historical ``run`` body unchanged.

    The flow's destination modes are resolved and its destructive-load
    confirmations checked BEFORE anything executes. ``state_key`` scopes
    the incremental watermark state (legacy keeps the bare pipeline name;
    see ``_flow_state_key``).
    """
    started = started if started is not None else time.perf_counter()
    implicit = bool(flow.get("implicit"))
    # Phase 3.7: every configured destination of THIS flow (the normalized
    # flow always carries 'targets'; the single 'target' is its first entry).
    targets = _pipeline_targets(flow)
    try:
        # The load-mode override applies to EVERY destination of THIS flow;
        # each destination validates the resulting mode against its OWN
        # declared capabilities. Refresh/overwrite confirmations are scoped
        # to THIS flow's destinations - another flow's destination is never
        # checked here and never touched.
        modes = [resolve_load_mode(target, load_mode) for target in targets]
        for mode in modes:
            check_refresh_confirmation(mode, confirm_refresh)
            check_overwrite_confirmation(mode, confirm_overwrite)
    except ConfigError as exc:
        _emit(progress, {"stage": "validate", "status": "failed",
                         "error": str(exc)})
        raise

    # Phase 3.4: batch processing is enabled by the YAML section or forced
    # by a --batch-size override; the size follows the override, else the
    # configured one, else the 10,000 default. Batch settings come from the
    # FLOW's own execution section (the implicit flow's section is the
    # pipeline-level one, so the legacy behaviour is unchanged).
    if batch_size is not None and (batch_size < 1 or
                                   isinstance(batch_size, bool)):
        raise ConfigError(
            f"The batch size must be a positive integer, got {batch_size!r}. "
            f"Nothing was executed.")
    execution = flow.get("execution") or {}
    batch_enabled, effective_size = _flow_batch_settings(flow, batch_size)
    retry_policy = execution.get("retries") or RetryPolicy()
    mode_display = modes[0] if len(set(modes)) == 1 else \
        "/".join(f"{target.get('name', i + 1)}:{mode}"
                 for i, (target, mode) in enumerate(zip(targets, modes), 1))
    if implicit:
        log.info("=== Pipeline '%s' started (config: %s, load mode: %s%s) ===",
                 pipeline_name, config_path or "(in-memory)", mode_display,
                 f", batch: {effective_size} records"
                 if batch_enabled else ", full DataFrame")
    else:
        log.info("=== Flow '%s' of pipeline '%s' started (load mode: %s%s) "
                 "===", flow["name"], pipeline_name, mode_display,
                 f", batch: {effective_size} records"
                 if batch_enabled else ", full DataFrame")

    # Phase 3.7: batch streaming feeds ONE destination iterator. Teeing one
    # bounded stream into several independent destination transactions would
    # buffer the whole dataset for the slowest destination (itertools.tee)
    # or break the single-commit transaction model - so a multi-destination
    # flow refuses batch mode honestly instead of silently degrading. The
    # check is PER FLOW: one flow may stream into its single destination
    # while another flow of the same pipeline fans out in full mode.
    if batch_enabled and len(targets) > 1:
        noun = "pipeline" if implicit else "flow"
        where = "" if implicit else f"Flow '{flow['name']}': "
        raise ConfigError(
            f"{where}Batch processing is enabled, but this {noun} "
            f"configures {len(targets)} destinations. Batch streaming "
            f"currently supports exactly one destination; multi-destination "
            f"{noun}s run in full-DataFrame mode. Disable the "
            f"'execution.batch' section (or remove the --batch-size "
            f"override), or move the streaming load into its own "
            f"single-destination {noun}. Nothing was executed.")
    if batch_enabled:
        return _run_batch(
            config, flow, targets[0], modes[0], effective_size,
            retry_policy, progress=progress, started=started,
            pipeline_name=pipeline_name, state_key=state_key)
    return _run_full(config, flow, targets, modes, retry_policy,
                     progress=progress, started=started,
                     pipeline_name=pipeline_name, state_key=state_key)

def _run_flows(config: dict, pipeline: dict, selected: list[dict], *,
               load_mode: str | None = None,
               confirm_refresh: bool = False,
               confirm_overwrite: bool = False,
               batch_size: int | None = None,
               progress: ProgressCallback | None = None,
               started: float | None = None) -> dict:
    """The Multi-Flow orchestrator: run the selected flows SEQUENTIALLY.

    Phase C. Each flow runs through ``_execute_single_flow`` - the same
    single-flow engine a legacy pipeline has always used - with its OWN
    extraction results, transformations, quality findings, destination
    outcomes, events and statistics, and its OWN watermark namespace. A
    flow that fails is recorded truthfully and the remaining flows still
    run (a fatal cancellation - KeyboardInterrupt / SystemExit - aborts the
    whole pipeline: a human asked for it, continuing would be unsafe).
    There is NO distributed transaction across flows: a flow that committed
    stays committed, whatever happens to the other flows.

    Before the FIRST data operation, every selected flow's destinations
    have their load modes resolved and their destructive-load
    confirmations checked - an unsafe request in the LAST flow stops the
    pipeline before the FIRST flow extracts anything.

    The aggregate summary reports 'overall_status': 'success' (every
    selected flow succeeded), 'partial_failure' (at least one succeeded
    AND at least one failed) or 'failed' (none succeeded) - it never
    merges DataFrames and never implies a global transaction.
    """
    started = started if started is not None else time.perf_counter()
    pipeline_name = pipeline["name"]
    names = [str(entry["name"]) for entry in selected]

    # Upfront per-flow checks for EVERY selected flow (fail-fast before
    # any extraction): destination load modes, destructive-load
    # confirmations, and the batch/destination-count gate - a flow whose
    # configuration cannot be executed stops the pipeline before the
    # FIRST flow extracts anything.
    try:
        for entry in selected:
            targets = _pipeline_targets(entry)
            for target in targets:
                mode = resolve_load_mode(target, load_mode)
                check_refresh_confirmation(mode, confirm_refresh)
                check_overwrite_confirmation(mode, confirm_overwrite)
            batch_enabled, _size = _flow_batch_settings(entry, batch_size)
            if batch_enabled and len(targets) > 1:
                noun = "pipeline" if entry.get("implicit") else "flow"
                where = "" if entry.get("implicit") \
                    else f"Flow '{entry['name']}': "
                raise ConfigError(
                    f"{where}Batch processing is enabled, but this {noun} "
                    f"configures {len(targets)} destinations. Batch "
                    f"streaming currently supports exactly one destination; "
                    f"multi-destination {noun}s run in full-DataFrame mode. "
                    f"Disable the 'execution.batch' section (or remove the "
                    f"--batch-size override), or move the streaming load "
                    f"into its own single-destination {noun}. Nothing was "
                    f"executed.")
    except ConfigError as exc:
        _emit(progress, {"stage": "validate", "status": "failed",
                         "error": str(exc)})
        raise

    log.info("=== Multi-Flow pipeline '%s' started (%d flow(s): %s) ===",
             pipeline_name, len(selected), ", ".join(names))

    flow_results: list[dict] = []
    for entry in selected:
        name = str(entry["name"])
        state_key = _flow_state_key(pipeline_name, entry)
        tracker: dict = {"last_stage": None, "failed_stage": None}
        stamped = _flow_progress(progress, name, tracker)
        _emit(stamped, {"stage": "flow", "status": "running"})
        flow_started = time.perf_counter()
        started_at = datetime.now().isoformat(timespec="seconds")
        try:
            summary = _execute_single_flow(
                config, entry, pipeline_name=pipeline_name,
                state_key=state_key, load_mode=load_mode,
                confirm_refresh=confirm_refresh,
                confirm_overwrite=confirm_overwrite,
                batch_size=batch_size, progress=stamped,
                started=flow_started)
        except (KeyboardInterrupt, SystemExit):
            # A fatal global cancellation: stop the whole pipeline. The
            # flows that already committed stay committed; the remaining
            # flows never start. (There is no cooperative cancellation in
            # this phase, so no flow is ever reported as 'cancelled'.)
            raise
        except Exception as exc:            # noqa: BLE001 - recorded per flow
            duration = time.perf_counter() - flow_started
            finished_at = datetime.now().isoformat(timespec="seconds")
            safe_error = sanitize_error_text(str(exc)) \
                or type(exc).__name__
            log.error("=== Flow '%s' FAILED after %.3f s (stage: %s): %s "
                      "=== - the remaining flows continue", name, duration,
                      tracker.get("failed_stage")
                      or tracker.get("last_stage") or "(before any stage)",
                      safe_error)
            _emit(stamped, {"stage": "flow", "status": "failed",
                            "error": safe_error,
                            "error_category": type(exc).__name__,
                            "duration": duration,
                            "failed_stage": tracker.get("failed_stage")
                            or tracker.get("last_stage")})
            flow_results.append({
                "flow": name,
                "state": "failed",
                "overall_status": "failed",
                "started_at": started_at,
                "finished_at": finished_at,
                "duration": duration,
                "failed_stage": tracker.get("failed_stage")
                or tracker.get("last_stage"),
                "error": safe_error,
                "error_category": type(exc).__name__,
                "loaded": 0,
                "summary": None,
            })
            continue
        duration = time.perf_counter() - flow_started
        finished_at = datetime.now().isoformat(timespec="seconds")
        flow_status = summary.get("overall_status") or "success"
        # A flow whose destinations PARTIALLY failed did not succeed - the
        # flow is reported as failed while its full per-destination summary
        # (including the committed destinations) is kept truthfully.
        state = "success" if flow_status == "success" else "failed"
        _emit(stamped, {"stage": "flow", "status": state,
                        "duration": duration,
                        "overall_status": flow_status})
        flow_results.append({
            "flow": name,
            "state": state,
            "overall_status": flow_status,
            "started_at": started_at,
            "finished_at": finished_at,
            "duration": duration,
            "failed_stage": None if state == "success"
            else (tracker.get("failed_stage") or tracker.get("last_stage")),
            "error": None if state == "success"
            else f"{flow_status}: "
                 f"{summary.get('destinations_failed', 0)} of "
                 f"{summary.get('destinations_total', 0)} destination(s) "
                 f"failed",
            "error_category": None if state == "success"
            else "DestinationFailure",
            "loaded": summary.get("loaded") or 0,
            "summary": summary,
        })

    succeeded = [result for result in flow_results
                 if result["state"] == "success"]
    failed = [result for result in flow_results
              if result["state"] != "success"]
    if not failed:
        overall_status = "success"
    elif succeeded:
        overall_status = "partial_failure"
    else:
        overall_status = "failed"
    duration = time.perf_counter() - started
    total_loaded = sum(result["loaded"] for result in flow_results)

    if overall_status == "success":
        log.info("=== Multi-Flow pipeline '%s' finished successfully in "
                 "%.3f s (%d/%d flow(s)) ===", pipeline_name, duration,
                 len(succeeded), len(flow_results))
    else:
        log.error("=== Multi-Flow pipeline '%s' finished with %s in %.3f s "
                  "(%d/%d flow(s) succeeded) ===", pipeline_name,
                  overall_status, duration, len(succeeded), len(flow_results))

    aggregate = {
        "pipeline": pipeline_name,
        "multi_flow": True,
        "selected_flows": [result["flow"] for result in flow_results],
        "flows": flow_results,
        "flows_total": len(flow_results),
        "flows_succeeded": len(succeeded),
        "flows_failed": len(failed),
        "overall_status": overall_status,
        "loaded": total_loaded,
        "duration": duration,
    }
    # One final aggregate event. The per-flow results in the event are
    # intentionally SMALL dicts (names, states, counts) - DataFrames and
    # raw records never travel through the event stream.
    _emit(progress, {"stage": "pipeline", "status": overall_status,
                     "overall_status": overall_status,
                     "records": total_loaded, "duration": duration,
                     "flows": [{key: result[key]
                                for key in ("flow", "state", "overall_status",
                                            "loaded", "duration", "error")}
                               for result in flow_results]})
    return aggregate

def _run_full(config: dict, pipeline: dict, targets: list[dict],
              modes: list[str], retry_policy: RetryPolicy,
              progress: ProgressCallback | None = None,
              started: float | None = None,
              pipeline_name: str | None = None,
              state_key: str | None = None) -> dict:
    """The full-DataFrame pipeline (Phase 3.4 incremental, Phase 3.7 fan-out).

    Phase C: this is the single-flow FULL-MODE executor. ``pipeline`` is a
    normalized FLOW section (a legacy pipeline passes its implicit flow,
    whose sources/transforms/execution ARE the pipeline sections, so the
    behaviour is bit-for-bit unchanged). ``pipeline_name`` is the real
    pipeline name for summaries and log lines and ``state_key`` the
    watermark namespace (legacy pipelines keep the bare pipeline name;
    explicit flows are namespaced - see ``_flow_state_key``).

    Every source is extracted ONCE into one complete DataFrame, the sources
    are combined once, the transformations run once and the shared quality
    gate (incremental runs) runs once - then the resulting dataset is
    distributed to EVERY configured destination (Phase 3.7 destination
    fan-out). Each destination receives its own independent copy of the
    transformed DataFrame and is loaded with its OWN connector, identity and
    loading mode, inside its own transaction (or one atomic file write).

    Partial failure handling: every destination is attempted even when an
    earlier one failed - there is NO global transaction across destinations,
    and a destination that committed stays committed. The per-destination
    outcomes are reported truthfully in the summary ('destinations' list and
    'overall_status': success / partial_failure / failed).

    A run with EXACTLY ONE destination keeps the historical raise-on-failure
    behaviour (an ETLError propagates, like every Phase 1..3.6 run); a run
    with several destinations returns the summary even when destinations
    failed, so the CLI and the interface can show the full per-destination
    picture. A single failing destination never hides the others.

    The Phase 3.4 additions kept: incremental sources are extracted with
    their watermark, a quality gate runs before the load of an incremental
    run, the destination load is retried on transient failures for the
    IDEMPOTENT modes only (refresh, upsert, overwrite - an append retry
    could duplicate committed records) and the watermark state is updated
    only after ALL destinations committed.
    """
    started = started if started is not None else time.perf_counter()
    pipeline_name = pipeline_name or str(pipeline["name"])
    state_key = state_key or pipeline_name
    execution = pipeline.get("execution") or {}
    incremental = _incremental_sources(pipeline)
    store = _open_watermark_store(pipeline)
    watermark_infos = {}
    for source in incremental:
        watermark_infos[str(source["name"])] = _watermark_before(
            source, store, state_key)

    # 1. EXTRACT from every configured source, in the configured order.
    #    Incremental sources read only the records NEWER than their
    #    effective watermark (bound as the named parameter :watermark).
    frames = []
    source_details: list[dict] = []
    source_previews: list[dict] = []
    for source in pipeline["sources"]:
        _emit(progress, {"stage": "extract", "source": source["name"],
                         "source_type": source["type"], "status": "running"})
        retry_count = [0]

        def _on_extract_retry(attempt, max_retries, error_text,
                              _source=source):
            retry_count[0] += 1
            _emit(progress, {"stage": "retry", "attempt": attempt,
                             "max_retries": max_retries,
                             "description": (f"extraction of source "
                                             f"'{_source['name']}'"),
                             "error": error_text})

        connector = get_source_connector(source["type"])
        info = watermark_infos.get(str(source["name"]))
        try:
            if info is not None and info["effective"] is not None:
                result = run_with_retries(
                    lambda _s=source, _w=info["effective"]:
                    connector.extract_incremental(_s, _w),
                    retry_policy, f"extraction of source '{source['name']}'",
                    on_retry=_on_extract_retry)
                frame = result.frame
            else:
                frame = run_with_retries(
                    lambda _s=source: extraction._extract_source(_s),
                    retry_policy, f"extraction of source '{source['name']}'",
                    on_retry=_on_extract_retry)
        except ETLError as exc:
            _emit(progress, {"stage": "extract", "source": source["name"],
                             "source_type": source["type"], "status": "failed",
                             "error": str(exc)})
            raise
        if info is not None:
            info["candidate"] = _max_watermark_value(frame, info["column"],
                                                     source["name"])
        log.info("Source '%s' (%s): %d record(s) extracted%s",
                 source["name"], source["type"], len(frame),
                 (f" (watermark > {_safe_display(info['effective'])})"
                  if info is not None and info["effective"] is not None
                  else ""))
        source_details.append({"name": source["name"], "type": source["type"],
                               "records": len(frame)})
        source_previews.append({
            "name": source["name"], "type": source["type"],
            "records": len(frame),
            "frame": frame.head(PREVIEW_ROWS).copy(),
        })
        _emit(progress, {"stage": "extract", "source": source["name"],
                         "source_type": source["type"], "status": "success",
                         "records": len(frame)})
        frames.append(frame)

    if not frames:
        raise ExtractError("No source produced any data.")

    # 2. Combine the sources into a single DataFrame.
    _emit(progress, {"stage": "combine", "status": "running"})
    combined = pd.concat(frames, ignore_index=True)
    log.info("Combined %d record(s) from %d source(s)", len(combined), len(frames))
    _emit(progress, {"stage": "combine", "status": "success",
                     "records": len(combined)})

    # 3. TRANSFORM with the configured steps. The wrapper collects the result
    #    of every step for the summary and forwards the events to the caller.
    transform_details: list[dict] = []

    def _record_step(event: dict) -> None:
        if event.get("stage") == "transform" and event["status"] != "running":
            transform_details.append(
                {key: value for key, value in event.items() if key != "stage"})
        _emit(progress, event)

    transformed = transformations.apply_transforms(combined, pipeline["transforms"],
                                   progress=_record_step)
    log.info("Records after transformation: %d", len(transformed))

    # 3b. QUALITY CHECKS (report_only) and QUALITY GATES (enforcement):
    #     the configured rules are evaluated on the combined raw data and on
    #     the transformed output with the exact same code as the
    #     ``quality-check`` command. In 'report_only' mode (the default) the
    #     results are only REPORTED in the run summary - nothing blocks. In
    #     'fail_on_error' mode, one or more failed error-severity rules stop
    #     the run BEFORE the destination load: nothing was loaded, previous
    #     destination data and watermarks stay intact. Warnings and info
    #     findings never block, whatever the mode. Incremental runs without
    #     explicit enforcement keep their historical Phase 3.4 raw-data gate.
    execution_mode = _quality_section(config)["execution_mode"]
    if incremental and execution_mode != "fail_on_error":
        _run_quality_gate(combined, config, "extracted data before load")

    quality_summary: dict | None = None
    combined_quality = _evaluate_quality(combined, config, "combined")
    transformed_quality = _evaluate_quality(transformed, config, "transformed")
    if combined_quality is not None or transformed_quality is not None:
        failed_total = ((combined_quality or {}).get("failed_error_rules", 0)
                        + (transformed_quality or {}).get("failed_error_rules", 0))
        quality_summary = {
            "execution_mode": execution_mode,
            "failed_error_rules": failed_total,
            "combined": combined_quality,
            "transformed": transformed_quality,
        }
        if execution_mode == "fail_on_error" and failed_total:
            blocked = combined_quality \
                if (combined_quality
                    and combined_quality["failed_error_rules"]) \
                else transformed_quality
            raise _quality_enforcement_error(blocked, pipeline_name)
        log.info("Quality checks: %d failed error-severity rule(s) "
                 "(execution_mode: %s)", failed_total, execution_mode)

    # 4. DESTINATION FAN-OUT (Phase 3.7): the transformed dataset is loaded
    #    into EVERY configured destination, each with its own connector,
    #    identity, loading mode and OWN transaction (or one atomic file
    #    write). Extraction, combination and transformation are NOT repeated
    #    per destination; every destination gets an independent COPY of the
    #    transformed DataFrame so no destination can mutate the shared data
    #    or affect another one.
    #
    #    Partial failure handling: every destination is attempted even when
    #    an earlier one failed. There is NO global transaction across
    #    destinations - a destination that committed stays committed, and its
    #    result is never described as rolled back.
    destination_results: list[dict] = []
    first_failure_exc: ETLError | None = None
    for index, target in enumerate(targets):
        mode = modes[index]
        name = str(target.get("name") or f"destination_{index + 1}")
        destination = get_destination_connector(target["type"])
        identity = destination.describe_target(target)
        output_label = (identity.get("table") or identity.get("file")
                        or target["type"])
        _emit(progress, {"stage": "load", "status": "running",
                         "destination": name,
                         "table": identity.get("table"),
                         "file": identity.get("file"), "mode": mode,
                         "destination_type": destination.type_name})
        load_started = time.perf_counter()

        # Retries: only the IDEMPOTENT modes are retried - a refresh deletes
        # first, an upsert updates by key, an overwrite replaces the whole
        # file; re-running any of them after a transient failure is safe. An
        # append retry could duplicate already committed records, so it is
        # NOT retried (Phase 3.7: not even when ANOTHER destination failed -
        # retry safety is decided per destination by its own mode).
        retry_count = [0]

        def _on_load_retry(attempt, max_retries, error_text):
            retry_count[0] += 1
            _emit(progress, {"stage": "retry", "attempt": attempt,
                             "max_retries": max_retries,
                             "description": f"load into {output_label} "
                                            f"('{name}')",
                             "error": error_text})

        # An independent DataFrame copy per destination: the connector's
        # column mapping and destination-specific preparation never mutate
        # the shared transformed data or another destination's copy.
        destination_frame = transformed.copy()

        if mode in {"refresh", "upsert", "overwrite"}:
            load_operation = (
                lambda: run_with_retries(
                    lambda: destination.load(destination_frame, target, mode),
                    retry_policy, f"load into {output_label}",
                    on_retry=_on_load_retry))
        else:
            load_operation = lambda: destination.load(destination_frame,
                                                      target, mode)
        result: dict = {
            "name": name,
            "type": destination.type_name,
            "display_name": destination.display_name,
            "kind": identity.get("kind"),
            "schema": identity.get("schema"),
            "table": identity.get("table"),
            "file": identity.get("file"),
            "mode": mode,
            "status": "pending",
            "records_written": None,
            "records_inserted": None,
            "records_updated": None,
            "records_removed": None,
            "committed": None,
            "rolled_back": False,
            "duration_s": None,
            "retries": 0,
            "error": None,
            "error_category": None,
            "details": {},
        }
        try:
            load_result = load_operation()
        except ETLError as exc:
            first_failure_exc = first_failure_exc or exc
            duration_load = time.perf_counter() - load_started
            safe_error = sanitize_error_text(str(exc))
            result.update({
                "status": "failed",
                "duration_s": duration_load,
                "retries": retry_count[0],
                # Truthful transaction outcome: a failed refresh rolls its
                # OWN transaction back; a failed append/overwrite never
                # committed anything; nothing here is reported as a global
                # rollback. Summaries and progress callbacks are public
                # diagnostic surfaces too: never return driver parameters.
                "rolled_back": mode == "refresh",
                "committed": False,
                "error": safe_error,
                "error_category": type(exc).__name__,
            })
            destination_results.append(result)
            # Database exceptions can echo SQL parameters or record values.
            # Keep the diagnostic context but normalize the message before it
            # reaches the persistent ETL log.
            log.error("Destination '%s' (%s) FAILED after %.3f s: %s",
                      name, destination.display_name, duration_load,
                      sanitize_error_text(str(exc)))
            _emit(progress, {"stage": "load", "status": "failed",
                             "destination": name,
                             "error": safe_error,
                             "error_category": type(exc).__name__,
                             "table": identity.get("table"),
                             "file": identity.get("file"),
                             "mode": mode,
                             "destination_type": destination.type_name,
                             "rolled_back": mode == "refresh",
                             "retries": retry_count[0]})
            continue                       # keep loading the OTHER destinations
        loaded = load_result.records_written
        result.update({
            "status": "success",
            "records_written": loaded,
            "records_inserted": load_result.records_inserted,
            "records_updated": load_result.records_updated,
            "records_removed": load_result.records_removed,
            "committed": load_result.committed,
            "duration_s": load_result.duration_s or
            (time.perf_counter() - load_started),
            "retries": retry_count[0],
            "details": dict(load_result.details),
        })
        destination_results.append(result)
        log.info("Destination '%s': loaded %d record(s) into %s '%s' "
                 "[%s mode] in %.3f s", name, loaded,
                 destination.display_name, output_label, mode,
                 result["duration_s"])

        success_event = {"stage": "load", "status": "success",
                         "destination": name, "records": loaded,
                         "table": identity.get("table"),
                         "file": identity.get("file"), "mode": mode,
                         "destination_type": destination.type_name}
        if load_result.load_mode == "refresh" and load_result.details:
            success_event.update(load_result.details)
        if load_result.records_inserted is not None:
            success_event["inserted"] = load_result.records_inserted
            success_event["updated"] = load_result.records_updated
        success_event["retries"] = retry_count[0]
        _emit(progress, success_event)

    succeeded = [result for result in destination_results
                 if result["status"] == "success"]
    failed = [result for result in destination_results
              if result["status"] != "success"]
    if not failed:
        overall_status = "success"
    elif succeeded:
        overall_status = "partial_failure"
    else:
        overall_status = "failed"
    multi_destination = len(targets) > 1
    duration = time.perf_counter() - started

    # A single-destination run keeps the historical contract: a failed load
    # raises (the CLI prints the error, exit code 1). With several
    # destinations the summary is returned so EVERY per-destination result -
    # the successful ones included - can be reported truthfully.
    if failed and not multi_destination:
        # Re-raise the ORIGINAL exception of the first failed destination: a
        # single-destination run behaves exactly like every Phase 1..3.6 run
        # (same error type, same message, exit code 1).
        assert first_failure_exc is not None
        raise first_failure_exc

    # 5. WATERMARK UPDATE (Phase 3.4, multi-destination rule of Phase 3.7):
    #    only after ALL destinations committed successfully. An empty
    #    incremental result does NOT advance the watermark. A partial
    #    failure keeps the previous watermark: the next run re-extracts the
    #    same window, which is safe with Upsert and with refresh/overwrite;
    #    an append replay may duplicate records (documented limitation).
    for source in incremental:
        info = watermark_infos[str(source["name"])]
        candidate = info.get("candidate")
        if candidate is None:
            info["after"] = info["saved"]
            log.info("Watermark of source '%s' not advanced: no records "
                     "were extracted (previous watermark: %s)",
                     source["name"], _safe_display(info["saved"]))
            continue
        if overall_status != "success":
            info["after"] = info["saved"]
            log.warning("Watermark of source '%s' NOT advanced: the "
                        "destinations did not all succeed "
                        "(%d succeeded, %d failed). The next run re-extracts "
                        "the same records.", source["name"], len(succeeded),
                        len(failed))
            continue
        try:
            store.update(state_key, str(source["name"]), candidate)
        except StateStoreError as exc:
            raise StateStoreError(
                f"The destination load COMMITTED successfully, but the "
                f"watermark could not be saved: {exc} The next run will "
                f"re-extract the same records - rerunning with Upsert is "
                f"safe, an append rerun may duplicate them.") from exc
        info["after"] = candidate
        info["advanced"] = True
        log.info("Watermark of source '%s' advanced to %s",
                 source["name"], _safe_display(candidate))

    if overall_status == "success":
        log.info("=== Pipeline '%s' finished successfully in %.3f s ===",
                 pipeline_name, duration)
    else:
        log.error("=== Pipeline '%s' finished with %s in %.3f s "
                  "(%d/%d destination(s) succeeded) ===",
                  pipeline_name, overall_status, duration, len(succeeded),
                  len(destination_results))

    total_written = sum(result["records_written"] or 0
                        for result in succeeded)
    _emit(progress, {"stage": "pipeline", "status":
                     "success" if overall_status == "success"
                     else overall_status,
                     "records": total_written, "duration": duration,
                     "overall_status": overall_status,
                     "destinations": [dict(result)
                                      for result in destination_results]})

    # Read back a small preview of the real destination data (read-only, when
    # the connector offers one). If the read-back is not possible, fall back
    # to the transformed dataset and label it clearly in the interface.
    # Phase 3.7: the preview comes from the FIRST SUCCESSFUL destination and
    # is labeled with its name.
    output_preview = {"source": None, "label": None, "frame": None}
    if succeeded:
        preview_result = succeeded[0]
        preview_target = targets[destination_results.index(preview_result)]
        preview_connector = get_destination_connector(preview_target["type"])
        try:
            read_back = preview_connector.preview_destination(
                preview_target, limit=PREVIEW_ROWS)
            output_preview = {"source": preview_target["type"],
                              "label": (f"{preview_connector.display_name} "
                                        f"read-back "
                                        f"('{preview_result['name']}')"),
                              "frame": read_back}
            if read_back is None:
                raise LoadError(
                    f"Destination '{preview_target['type']}' offers no "
                    f"read-back preview.")
        except ETLError as exc:
            log.warning("Destination read-back unavailable, showing the "
                        "transformed dataset instead (%s)",
                        sanitize_error_text(str(exc)))
            output_preview = {
                "source": "transformed",
                "label": "Transformed output preview (not a database "
                         "read-back)",
                "frame": transformed.head(PREVIEW_ROWS).copy()}
    else:
        output_preview = {"source": "transformed",
                          "label": "Transformed output preview (not a "
                                   "database read-back)",
                          "frame": transformed.head(PREVIEW_ROWS).copy()}

    # Backward-compatible single-destination fields (loaded, load_mode,
    # refresh, table, destination, ...) keep their exact meaning when the
    # pipeline configures exactly one destination. Multi-destination runs
    # report the per-destination data in 'destinations' and aggregate only
    # what is really known (never fabricated).
    if len(destination_results) == 1:
        result = destination_results[0]
        summary = {
            "pipeline": pipeline_name,
            "sources": [(source["name"], source["type"])
                        for source in pipeline["sources"]],
            "source_details": source_details,
            "source_previews": source_previews,
            "extracted": len(combined),
            "transform_details": transform_details,
            "transformed": len(transformed),
            "loaded": result["records_written"] or 0,
            "load_mode": result["mode"],
            "refresh": dict(result["details"])
            if result["mode"] == "refresh" and result["details"] else None,
            "output_preview": output_preview,
            "duration": duration,
            "table": result["table"],
            "destination": {key: value for key, value in result.items()
                            if key not in {"name", "error", "error_category",
                                           "status"}},
            "records_removed": result["records_removed"],
            # Phase 3.4 additions:
            "batches": None,
            "inserted": result["records_inserted"],
            "updated": result["records_updated"],
            "retries": result["retries"],
            "watermarks": {name: {key: value for key, value in info.items()
                                  if key != "candidate"}
                           for name, info in watermark_infos.items()},
            "execution": _execution_summary(execution, retry_policy),
        }
    else:
        same_mode = (len({result["mode"]
                          for result in destination_results}) == 1)
        summary = {
            "pipeline": pipeline_name,
            "sources": [(source["name"], source["type"])
                        for source in pipeline["sources"]],
            "source_details": source_details,
            "source_previews": source_previews,
            "extracted": len(combined),
            "transform_details": transform_details,
            "transformed": len(transformed),
            "loaded": total_written,
            "load_mode": modes[0] if same_mode else None,
            "refresh": None,
            "output_preview": output_preview,
            "duration": duration,
            "table": None,
            "destination": None,
            "records_removed": None,
            "batches": None,
            "inserted": None,
            "updated": None,
            "retries": sum(result["retries"] for result in
                           destination_results),
            "watermarks": {name: {key: value for key, value in info.items()
                                  if key != "candidate"}
                           for name, info in watermark_infos.items()},
            "execution": _execution_summary(execution, retry_policy),
        }
    # Phase 3.7: per-destination results and the overall execution status
    # ('success' | 'partial_failure' | 'failed') are ALWAYS part of the
    # summary, for single- and multi-destination runs alike.
    summary["destinations"] = destination_results
    summary["destinations_total"] = len(destination_results)
    summary["destinations_succeeded"] = len(succeeded)
    summary["destinations_failed"] = len(failed)
    summary["overall_status"] = overall_status
    summary["quality"] = quality_summary
    return summary

def _execution_summary(execution: dict,
                       retry_policy: RetryPolicy) -> dict:
    """Execution settings echoed in the run summary (no secrets)."""
    batch = dict(execution.get("batch") or {})
    return {
        "batch": {"enabled": bool(batch.get("enabled", False)),
                  "size": int(batch.get("size", DEFAULT_BATCH_SIZE))},
        "retries": {"max_attempts": retry_policy.max_attempts,
                    "initial_delay_seconds": retry_policy.initial_delay_seconds,
                    "backoff_multiplier": retry_policy.backoff_multiplier,
                    "max_delay_seconds": retry_policy.max_delay_seconds},
        "state_path": execution.get("state_path"),
    }

def _run_batch(config: dict, pipeline: dict, target: dict, mode: str,
               batch_size: int, retry_policy: RetryPolicy,
               progress: ProgressCallback | None = None,
               started: float | None = None,
               pipeline_name: str | None = None,
               state_key: str | None = None) -> dict:
    """The batched pipeline (Phase 3.4): stream -> transform -> load.

    Phase C: single-flow BATCH executor. ``pipeline`` is a normalized FLOW
    section (the legacy pipeline passes its implicit flow, unchanged);
    ``pipeline_name`` names the real pipeline in the summary and ``state_key``
    is the watermark namespace (see ``_run_full`` / ``_flow_state_key``).

    Batch streaming feeds exactly ONE destination (Phase 3.7: a
    multi-destination run refuses batch mode before anything runs - see
    ``run``). Records flow in bounded batches: every source yields at most
    ``batch_size`` rows per batch (pandas chunksize / server-side cursors /
    PyArrow record batches / openpyxl read-only rows), each batch is
    transformed independently and handed to the destination's
    ``load_batches``, which commits ONCE at the end inside one transaction
    (or one atomic file replacement). Nothing ever holds the complete
    dataset in memory - except the explicitly documented exceptions (a
    full-DataFrame fallback for an EMPTY dataset, which has no rows to
    hold). Cross-batch deduplication uses the disk-backed key store, so the
    transformation semantics stay identical to the full-DataFrame mode.
    """
    started = started if started is not None else time.perf_counter()
    pipeline_name = pipeline_name or str(pipeline["name"])
    state_key = state_key or pipeline_name
    execution = pipeline.get("execution") or {}
    sources = pipeline["sources"]
    steps = pipeline["transforms"]
    destination = get_destination_connector(target["type"])
    identity = destination.describe_target(target)
    output_label = (identity.get("table") or identity.get("file")
                    or target["type"])
    incremental = _incremental_sources(pipeline)
    store = _open_watermark_store(pipeline)
    watermark_infos = {}
    for source in incremental:
        watermark_infos[str(source["name"])] = _watermark_before(
            source, store, state_key)

    # Batch mode needs EVERY source to stream and the destination to accept
    # batches - refusing with an explanation is the honest behaviour, never
    # a silent fallback to a full in-memory load.
    if not destination.supports_batch_loading:
        raise ConfigError(
            f"Batch processing is enabled, but the destination "
            f"'{destination.type_name}' does not support batch loading. "
            f"Disable 'pipeline.execution.batch' or choose a destination "
            f"that streams (PostgreSQL, SQLite, DuckDB, Parquet). Nothing "
            f"was executed.")
    for source in sources:
        connector = get_source_connector(source["type"])
        if not connector.supports_batching_for(source):
            raise ConfigError(
                f"Batch processing is enabled, but source "
                f"'{source.get('name')}' ({source.get('type')}) cannot "
                f"stream: {connector.batch_limitation or 'batch extraction ' \
                    'is not supported for this connector'}. Disable "
                f"'pipeline.execution.batch' or change the source. Nothing "
                f"was executed.")

    has_dedup = any(isinstance(step, dict)
                    and step.get("step") == "deduplicate"
                    for step in steps)
    # Quality gates in batch mode: the historical per-batch raw-data gate of
    # incremental runs, plus the transformed-data gate when the quality
    # section explicitly sets execution_mode: fail_on_error. A disabled
    # quality section never gates. Batch gating is PER BATCH: rules that
    # need the whole dataset (duplicate detection, unique keys) can only
    # judge the records of ONE batch - this limitation is documented in the
    # README, never hidden.
    quality_section = _quality_section(config)
    quality_checks = quality_section["checks"]
    execution_mode = quality_section["execution_mode"]
    enforce_quality = (quality_section["enabled"]
                       and execution_mode == "fail_on_error")
    gate_rules = stage_rules(quality_checks, "source") \
        if (quality_section["enabled"] and (incremental or enforce_quality)) \
        else []
    transformed_gate_rules = stage_rules(quality_checks, "transformed") \
        if enforce_quality else []

    # A total batch count is only shown when it is genuinely known (every
    # source reported its record count) - it is never fabricated.
    total_batches = None
    record_counts = []
    for source in sources:
        metadata = get_source_connector(source["type"]).get_metadata(source)
        if not metadata.available or metadata.record_count is None:
            record_counts = None
            break
        record_counts.append(int(metadata.record_count))
    if record_counts is not None:
        total_batches = sum(max(1, math.ceil(count / batch_size))
                            if count else 1 for count in record_counts)

    counters = {"extracted": 0, "transformed": 0, "batch_no": 0}
    source_records: dict[str, int] = {}
    maxima: dict[str, Any] = {str(source["name"]): None
                              for source in incremental}
    last_transformed_columns: list[str] = []

    def _emit_batch_progress() -> None:
        _emit(progress, {"stage": "load", "status": "running",
                         "table": identity.get("table"),
                         "file": identity.get("file"), "mode": mode,
                         "destination_type": destination.type_name,
                         "batch": counters["batch_no"],
                         "total_batches": total_batches,
                         "records": counters["transformed"],
                         "extracted": counters["extracted"]})

    def _process_batch(source: dict, raw_batch: pd.DataFrame,
                       tracker) -> pd.DataFrame:
        """One batch: count, watermark capture, quality gate, transform."""
        counters["batch_no"] += 1
        counters["extracted"] += len(raw_batch)
        source_records[str(source["name"])] = \
            source_records.get(str(source["name"]), 0) + len(raw_batch)
        _emit(progress, {"stage": "extract", "source": source["name"],
                         "source_type": source["type"], "status": "success",
                         "records": source_records[str(source["name"])],
                         "partial": True})
        info = watermark_infos.get(str(source["name"]))
        if info is not None and len(raw_batch):
            candidate = _max_watermark_value(raw_batch, info["column"],
                                             source["name"])
            if candidate is not None:
                current = maxima.get(str(source["name"]))
                if current is None or candidate > current:
                    maxima[str(source["name"])] = candidate
        if gate_rules and len(raw_batch):
            results = run_quality_checks(raw_batch, gate_rules)
            failed = failed_error_rules(results)
            if failed:
                names = ", ".join(str(result["name"]) for result in failed)
                raise QualityGateError(
                    f"Quality gate failed on batch {counters['batch_no']} "
                    f"of source '{source['name']}': error-severity rule(s) "
                    f"{names} did not pass. The transaction was rolled back "
                    f"and the previous destination content and watermark are "
                    f"intact.")
        transformed = transformations.apply_transforms(raw_batch, steps,
                                       progress=progress,
                                       _batch_tracker=tracker)
        if transformed_gate_rules and len(transformed):
            results = run_quality_checks(transformed, transformed_gate_rules)
            failed = failed_error_rules(results)
            if failed:
                names = ", ".join(str(result["name"]) for result in failed)
                raise QualityGateError(
                    f"Quality enforcement failed on transformed batch "
                    f"{counters['batch_no']} of source '{source['name']}': "
                    f"error-severity rule(s) {names} did not pass "
                    f"(execution_mode: fail_on_error). The transaction was "
                    f"rolled back; warnings never block a run.")
        counters["transformed"] += len(transformed)
        if transformed.columns is not None and len(transformed.columns):
            last_transformed_columns.clear()
            last_transformed_columns.extend(str(column)
                                            for column in transformed.columns)
        _emit_batch_progress()
        return transformed

    def _empty_dataset_load() -> Any:
        """Full load path for an all-empty stream (exact full-mode parity)."""
        columns: list[str] | None = None
        for source in sources:
            metadata = get_source_connector(source["type"]).get_metadata(source)
            if metadata.available and metadata.columns is not None:
                columns = list(metadata.columns)
                break
        empty = pd.DataFrame(columns=columns or [])
        transformed = transformations.apply_transforms(empty, steps, progress=progress)
        if transformed.columns is not None and len(transformed.columns):
            last_transformed_columns.clear()
            last_transformed_columns.extend(str(column)
                                            for column in transformed.columns)
        return destination.load(transformed, target, mode)

    def _attempt() -> Any:
        """One full load attempt: fresh iterators, fresh tracker, commit."""
        tracker = _SeenKeyStore() if has_dedup else None
        try:
            # Probe the FIRST batch of every source: it fixes the column
            # union (multi-source concatenation needs it, exactly like
            # pd.concat) and lets the destination validate a refresh's first
            # dataset BEFORE its DELETE.
            probed: list[tuple[dict, pd.DataFrame | None, Any]] = []
            for source in sources:
                connector = get_source_connector(source["type"])
                info = watermark_infos.get(str(source["name"]))
                watermark = info["effective"] if info is not None else None
                raw_iter = connector.iter_batches(source, batch_size,
                                                  watermark=watermark)
                first = next(raw_iter, None)
                probed.append((source, first, raw_iter))
            if all(first is None for _s, first, _r in probed):
                # EVERY source is empty. The engine reproduces the exact
                # full-mode behaviour for an empty dataset (empty-refresh
                # protection, empty-file writes, table creation rules) by
                # running the full load path on an empty frame built from
                # the sources' declared columns. There are no records to
                # hold in memory - this is not a silent full fallback.
                log.info("Batch mode: every source is empty - running the "
                         "full load path on the empty dataset")
                return _empty_dataset_load()
            union: list[str] = []
            for _source, first, _rest in probed:
                if first is None:
                    continue
                for column in [str(column) for column in first.columns]:
                    if column not in union:
                        union.append(column)
            multi_source = len(sources) > 1

            def stream():
                for source, first, rest in probed:
                    batches = chain([first] if first is not None else [], rest)
                    for batch in batches:
                        if multi_source and union:
                            batch = batch.reindex(columns=union)
                        yield _process_batch(source, batch, tracker)

            return destination.load_batches(stream(), target, mode)
        finally:
            if tracker is not None:
                tracker.close()

    retry_count = [0]

    def _on_load_retry(attempt, max_retries, error_text):
        retry_count[0] += 1
        _emit(progress, {"stage": "retry", "attempt": attempt,
                         "max_retries": max_retries,
                         "description": f"batched load into {output_label}",
                         "error": error_text})

    # Retries re-run the WHOLE batched load (fresh iterators, fresh tracker)
    # - safe for the idempotent modes (refresh/upsert/overwrite) because
    # the previous attempt rolled back; append is not retried (an append
    # retry could duplicate already committed records).
    if mode in {"refresh", "upsert", "overwrite"}:
        load_result = run_with_retries(_attempt, retry_policy,
                                       f"batched load into {output_label}",
                                       on_retry=_on_load_retry)
    else:
        load_result = _attempt()

    loaded = load_result.records_written
    refresh_result = dict(load_result.details) \
        if load_result.load_mode == "refresh" and load_result.details else None
    duration = time.perf_counter() - started
    log.info("Loaded %d record(s) into %s '%s' [%s mode, %d batch(es)] "
             "in %.3f s", loaded, destination.display_name, output_label,
             mode, counters["batch_no"], duration)

    # WATERMARK UPDATE: only after the load committed (same rules as the
    # full mode - empty results never advance a watermark).
    for source in incremental:
        info = watermark_infos[str(source["name"])]
        candidate = maxima.get(str(source["name"]))
        if candidate is None:
            info["after"] = info["saved"]
            log.info("Watermark of source '%s' not advanced: no records "
                     "were extracted (previous watermark: %s)",
                     source["name"], _safe_display(info["saved"]))
            continue
        try:
            store.update(state_key, str(source["name"]), candidate)
        except StateStoreError as exc:
            raise StateStoreError(
                f"The destination load COMMITTED successfully, but the "
                f"watermark could not be saved: {exc} The next run will "
                f"re-extract the same records - rerunning with Upsert is "
                f"safe, an append rerun may duplicate them.") from exc
        info["after"] = candidate
        info["advanced"] = True
        log.info("Watermark of source '%s' advanced to %s",
                 source["name"], _safe_display(candidate))

    log.info("=== Pipeline '%s' finished successfully in %.3f s ===",
             pipeline_name, duration)

    success_event = {"stage": "load", "status": "success", "records": loaded,
                     "table": identity.get("table"),
                     "file": identity.get("file"), "mode": mode,
                     "destination_type": destination.type_name,
                     "batches": counters["batch_no"],
                     "retries": retry_count[0]}
    if refresh_result is not None:
        success_event.update(refresh_result)
    if load_result.records_inserted is not None:
        success_event["inserted"] = load_result.records_inserted
        success_event["updated"] = load_result.records_updated
    _emit(progress, success_event)

    # Read back a small preview of the real destination (or, when no
    # read-back exists, an honest note: the full transformed dataset was
    # never materialized in batch mode, so only the destination or nothing
    # can be shown - never a fabricated preview).
    output_preview = {"source": target["type"],
                      "label": f"{destination.display_name} read-back",
                      "frame": None}
    try:
        read_back = destination.preview_destination(target, limit=PREVIEW_ROWS)
        output_preview["frame"] = read_back
        if read_back is None:
            raise LoadError(
                f"Destination '{target['type']}' offers no read-back preview.")
    except ETLError as exc:
        log.warning("Destination read-back unavailable (%s)",
                    sanitize_error_text(str(exc)))
        fallback = pd.DataFrame(columns=last_transformed_columns)
        output_preview = {"source": "transformed",
                          "label": "Transformed output preview (batch mode: "
                                   "the full dataset was not materialized; "
                                   "this shows the transformed columns)",
                          "frame": fallback.head(PREVIEW_ROWS).copy()}

    _emit(progress, {"stage": "pipeline", "status": "success",
                     "records": loaded, "duration": duration,
                     "batches": counters["batch_no"],
                     "extracted": counters["extracted"]})

    destination_summary = {
        "type": destination.type_name,
        "display_name": destination.display_name,
        **identity,
        "mode": mode,
        "records_written": loaded,
        "records_removed": load_result.records_removed,
        "committed": load_result.committed,
        "duration_s": load_result.duration_s,
        "details": dict(load_result.details),
    }

    # Phase 3.7: batch runs are single-destination by definition, so the
    # per-destination result list carries exactly this one destination.
    batch_destination_result = {
        "name": str(target.get("name") or "destination_1"),
        **destination_summary,
        "status": "success",
        "records_inserted": load_result.records_inserted,
        "records_updated": load_result.records_updated,
        "rolled_back": False,
        "retries": retry_count[0],
        "error": None,
        "error_category": None,
    }
    return {
        "pipeline": pipeline_name,
        "sources": [(source["name"], source["type"]) for source in sources],
        "source_details": [{"name": source["name"],
                            "type": source["type"],
                            "records": source_records.get(str(source["name"]), 0)}
                           for source in sources],
        "source_previews": [],      # batch mode never materializes full frames
        "extracted": counters["extracted"],
        "transform_details": [],
        "transformed": counters["transformed"],
        "loaded": loaded,
        "load_mode": mode,
        "refresh": refresh_result,
        "output_preview": output_preview,
        "duration": duration,
        "table": identity.get("table"),
        "destination": destination_summary,
        "records_removed": load_result.records_removed,
        "batches": counters["batch_no"],
        "batch_size": batch_size,
        "inserted": load_result.records_inserted,
        "updated": load_result.records_updated,
        "retries": retry_count[0],
        "watermarks": {name: {key: value for key, value in info.items()}
                       for name, info in watermark_infos.items()},
        "execution": _execution_summary(
            {**execution, "batch": {"enabled": True, "size": batch_size}},
            retry_policy),
        # Phase 3.7 additions (single destination by definition):
        "destinations": [batch_destination_result],
        "destinations_total": 1,
        "destinations_succeeded": 1,
        "destinations_failed": 0,
        "overall_status": "success",
    }
