"""Reusable interface components: page headers, section labels, status
chips, metric grids, the pipeline flow strip, result summary, source
and destination cards, and the single-pipeline run control.
"""

from __future__ import annotations

import html as _html
import itertools
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any
import streamlit as st
import etl  # noqa: E402  (shared engine - the interface has no second one)
from connectors import DESTINATION_CONNECTORS, SOURCE_CONNECTORS

from ui.services.display import (  # noqa: F401
    DESTINATION_LABELS,
    LOAD_MODE_LABELS,
    SOURCE_EXPLANATIONS,
    SOURCE_LABELS,
    mysql_source_dsn,
    parse_database_name,
    sanitize_error,
    transform_display,
)

from ui.theme import (  # noqa: F401
    CHIP_LABELS,
    _status_class,
)

import ui.state as _ui_state  # noqa: F401

def section_label(title: str) -> None:
    """Prominent, letter-spaced section heading (text only, no emoji)."""
    st.markdown(f'<div class="etl-section">{_html.escape(str(title))}</div>',
                unsafe_allow_html=True)

def config_read_error(exc: Exception, context: str = "") -> None:
    """The ONE canonical 'the active configuration could not be read' error
    block, shared by every page that loads the active configuration.

    Shows the same readable recovery message (fix the file or restore a
    backup from backups/, then reload) followed by the SANITIZED engine
    diagnostics - never a raw exception, which can embed paths, DSNs or
    record values. ``context`` states what cannot be done while the
    configuration is unreadable (e.g. "before mapping").
    """
    st.error("The active configuration could not be read - fix it (or "
             "restore a backup from the backups/ folder) and reload the "
             "page" + (f" {context}" if context else "") + ".")
    with st.expander("Diagnostic details"):
        st.code(sanitize_error(exc))

def status_chip(status: str) -> str:
    """Small colored status pill with a whitelisted state class."""
    safe_status = _status_class(status)
    label = CHIP_LABELS.get(safe_status, "unknown" if safe_status == "pending"
                            and str(status) != "pending" else safe_status)
    return (f'<span class="etl-chip {safe_status}">'
            f'{_html.escape(str(label))}</span>')

def _inline(text: Any) -> str:
    """Escape text and render `code` / **bold** spans (safe inline HTML)."""
    out = _html.escape(str(text))
    out = re.sub(r"`([^`]+)`", r"<code>\1</code>", out)
    return re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", out)

def page_header(title: str, subtitle: str | None = None,
                right_html: str = "") -> None:
    """Compact page header: big title, one muted line, optional chips."""
    sub = f'<div class="etl-sub">{_inline(subtitle)}</div>' if subtitle else ""
    st.markdown(
        f'<div class="etl-header"><div><div class="etl-title">'
        f'{_html.escape(title)}</div>{sub}</div>'
        f'<div class="etl-header-right">{right_html}</div></div>',
        unsafe_allow_html=True)

_KV_ROW = re.compile(r"^\*\*(.+?):\*\*\s*(.*)$", re.S)

_STATUS_CHIP_HTML = re.compile(
    r'<span class="etl-chip (pending|running|success|failed|partial_failure)">'
    r'([^<>]*)</span>'
)

def kv_grid(rows: list[str]) -> str:
    """Turn key/value rows into a safe two-column HTML grid.

    Only a complete status-chip string emitted by :func:`status_chip` is
    allowed through as HTML. Every other value is escaped and formatted as
    limited inline text. A substring such as ``class=etl-chip`` is not a
    trust boundary.
    """
    cells = []
    for row in rows:
        match = _KV_ROW.match(str(row))
        if not match:
            continue
        label, value = match.groups()
        chip_match = _STATUS_CHIP_HTML.fullmatch(value.strip())
        if chip_match:
            chip_status, chip_label = chip_match.groups()
            expected_label = CHIP_LABELS.get(chip_status, chip_status)
            value_html = (status_chip(chip_status)
                          if chip_label == expected_label else _inline(value))
        else:
            value_html = _inline(value)
        cells.append(f'<div class="k">{_html.escape(label)}</div>'
                     f'<div class="v">{value_html}</div>')
    return f'<div class="etl-kv">{"".join(cells)}</div>'

def render_metrics(slot, state: dict, view: dict) -> None:
    """Pipeline name, status, records and duration (st.metric row)."""
    labels = {"idle": "Not run yet", "running": "Running...",
              "success": "Success", "failed": "Failed",
              "partial_failure": "Partial failure"}
    summary = state.get("summary")
    row = slot.columns(4)
    overall = state.get("overall_status")
    if overall == "partial_failure":
        status_label = "Partial failure"
    elif overall == "failed":
        status_label = "Failed (destinations)"
    else:
        status_label = labels.get(state["run_state"], state["run_state"])
    row[0].metric("Pipeline status", status_label)
    if summary:
        row[1].metric("Records loaded", str(summary.get("loaded", "—")))
        duration = summary.get("duration")
        row[2].metric("Duration", f"{duration:.3f} s" if duration is not None else "—")
    else:
        row[1].metric("Records loaded", "—")
        row[2].metric("Duration", "—")
    # Phase 3.3: the destination metric shows the generic output identity
    # (schema.table / file table / output file) - not only tables.
    # Phase 3.7: a multi-destination pipeline shows the destination COUNT.
    configured_targets = view.get("targets") or [view["target"]]
    if len(configured_targets) > 1:
        destination_value = f"{len(configured_targets)} destinations"
    else:
        destination_value = view["target"].get("summary") \
            or view["target"]["table"]
    row[3].metric("Destination", destination_value)

def _node(label: str, sub: str, status: str) -> str:
    safe_status = _status_class(status)
    return (f'<div class="etl-node {safe_status}">'
            f'<div class="etl-t">{_html.escape(str(label))}</div>'
            f'<div class="etl-c">{_html.escape(str(sub))}</div></div>')

def _arrow() -> str:
    return '<div class="etl-arrow"></div>'

def _aggregate(source_names: list[str], state: dict) -> str:
    """Combined status of the source cards, for the EXTRACTION node."""
    statuses = [_status_class(state["sources"].get(name, {}).get("status"))
                for name in source_names]
    if "failed" in statuses:
        return "failed"
    if "running" in statuses:
        return "running"
    if statuses and all(status == "success" for status in statuses):
        return "success"
    return "pending"

def render_flow_strip(state: dict, view: dict) -> str:
    """The visual data flow: one node per registered source connector ->
    EXTRACTION -> COMBINATION -> TRANSFORMATIONS -> LOADING -> destination
    OUTPUT, with real record counts as soon as they are available."""
    source_statuses = {}
    for source in view["sources"]:
        entry = state["sources"].get(source["name"], {})
        source_statuses[source["name"]] = entry

    source_nodes = []
    # One node per CONFIGURED source (stacked); when nothing is configured,
    # every registered connector is shown as "not configured" so the empty
    # state still explains what the pipeline can read.
    for source in view["sources"]:
        connector_class = SOURCE_CONNECTORS.get(source["type"])
        label = (connector_class.display_name if connector_class
                 else source["type"].upper())
        entry = source_statuses.get(source["name"], {})
        status = _status_class(entry.get("status", "pending"))
        records = entry.get("records")
        if status == "success" and records is not None:
            sub = f"{records} records"
        elif status == "running":
            sub = "extracting..."
        elif status == "failed":
            sub = "failed"
        else:
            sub = "waiting"
        source_nodes.append(_node(label, sub, status))
    if not view["sources"]:
        for connector_class in SOURCE_CONNECTORS.values():
            source_nodes.append(_node(connector_class.display_name,
                                      "not configured", "pending"))
    nodes = [f'<div class="etl-stack">{"".join(source_nodes)}</div>']

    extract_status = _aggregate([s["name"] for s in view["sources"]], state)
    nodes.append(_arrow())
    nodes.append(_node("EXTRACTION", f"{len(view['sources'])} sources",
                       extract_status))
    nodes.append(_arrow())

    combine = state["combine"]
    combine_sub = (f"{state['combine_records']} records"
                   if combine == "success" and state["combine_records"] is not None
                   else "single table")
    nodes.append(_node("COMBINATION", combine_sub, combine))
    nodes.append(_arrow())

    step_statuses = [_status_class(entry.get("status"))
                     for entry in state["steps"].values()]
    if "failed" in step_statuses:
        transform_status = "failed"
    elif "running" in step_statuses:
        transform_status = "running"
    elif (view["transforms"] and len(step_statuses) == len(view["transforms"])
            and all(status == "success" for status in step_statuses)):
        transform_status = "success"
    else:
        transform_status = "pending"
    transform_sub = (f"{len(view['transforms'])} steps"
                     if view["transforms"] else "no step configured")
    if transform_status == "success":
        # Progress callbacks run before etl.run() returns its final summary.
        # Read the count from the last completed transform event instead.
        completed_steps = [
            (index, entry) for index, entry in state["steps"].items()
            if entry.get("status") == "success"
        ]
        if completed_steps:
            last_index, last_step = max(completed_steps, key=lambda item: item[0])
            transform_sub = f"{last_step.get('records', '—')} records"
        else:
            transform_sub = (f"{state['combine_records']} records"
                             if state.get("combine_records") is not None
                             else "completed")
    nodes.append(_node("TRANSFORMATIONS", transform_sub, transform_status))
    nodes.append(_arrow())

    load = state["load"]
    configured_targets = view.get("targets") or [view["target"]]
    load_sub = (f"mode: {load.get('mode') or view['target']['mode']}"
                if len(configured_targets) == 1 else
                f"{len(configured_targets)} destinations")
    if load.get("batch") is not None:
        # Batch counters come from the streaming loader; unknown totals stay
        # unknown rather than being estimated from the number of sources.
        load_sub = f"batch {load.get('batch')}"
        if load.get("total_batches") is not None:
            load_sub += f"/{load.get('total_batches')}"
        if load.get("processed") is not None:
            load_sub += f" · {load.get('processed')} processed"
    elif len(configured_targets) > 1:
        destination_statuses = [
            _status_class(state.get("destinations", {}).get(
                target.get("name"), {}).get("status"))
            for target in configured_targets
        ]
        # "Completed" means a destination successfully produced its output.
        # Failed attempts are reported separately so a failed write is never
        # counted as a completed destination.
        completed = destination_statuses.count("success")
        failed = destination_statuses.count("failed")
        load_sub = f"{completed}/{len(configured_targets)} destinations completed"
        if failed:
            load_sub += f" · {failed} failed"
    nodes.append(_node("LOADING", load_sub, load.get("status", "pending")))
    nodes.append(_arrow())

    # Phase 3.7: the destination fan-out. One stacked node per configured
    # destination with its REAL per-destination status; the overall chip
    # summarizes the fan-out (success / partial failure / failed). A failed
    # destination never changes the state of the others on the strip.
    # A SINGLE-destination pipeline keeps its historical OUTPUT node.
    if len(configured_targets) == 1:
        loaded = load.get("records")
        destination_label = DESTINATION_LABELS.get(view["target"]["type"],
                                                   view["target"]["type"].upper())
        destination_identity = (view["target"].get("summary")
                                or view["target"].get("file")
                                or view["target"].get("table") or "destination")
        destination_sub = destination_identity
        if load.get("status") == "success" and loaded is not None:
            destination_sub = f"{loaded} records · {destination_identity}"
        elif load.get("status") == "running":
            destination_sub = "loading..."
        elif load.get("status") == "failed":
            destination_sub = "failed"
        nodes.append(_node(f"{destination_label.upper()} OUTPUT",
                           destination_sub, load.get("status", "pending")))
        return f'<div class="etl-flow">{"".join(nodes)}</div>'

    fanout_statuses = []
    destination_nodes = []
    for target_view in configured_targets:
        name = target_view.get("name", "(unnamed)")
        entry = state["destinations"].get(name, {})
        status = _status_class(entry.get("status"))
        fanout_statuses.append(status)
        if status == "success" and entry.get("records") is not None:
            sub = f"{entry['records']} records · {entry.get('mode') or '?'}"
        elif status == "running":
            sub = f"loading... · {entry.get('mode') or '?'}"
        elif status == "failed":
            sub = "failed"
        else:
            sub = f"{entry.get('mode') or target_view['mode']} · waiting"
        label = DESTINATION_LABELS.get(target_view["type"],
                                       target_view["type"].upper())
        destination_nodes.append(_node(f"{label}: {name}", sub, status))
    nodes.append(f'<div class="etl-stack">{"".join(destination_nodes)}</div>')

    if "failed" in fanout_statuses and "success" in fanout_statuses:
        overall_strip = "partial_failure"
    elif "failed" in fanout_statuses:
        overall_strip = "failed"
    elif fanout_statuses and all(status == "success"
                                 for status in fanout_statuses):
        overall_strip = "success"
    elif "running" in fanout_statuses:
        overall_strip = "running"
    else:
        overall_strip = "pending"
    succeeded = fanout_statuses.count("success")
    failed = fanout_statuses.count("failed")
    overall_sub = f"{succeeded}/{len(configured_targets)} destinations completed"
    if failed:
        overall_sub += f" · {failed} failed"
    nodes.append(_node("FAN-OUT", overall_sub, overall_strip))

    return f'<div class="etl-flow">{"".join(nodes)}</div>'

def _resolved_state_path(execution: dict) -> str | None:
    """The configured watermark state file, resolved like the engine does.

    Relative paths resolve against the configuration file's directory (the
    engine's own convention); the returned path is only used for the
    read-only watermark display and is never a credential.
    """
    raw = str((execution or {}).get("state_path") or etl.DEFAULT_STATE_PATH)
    path = Path(raw)
    if not path.is_absolute():
        path = _ui_state.active_config_path().parent / path
    return str(path)

def _format_scalar(value: Any) -> str:
    """A watermark scalar for the interface (never a credential)."""
    if value is None:
        return "(none)"
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return str(value)

def render_result_summary(state: dict) -> None:
    """Execution summary shown under the run control after a run."""
    if state["run_state"] in {"success", "partial_failure", "failed"} \
            and state.get("summary"):
        summary = state["summary"]
        overall = summary.get("overall_status") or "success"
        destinations = summary.get("destinations") or []
        if overall == "success":
            st.success("Pipeline completed successfully.")
        elif overall == "partial_failure":
            st.warning(
                "Pipeline completed with a PARTIAL FAILURE: some "
                "destinations failed. Every destination that succeeded is "
                "committed and stays committed - SmartETL has no global "
                "transaction across destinations.")
        else:
            st.error(
                "Pipeline failed for ALL destinations. Nothing new was "
                "written; the previous destination content is intact.")
        with st.container(border=True):
            lines = []
            for detail in summary.get("source_details", []):
                lines.append(f"- **{detail['name']}** ({detail['type']}): "
                             f"**{detail['records']}** records extracted.")
            lines.append(f"- Combined: **{summary['extracted']}** records.")
            lines.append(f"- Transformations: **{summary['transformed']}** "
                         "records remaining.")
            if len(destinations) > 1:
                lines.append(f"- Destinations: "
                             f"**{summary.get('destinations_succeeded', 0)}** "
                             f"succeeded, "
                             f"**{summary.get('destinations_failed', 0)}** "
                             f"failed (overall: **{overall}**).")
            else:
                lines.append(f"- Load mode: **{summary['load_mode']}**.")
            if summary.get("batches") is not None:
                lines.append(f"- Batch processing: **{summary['batches']}** "
                             f"batch(es) of up to "
                             f"{summary.get('batch_size', '?')} records.")
            if summary.get("inserted") is not None:
                lines.append(f"- Upsert: **{summary['inserted']}** inserted, "
                             f"**{summary['updated']}** updated.")
            for name, info in (summary.get("watermarks") or {}).items():
                state_word = "advanced" if info.get("advanced") \
                    else "not advanced"
                lines.append(
                    f"- Watermark `{name}` [{info.get('column')}]:\n"
                    f"  {_format_scalar(info.get('saved'))} -> "
                    f"{_format_scalar(info.get('after'))} ({state_word}).")
            if summary.get("retries"):
                lines.append(f"- Transient failures recovered by retry: "
                             f"**{summary['retries']}**.")
            if summary["load_mode"] == "refresh" and summary.get("refresh"):
                refresh = summary["refresh"]
                lines.append(f"- Records before the refresh: "
                             f"**{refresh['before']}**.")
                lines.append(f"- Records deleted: **{refresh['deleted']}**; "
                             f"records inserted: **{refresh['inserted']}**.")
                committed = "committed" if refresh.get("committed") \
                    else "NOT committed"
                lines.append(f"- Transaction: **{committed}**. Final record "
                             f"count in `{summary['table']}`: "
                             f"**{refresh['final_count']}**.")
            elif len(destinations) > 1 or overall != "success":
                for result in destinations:
                    location = (f"{result.get('schema')}."
                                f"{result.get('table')}"
                                if result.get("schema") and result.get("table")
                                else result.get("table") or result.get("file")
                                or "?")
                    if result.get("status") == "success":
                        written = result.get("records_written", 0)
                        lines.append(f"- **{result['name']}** "
                                     f"({result.get('type')}): "
                                     f"**{written}** record(s) written into "
                                     f"`{location}` "
                                     f"[{result.get('mode')}] - committed.")
                    else:
                        lines.append(f"- **{result['name']}** "
                                     f"({result.get('type')}): FAILED - "
                                     f"{sanitize_error(result.get('error') or 'unknown error')}")
            else:
                lines.append(f"- Destination: **{summary['loaded']}** records "
                             f"written into `{summary.get('table') or summary.get('destination', {}).get('file', '')}` "
                             "(existing records kept).")
            lines.append(f"- Duration: **{summary['duration']:.3f}** seconds.")
            st.markdown("\n".join(lines))
        with st.expander("Execution details"):
            st.markdown("**Sources**")
            for detail in summary.get("source_details", []):
                st.markdown(f"- {detail['name']} ({detail['type']}): "
                            f"{detail['records']} record(s)")
            st.markdown("**Transformations, in execution order**")
            for detail in summary.get("transform_details", []):
                if detail.get("status") == "success":
                    st.markdown(f"- {detail['index']}. {detail['name']}: "
                                f"{detail.get('records')} record(s) after the step")
                else:
                    st.markdown(f"- {detail['index']}. {detail['name']}: failed "
                                f"({sanitize_error(detail.get('error') or
                                                   'unknown error')})")
            if len(destinations) > 1 or overall != "success":
                st.markdown("**Destination results**")
                for result in destinations:
                    st.markdown(
                        f"- {result.get('name')} ({result.get('type')}, "
                        f"{result.get('mode')}): {result.get('status')}"
                        + (f", {result.get('records_written')} record(s), "
                           f"duration {result.get('duration_s'):.3f} s"
                           if result.get("status") == "success"
                           and result.get("duration_s") is not None else "")
                        + (f" - {sanitize_error(result.get('error') or 'unknown error')}"
                           if result.get("status") != "success" else ""))
            else:
                st.markdown("**Target**")
                if summary["load_mode"] == "refresh" and summary.get("refresh"):
                    refresh = summary["refresh"]
                    st.markdown(f"- Refresh of `{summary['table']}`: "
                                f"{refresh['before']} before, "
                                f"{refresh['deleted']} deleted, "
                                f"{refresh['inserted']} inserted")
                else:
                    st.markdown(f"- Appended {summary['loaded']} record(s) into "
                                f"`{summary['table']}`")
            st.markdown(f"- Total duration: {summary['duration']:.3f} s")
            st.caption("The complete log (with timestamps) is written to "
                       "logs/etl.log.")
    elif state["run_state"] == "failed" and not state.get("summary"):
        st.error(f"Pipeline failed at: "
                 f"{state.get('failed_stage') or 'unknown stage'}.")
        if state.get("rolled_back"):
            st.warning("The refresh transaction was rolled back: the previous "
                       "content of the destination table is intact.")
        with st.expander("Diagnostic details"):
            st.code(state.get("error") or "No diagnostic information available.")
        st.caption("Check `logs/etl.log` for the full log and verify your `.env` "
                   "variables (MYSQL_DSN, POSTGRES_DSN). The pipeline stopped at "
                   "the failed stage; later stages did not run.")

def _source_preview(state: dict, view: dict, source_name: str):
    """Small preview of the records actually extracted from one source."""
    summary = state.get("summary")
    if state["run_state"] not in {"success", "partial_failure", "failed"} or not summary:
        return None, None
    for preview in summary.get("source_previews", []):
        if preview["name"] == source_name:
            return preview.get("frame"), preview.get("records")
    return None, None

def _file_availability(path_value: Any) -> str:
    """Quick availability of a configured file (existence only, no parsing)."""
    file_path = Path(str(path_value or ""))
    if not file_path.is_absolute():
        file_path = _ui_state.active_config_path().parent / file_path
    return "available" if file_path.is_file() else "missing"

def _source_card_rows(source: dict) -> list[str]:
    """Connector-specific configuration rows of one source card.

    Phase 3.1: the rows depend on the connector's declared explorer kind -
    never on a hardcoded type name. Phase 3.2: file sources (CSV, JSON,
    Excel, Parquet) and database sources (MySQL, PostgreSQL, SQLite) show
    their connector's own configuration keys, so a newly registered
    connector of a known kind gets a correct card automatically.
    """
    connector_class = SOURCE_CONNECTORS.get(source["type"])
    if connector_class is None:
        return []
    rows: list[str] = []

    if connector_class.explorer_kind == "mongodb":
        uri_variable = source.get("uri_variable")
        if uri_variable:
            rows.append(f"**Connection variable:** `${{{uri_variable}}}`")
        elif source.get("uri_configured"):
            rows.append("**Connection:** configured (URI hidden)")
        else:
            rows.append("**Connection:** not configured")
        rows.append(f"**Database:** `{source.get('database', '')}`")
        rows.append(f"**Collection:** `{source.get('collection', '')}`")
        if source.get("filter_configured"):
            rows.append("**Filter:** configured (details in config.yaml)")
        if source.get("projection_configured"):
            rows.append("**Projection:** configured (details in config.yaml)")

    if connector_class.explorer_kind == "database":
        if "raw_dsn" in source:
            dsn = mysql_source_dsn(source)
            database = parse_database_name(dsn) if dsn else None
            database_label = (database or
                              "(set the DSN environment variable to show it)")
            rows.append(f"**Database:** {database_label}")
        if source.get("path"):
            rows.append(f"**File:** `{source['path']}` "
                        f"({_file_availability(source['path'])}, read-only)")
        if source.get("schema"):
            rows.append(f"**Schema:** `{source['schema']}`")
        if source.get("table"):
            rows.append(f"**Table:** `{source['table']}`")
        if source.get("query"):
            rows.append(f"**Query:** `{source['query']}`")

    if connector_class.explorer_kind == "file":
        rows.append(f"**File:** `{source.get('file_name', source.get('path', ''))}` "
                    f"({_file_availability(source.get('path', ''))})")
        if source.get("separator"):
            rows.append(f"**Separator:** `{source['separator']}`")
        if source.get("structure"):
            rows.append(f"**Structure:** `{source['structure']}`")
        if source.get("encoding"):
            rows.append(f"**Encoding:** `{source['encoding']}`")
        if source.get("sheet_name"):
            rows.append(f"**Sheet:** `{source['sheet_name']}`")
        elif source.get("sheet_index") is not None:
            rows.append(f"**Sheet index:** `{source['sheet_index']}`")

    return rows

def render_sources(state: dict, view: dict) -> None:
    """Sources tab: one compact card per configured source."""
    if not view["sources"]:
        st.caption("No source is configured in config.yaml.")
        return
    columns = st.columns(min(len(view["sources"]), 2))
    for column, source in zip(itertools.cycle(columns), view["sources"]):
        entry = state["sources"].get(source["name"], {})
        with column.container(border=True):
            label = SOURCE_LABELS.get(source["type"], source["type"].upper())
            st.markdown(
                f'<div class="etl-card-title">{_html.escape(label)}'
                f'{status_chip(entry.get("status", "pending"))}</div>'
                f'<div class="etl-card-sub">{_html.escape(source["name"])} · '
                f'{_html.escape(SOURCE_EXPLANATIONS.get(source["type"], "Configured data source."))}'
                f'</div>',
                unsafe_allow_html=True)
            rows = _source_card_rows(source)
            records = entry.get("records")
            rows.append(f"**Records extracted:** "
                        f"{records if records is not None else '—'}")
            st.markdown(kv_grid(rows), unsafe_allow_html=True)

            preview, _ = _source_preview(state, view, source["name"])
            if preview is not None and not preview.empty:
                st.dataframe(preview, hide_index=True, height=180)
            else:
                st.caption("Run the pipeline to preview the records this "
                           "source provides.")

def render_transforms(state: dict, view: dict) -> None:
    """Transformations tab: the steps as a vertical timeline, in run order."""
    if not view["transforms"]:
        st.caption("No transformation is configured: records pass through "
                   "unchanged.")
        return
    items = []
    for index, step in enumerate(view["transforms"], start=1):
        display = transform_display(step)
        entry = state["steps"].get(index, {})
        status = entry.get("status", "pending")
        records = entry.get("records")
        meta = []
        if display.get("detail"):
            meta.append(_inline(display["detail"]))
        if records is not None:
            meta.append(f"{records} records after this step")
        meta_html = (f'<div class="etl-step-meta">{" · ".join(meta)}</div>'
                     if meta else "")
        items.append(
            f'<div class="etl-step {_status_class(status)}">'
            f'<div class="etl-step-n">{index}</div>'
            f'<div class="etl-step-body"><div class="etl-step-head">'
            f'<span class="etl-step-title">{_html.escape(display["title"])}</span>'
            f'{status_chip(status)}</div>'
            f'<div class="etl-step-desc">{_inline(display["description"])}</div>'
            f'{meta_html}</div></div>')
    with st.container(border=True):
        st.markdown(f'<div class="etl-steps">{"".join(items)}</div>',
                    unsafe_allow_html=True)
    st.caption("Steps run top to bottom, generated live from config.yaml.")

def _destination_card_rows(result: dict) -> list[str]:
    """Key/value rows of ONE per-destination result card (Phase 3.7).

    Only values the pipeline really reported are shown - counters the
    connector did not calculate stay out of the card.
    """
    location = (f"{result.get('schema')}.{result.get('table')}"
                if result.get("schema") and result.get("table")
                else result.get("table") or result.get("file") or "?")
    rows = [f"**Destination:** `{location}`"]
    if result.get("kind") == "database" and result.get("file"):
        rows.append(f"**Database file:** `{result['file']}`")
    rows.append(f"**Loading mode:** {result.get('mode') or '?'}")
    if result.get("status") == "success":
        written = result.get("records_written")
        rows.append(f"**Records written:** "
                    f"{written if written is not None else '—'}")
        if result.get("records_inserted") is not None:
            rows.append(f"**Records inserted / updated:** "
                        f"{result['records_inserted']} / "
                        f"{result.get('records_updated')}")
        if result.get("records_removed") is not None:
            rows.append(f"**Records removed:** {result['records_removed']} "
                        f"(replaced content)")
        if result.get("committed") is not None:
            rows.append(f"**Transaction:** "
                        f"{'committed' if result['committed'] else 'not committed'}")
        if result.get("duration_s") is not None:
            rows.append(f"**Duration:** {result['duration_s']:.3f} s")
        details = result.get("details") or {}
        if details.get("size_bytes") is not None:
            rows.append(f"**Output file size:** {details['size_bytes']} bytes")
    else:
        rows.append(f"**Error:** {sanitize_error(result.get('error') or 'unknown error')}")
        if result.get("rolled_back"):
            rows.append("**Transaction:** rolled back - this destination's "
                        "previous data is intact.")
        else:
            rows.append("**Transaction:** nothing was committed by this "
                        "destination.")
        if result.get("duration_s") is not None:
            rows.append(f"**Duration:** {result['duration_s']:.3f} s")
    return rows

def render_final_output(state: dict, view: dict) -> None:
    """FINAL OUTPUT section: one card per destination, refresh numbers,
    preview.

    Phase 3.7: a multi-destination pipeline renders one card per configured
    destination with its REAL status - a destination that succeeded is
    shown as committed even when another one failed (there is no global
    rollback across destinations). A single-destination pipeline keeps the
    historical card.
    """
    configured_targets = view.get("targets") or [view["target"]]
    summary = state.get("summary")
    destinations = (summary or {}).get("destinations") or []
    live_results = state.get("destinations") or {}

    if len(configured_targets) > 1:
        for target_view in configured_targets:
            name = target_view.get("name", "(unnamed)")
            # Real result from the summary, falling back to the live event
            # state while the run is still going (never fabricated).
            result = next((entry for entry in destinations
                           if entry.get("name") == name), None)
            entry = live_results.get(name, {})
            status = (result or entry).get("status", "pending")
            label = DESTINATION_LABELS.get(target_view["type"],
                                           target_view["type"].upper())
            with st.container(border=True):
                st.markdown(
                    f'<div class="etl-card-title">{_html.escape(label)}: '
                    f'{_html.escape(name)}'
                    f'<span class="etl-tag output">'
                    f'{_html.escape(target_view["type"])}</span>'
                    f'{status_chip(status)}</div>'
                    f'<div class="etl-card-sub">Fan-out destination '
                    f'<code>{_html.escape(str(target_view.get("summary") or target_view["table"]))}</code> '
                    f'loaded with its own transaction.</div>',
                    unsafe_allow_html=True)
                if result is not None:
                    rows = _destination_card_rows(result)
                else:
                    rows = [f"**Destination:** "
                            f"`{target_view.get('summary') or target_view['table']}`",
                            f"**Loading mode:** {entry.get('mode') or target_view['mode']}"]
                    records = entry.get("records")
                    rows.append(f"**Records written:** "
                                f"{records if records is not None else '—'}")
                    if entry.get("error"):
                        rows.append(f"**Error:** {entry['error']}")
                st.markdown(kv_grid(rows), unsafe_allow_html=True)
        st.caption("Each destination committed (or failed) in its OWN "
                   "transaction or atomic file write. A destination that "
                   "succeeded stays committed even when another failed - "
                   "credentials stay in your environment variables and are "
                   "never displayed here.")
        # Preview from the first successful destination (when available).
        if state["run_state"] in {"success", "partial_failure"} and summary and \
                summary.get("output_preview") and \
                summary["output_preview"].get("frame") is not None:
            preview = summary["output_preview"]
            st.caption(f"{preview['label']} - first "
                       f"{len(preview['frame'])} record(s)")
            st.dataframe(preview["frame"], hide_index=True, height=200)
        return

    target = view["target"]
    load = state["load"]
    # Keep the historical single-output card connected to the per-target
    # event state, including the implicit destination_1 legacy target.
    target_name = str((configured_targets[0] or {}).get("name")
                      or "destination_1")
    target_entry = live_results.get(target_name, {})
    if target_entry and load.get("status") in {None, "pending"}:
        load = {**load, **target_entry}
    destination = (summary or {}).get("destination") or {}
    # Phase 3.1: the destination card comes from the registry, so a newly
    # registered destination is displayed without changing this function.
    destination_label = DESTINATION_LABELS.get(target["type"],
                                               target["type"].upper())
    identity = (destination.get("schema") and destination.get("table")
                and f"{destination['schema']}.{destination['table']}") \
        or destination.get("table") or destination.get("file") \
        or target.get("summary") or target["table"]
    with st.container(border=True):
        st.markdown(
            f'<div class="etl-card-title">{_html.escape(destination_label)}'
            f'<span class="etl-tag output">{_html.escape(target["type"])}</span>'
            f'{status_chip(load.get("status", "pending"))}</div>'
            f'<div class="etl-card-sub">Cleaned records are written to '
            f'<code>{_html.escape(str(identity))}</code> after each '
            f'successful run.</div>', unsafe_allow_html=True)
        rows = [f"**Destination:** `{identity}`"]
        if destination.get("kind") == "database" and destination.get("file"):
            rows.append(f"**Database file:** `{destination['file']}`")
        rows.append(f"**Loading mode:** "
                    f"{destination.get('mode') or load.get('mode') or target['mode']}")
        records_written = destination.get("records_written",
                                          load.get("records"))
        rows.append(f"**Records written:** "
                    f"{records_written if records_written is not None else '—'}")
        records_removed = destination.get("records_removed")
        if records_removed is not None:
            rows.append(f"**Records removed:** {records_removed} "
                        f"(replaced content)")
        if load.get("error"):
            rows.append(f"**Error:** {sanitize_error(load['error'])}")
        if load.get("status") == "failed" and load.get("rolled_back"):
            rows.append("**Transaction:** rolled back; previous destination "
                        "content was preserved")
        refresh_details = load.get("refresh") or (summary or {}).get("refresh")
        if load.get("status") == "success" and refresh_details:
            required = ("before", "deleted", "inserted", "committed", "final_count")
            if all(key in refresh_details for key in required):
                rows.append(f"**Records before refresh:** {refresh_details['before']}")
                rows.append(f"**Records deleted:** {refresh_details['deleted']}")
                rows.append(f"**Records inserted:** {refresh_details['inserted']}")
                rows.append(f"**Transaction:** "
                            f"{'committed' if refresh_details.get('committed') else 'not committed'}")
                rows.append(f"**Final record count:** {refresh_details['final_count']}")
        if destination.get("kind") == "file" and \
                destination.get("details", {}).get("size_bytes") is not None:
            rows.append(f"**Output file size:** "
                        f"{destination['details']['size_bytes']} bytes")
        duration = state.get("duration")
        rows.append(f"**Duration:** {f'{duration:.3f} s' if duration is not None else '—'}")
        st.markdown(kv_grid(rows), unsafe_allow_html=True)
        st.caption("Credentials stay in your environment variables and are "
                   "never displayed here.")

    # Preview of the final output: a real read-back from the destination when
    # it offers one (PostgreSQL/SQLite/DuckDB/Parquet), otherwise the
    # transformed dataset, clearly labeled as NOT a destination read-back.
    if state["run_state"] in {"success", "partial_failure"} and summary and \
            summary.get("output_preview") and \
            summary["output_preview"].get("frame") is not None:
        preview = summary["output_preview"]
        st.caption(f"{preview['label']} - first "
                   f"{len(preview['frame'])} record(s)")
        st.dataframe(preview["frame"], hide_index=True, height=200)

def _on_confirmation_change() -> None:
    """The user re-ticked a confirmation: it becomes valid again."""
    st.session_state["refresh_consumed"] = False

def render_run_control(state: dict, view: dict, metrics_slot=None,
                       empty_slot=None, strip_slot=None) -> None:
    """Execution mode selector with explicit confirmation (registry-driven).

    Phase 3.3: the offered modes come from the CONFIGURED destination
    connector's declared supported_load_modes (append/refresh for the
    databases, overwrite for Parquet) - never from a hardcoded list. Every
    destructive mode needs its own freshly ticked confirmation, exactly
    like --confirm-refresh / --confirm-overwrite on the CLI.

    Phase 3.7: a multi-destination pipeline has a mode PER DESTINATION (in
    the YAML), so there is no single mode selector here - the run uses each
    destination's configured mode, and EVERY destructive destination needs
    its own confirmation checkbox before the Run button is enabled.
    """
    from ui.services.execution import run_pipeline_live  # lazy import: breaks an import cycle
    configured_targets = view.get("targets") or [view["target"]]

    if len(configured_targets) > 1:
        st.caption("Multi-destination pipeline: each destination below uses "
                   "its own configured loading mode (edit them in the "
                   "Flow Editor). Every destructive "
                   "destination needs its own confirmation.")
        has_destructive = False
        all_confirmed = True
        for target_view in configured_targets:
            mode = target_view.get("mode", "append")
            subject = target_view.get("summary") or target_view.get("table")
            name = target_view.get("name", "(unnamed)")
            if mode == "refresh":
                has_destructive = True
                st.warning(
                    f"Destination **{name}** runs in REFRESH mode: the "
                    f"current content of `{subject}` will be deleted and "
                    f"replaced (one transaction: if anything fails, this "
                    f"destination's previous data is restored).")
                ticked = st.checkbox(
                    f"I confirm the refresh of `{subject}` "
                    f"(destination {name})",
                    key=f"refresh_confirmed_{name}",
                    on_change=_on_confirmation_change)
                if not (ticked and not st.session_state.get(
                        "refresh_consumed", False)):
                    all_confirmed = False
            elif mode == "overwrite":
                has_destructive = True
                st.warning(
                    f"Destination **{name}** runs in OVERWRITE mode: the "
                    f"whole output file `{target_view.get('file') or subject}` "
                    f"will be replaced (atomic write: the previous file "
                    f"stays intact if the write fails).")
                ticked = st.checkbox(
                    f"I confirm the overwrite of "
                    f"`{target_view.get('file') or subject}` "
                    f"(destination {name})",
                    key=f"refresh_confirmed_{name}",
                    on_change=_on_confirmation_change)
                if not (ticked and not st.session_state.get(
                        "refresh_consumed", False)):
                    all_confirmed = False
            else:
                st.caption(f"- **{name}** ({target_view['type']}): "
                           f"{LOAD_MODE_LABELS.get(mode, mode)}")
        destructive_unconfirmed = has_destructive and not all_confirmed
        clicked = st.button("Run ETL Pipeline", type="primary",
                            use_container_width=True,
                            disabled=destructive_unconfirmed)
        st.caption("Runs `config.yaml` through the same etl.py orchestration "
                   "as the CLI - progress below reflects real pipeline "
                   "events.")
        if clicked:
            if destructive_unconfirmed:
                st.error("Every destructive destination (refresh/overwrite) "
                         "must be confirmed with its checkbox above before "
                         "it can run. Nothing was executed.")
                return
            run_pipeline_live(
                state, view, load_mode=None,
                # The engine double-checks every confirmation; the flags
                # below are only reached when ALL destructive destinations
                # were confirmed (otherwise the button is disabled).
                confirm_refresh=True, confirm_overwrite=True,
                metrics_slot=metrics_slot, empty_slot=empty_slot,
                strip_slot=strip_slot)
        return

    target = view["target"]
    destination_class = DESTINATION_CONNECTORS.get(
        target["type"], next(iter(DESTINATION_CONNECTORS.values())))
    modes = sorted(destination_class.supported_load_modes)
    configured_mode = target.get("mode")
    default_mode = (configured_mode if configured_mode in modes
                    else destination_class.default_load_mode)
    mode = st.radio(
        "Execution mode",
        modes,
        index=modes.index(default_mode) if default_mode in modes else 0,
        format_func=lambda value: LOAD_MODE_LABELS.get(value, value),
        horizontal=True,
        key="load_mode",
    )
    # A mode change must never silently keep an old destructive confirmation.
    if st.session_state.get("confirmed_mode") != mode:
        st.session_state["refresh_confirmed"] = False
        st.session_state["refresh_consumed"] = False
        st.session_state["confirmed_mode"] = mode

    confirmed = False
    if mode == "refresh":
        st.warning(
            f"Refresh will **delete the current content of the destination "
            f"table `{target['summary']}`** and replace it with the "
            f"newly transformed records. The deletion and the insertion run "
            f"inside one transaction: if anything fails, the previous data is "
            f"restored. Confirm below to enable the Run button.")
        ticked = st.checkbox(
            f"I confirm the refresh of `{target['summary']}`",
            key="refresh_confirmed", on_change=_on_confirmation_change)
        # A confirmation is consumed by the run it protected: every refresh
        # execution needs its own, freshly ticked confirmation.
        confirmed = ticked and not st.session_state.get("refresh_consumed",
                                                        False)
    elif mode == "overwrite":
        st.warning(
            f"Overwrite will **replace the whole output file "
            f"`{target.get('file') or target['summary']}`** with the newly "
            f"transformed records (the write is atomic: the previous file "
            f"stays intact if the write fails). Parquet has no append and "
            f"no transactions. Confirm below to enable the Run button.")
        ticked = st.checkbox(
            f"I confirm the overwrite of `{target.get('file') or target['summary']}`",
            key="refresh_confirmed", on_change=_on_confirmation_change)
        confirmed = ticked and not st.session_state.get("refresh_consumed",
                                                        False)
    else:
        st.caption("Append adds the new records to the destination table and "
                   "keeps all existing data (university TP behaviour).")

    destructive_unconfirmed = (mode in {"refresh", "overwrite"}
                               and not confirmed)
    clicked = st.button("Run ETL Pipeline", type="primary",
                        use_container_width=True,
                        disabled=destructive_unconfirmed)
    st.caption("Runs `config.yaml` through the same etl.py orchestration as "
               "the CLI - progress below reflects real pipeline events.")
    if clicked:
        if destructive_unconfirmed:
            # Defense in depth: the button is already disabled, but the
            # interface must never run an unconfirmed destructive load.
            st.error(f"The {mode} mode must be confirmed with the checkbox "
                     f"above before it can run. Nothing was executed.")
            return
        run_pipeline_live(state, view, load_mode=mode,
                          confirm_refresh=confirmed and mode == "refresh",
                          confirm_overwrite=confirmed and mode == "overwrite",
                          metrics_slot=metrics_slot, empty_slot=empty_slot,
                          strip_slot=strip_slot)
