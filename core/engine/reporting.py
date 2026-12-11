"""Human-readable rendering of execution, profile and quality results for
the terminal (CLI output). Pure formatting: no execution, no I/O beyond
``print`` through the caller.
"""

from __future__ import annotations

from typing import Any
# Phase 3.1: source and destination connectors live in the
# connectors/ package; the engine resolves them through the
# registries.
from connectors import get_destination_connector, get_source_connector
from connectors.database import mask_dsn

from core.engine.settings import (  # noqa: F401
    DEFAULT_BATCH_SIZE,
)

from core.engine.validation import (  # noqa: F401
    _pipeline_targets,
    _target_label,
)

def _safe_display(value: Any) -> str:
    """A watermark value in a log line (scalars only - never a credential)."""
    if value is None:
        return "(none)"
    return str(value)

def _print_source_inspection(inspection: dict) -> None:
    """Readable terminal output of one inspected source (no credentials)."""
    source = inspection["source"]
    metadata = inspection["metadata"]
    connector = get_source_connector(source["type"])

    print("")
    print("=" * 60)
    print(f" Source '{source['name']}' ({source['type']})")
    print("=" * 60)
    for line in connector.cli_lines(source, mask_dsn=mask_dsn):
        print(f" config  : {line.strip()}")
    print(f" {'availability':<12}: "
          f"{'available' if metadata.available else 'UNAVAILABLE'}")
    if metadata.error:
        print(f" {'error':<12}: {metadata.error}")
    if metadata.columns:
        print(f" {'columns':<12}: {len(metadata.columns)}")
        for column, dtype in zip(metadata.columns, metadata.dtypes or []):
            print(f"     - {column}: {dtype}")
    if metadata.record_count is not None:
        print(f" {'records':<12}: {metadata.record_count}")
    for key, value in metadata.extra.items():
        if key in {"column_details", "parquet_schema", "column_count"}:
            continue                      # already shown as the columns above
        print(f" {key:<13}: {value}")
    preview = inspection["preview"]
    if preview is not None and not preview.empty:
        print("")
        print(f" Preview (first {len(preview)} record(s)):")
        print(preview.to_string(max_rows=len(preview)))
    elif metadata.available:
        print("")
        print(" Preview: the source contains no records.")
    print("=" * 60)

def _append_pipeline_description(lines: list[str], pipeline: dict) -> None:
    """Append the sources / transforms / destinations / execution description
    of one pipeline-like mapping (the legacy pipeline, or one flow of a
    Multi-Flow configuration - Phase B) to ``lines``.

    The function is the ONE renderer for both forms: a flow dict carries
    exactly the keys this description reads (sources, transforms, target,
    targets, execution), so no second, flow-specific rendering exists.
    """
    lines.append("Sources  :")
    for source in pipeline["sources"]:
        # The connector knows how to describe its own configuration; DSNs
        # are always masked before they reach the terminal.
        connector = get_source_connector(source["type"])
        lines.extend(connector.cli_lines(source, mask_dsn=mask_dsn))
    lines.append(f"Transforms ({len(pipeline['transforms'])}):")
    if pipeline["transforms"]:
        for index, step in enumerate(pipeline["transforms"], start=1):
            options = {key: value for key, value in step.items() if key != "step"}
            lines.append(f"  {index}. {step['step']} {options}")
    else:
        lines.append("  (none)")
    # Phase 3.7: every configured destination is described (the legacy
    # single target keeps its historical one-line format).
    config_targets = _pipeline_targets(pipeline)
    if len(config_targets) == 1:
        target = config_targets[0]
        destination = get_destination_connector(target["type"])
        # Phase 3.3: the connector describes the output identity generically
        # (schema/table and/or output file) - never assume a database table.
        identity = destination.describe_target(target)
        location = (f"{identity['schema']}.{identity['table']}"
                    if identity.get("schema") and identity.get("table")
                    else identity.get("table") or identity.get("file") or "?")
        lines.append(f"Target   : {target['type']} -> '{location}' "
                     f"[m[mode={target['mode']}]")
        if identity.get("file"):
            lines.append(f"           output file: {identity['file']}")
        if target.get("dsn"):
            lines.append(f"           {mask_dsn(str(target['dsn']))}")
        if target.get("column_mapping"):
            lines.append(f"           column mapping: {target['column_mapping']}")
        if target.get("allow_empty_refresh"):
            lines.append("           allow_empty_refresh: true (empty datasets may "
                         "erase the table)")
        if target.get("create_if_missing") is True:
            lines.append("           create_if_missing: true (the output database "
                         "file is created when missing)")
        if target.get("key_columns"):
            lines.append(f"           upsert key columns: "
                         f"{', '.join(str(c) for c in target['key_columns'])}")
        if target.get("duplicate_keys_policy") \
                and target.get("duplicate_keys_policy") != "reject":
            lines.append(f"           duplicate keys policy: "
                         f"{target['duplicate_keys_policy']}")
    else:
        lines.append(f"Targets ({len(config_targets)} destinations):")
        for index, target in enumerate(config_targets, start=1):
            destination = get_destination_connector(target["type"])
            identity = destination.describe_target(target)
            location = (f"{identity['schema']}.{identity['table']}"
                        if identity.get("schema") and identity.get("table")
                        else identity.get("table") or identity.get("file")
                        or "?")
            name = _target_label(target, index)
            lines.append(f"  {index}. {name} [{target['type']}] -> "
                         f"'{location}' [m[mode={target['mode']}]")
            if target.get("dsn"):
                lines.append(f"     {mask_dsn(str(target['dsn']))}")
            if target.get("column_mapping"):
                lines.append(f"     column mapping: {target['column_mapping']}")
            if target.get("allow_empty_refresh"):
                lines.append("     allow_empty_refresh: true (empty datasets "
                             "may erase the table)")
            if target.get("create_if_missing") is True:
                lines.append("     create_if_missing: true (the output "
                             "database file is created when missing)")
            if target.get("key_columns"):
                lines.append(f"     upsert key columns: "
                             f"{', '.join(str(c) for c in target['key_columns'])}")
            if target.get("duplicate_keys_policy") \
                    and target.get("duplicate_keys_policy") != "reject":
                lines.append(f"     duplicate keys policy: "
                             f"{target['duplicate_keys_policy']}")
        lines.append("  Each destination is loaded independently - there is "
                     "no transaction spanning them.")

    # Phase 3.4: execution settings and incremental sources.
    execution = pipeline.get("execution") or {}
    batch = execution.get("batch") or {}
    retry_policy = execution.get("retries")
    state_path = execution.get("state_path")
    if batch or state_path or retry_policy:
        lines.append("Execution:")
        if batch:
            lines.append(
                f"  batch: {'enabled' if batch.get('enabled') else 'disabled'}"
                f", size {batch.get('size', DEFAULT_BATCH_SIZE)}")
        if retry_policy is not None:
            lines.append(
                f"  retries: max {retry_policy.max_attempts} attempt(s), "
                f"initial delay {retry_policy.initial_delay_seconds}s, "
                f"backoff x{retry_policy.backoff_multiplier}, "
                f"max delay {retry_policy.max_delay_seconds}s")
        if state_path:
            lines.append(f"  watermark state file: {state_path}")
    for source in pipeline["sources"]:
        incremental = source.get("incremental") or {}
        if incremental.get("enabled"):
            lines.append(
                f"  incremental source '{source.get('name')}': "
                f"watermark column '{incremental.get('watermark_column')}', "
                f"initial value {_safe_display(incremental.get('initial_value'))}")

def _describe_config(config: dict) -> str:
    """Human readable summary of a validated configuration."""
    pipeline = config["pipeline"]
    lines = [f"Pipeline : {pipeline['name']}"]
    if pipeline.get("flows"):
        # Phase B: one section per flow, rendered with the SAME description
        # logic as a single pipeline. The quality section below stays shared
        # at the pipeline level (it is never per-flow).
        for index, flow in enumerate(pipeline["flows"], start=1):
            lines.append(f"Flow {index}  : {flow['name']}")
            _append_pipeline_description(lines, flow)
    else:
        _append_pipeline_description(lines, pipeline)

    quality = pipeline.get("quality") or {}
    checks = quality.get("checks") or []
    if not quality.get("enabled", True):
        lines.append("Quality  : DISABLED (no rule is evaluated, nothing "
                     "blocks)")
    elif checks:
        lines.append(f"Quality  : {len(checks)} configured rule(s), "
                     f"execution_mode {quality.get('execution_mode', 'report_only')}")
        for check in checks:
            stage = check.get("stage") or "all"
            column = check.get("column")
            column_text = f"column '{column}', " if column else ""
            lines.append(f"  - {check.get('name')} ({check.get('type')}, "
                         f"{column_text}"
                         f"severity {check.get('severity')}, "
                         f"stage {stage})")
    else:
        lines.append("Quality  : no rule configured (optional 'quality' section)")
    return "\n".join(lines)

def _print_multi_flow_summary(summary: dict) -> None:
    """Concise terminal summary of ONE Multi-Flow run (Phase C).

    One block per flow, in execution order: the flow's truthful state, its
    failure stage/error when it failed, and its per-destination outcomes.
    A committed flow is always shown as committed - never hidden by a
    later flow's failure - and the aggregate status is the last line.
    """
    flows = summary.get("flows") or []
    overall = summary.get("overall_status") or "success"
    print("")
    print("=" * 52)
    if overall == "success":
        print(f" ETL pipeline '{summary['pipeline']}' - SUCCESS "
              f"({len(flows)} flow(s))")
    elif overall == "partial_failure":
        print(f" ETL pipeline '{summary['pipeline']}' - PARTIAL FAILURE "
              f"({summary.get('flows_succeeded', 0)}/{len(flows)} "
              f"flow(s) succeeded)")
    else:
        print(f" ETL pipeline '{summary['pipeline']}' - FAILED "
              f"(all {len(flows)} flow(s))")
    print("=" * 52)
    for result in flows:
        state = result.get("state") or "?"
        marker = {"success": "OK", "failed": "FAILED"}.get(state, state)
        print(f"   flow '{result.get('flow', '?')}' [{marker}] "
              f"({result.get('duration', 0):.3f} s)")
        flow_summary = result.get("summary")
        if flow_summary is not None:
            for name, source_type in (flow_summary.get("sources") or []):
                print(f"     {'source':<14}: {name} ({source_type})")
            print(f"     {'extracted':<14}: "
                  f"{flow_summary.get('extracted', 0)} record(s)")
            print(f"     {'transformed':<14}: "
                  f"{flow_summary.get('transformed', 0)} record(s)")
            for destination in (flow_summary.get("destinations") or []):
                location = (destination.get("table")
                            or destination.get("file") or "?")
                status_word = {"success": "OK",
                               "failed": "FAILED"}.get(
                                   destination.get("status"),
                                   destination.get("status", "?"))
                line = (f"     - {destination.get('name', '?')} ({location}) "
                        f"[{destination.get('mode', '?')}]: {status_word}")
                if destination.get("status") == "success":
                    line += (f", {destination.get('records_written', 0)} "
                             f"record(s) written")
                elif destination.get("error"):
                    line += f" - {destination['error']}"
                print(line)
            print(f"     {'loaded':<14}: "
                  f"{flow_summary.get('loaded', 0)} record(s)")
        elif result.get("failed_stage"):
            print(f"     {'failed stage':<14}: {result['failed_stage']}")
        if result.get("error"):
            print(f"     {'error':<14}: {result['error']}")
    print(f"   {'total written':<16}: {summary.get('loaded', 0)} record(s)")
    print(f"   {'duration':<16}: {summary.get('duration', 0):.3f} s")
    print("=" * 52)
    print("   NOTE: each flow - and each destination inside a flow - "
          "committed (or failed) independently. SmartETL does not provide "
          "a transaction across flows or destinations; a flow that "
          "committed stays committed even when another flow failed.")
    return

def _print_summary(summary: dict) -> None:
    """Concise summary printed in the terminal after a run.

    Phase 3.7: a multi-destination run prints one block per destination and
    the overall status. 'partial_failure' is NEVER hidden: the exit code is
    nonzero, and the successful destinations are still shown as successful
    (they really are committed - no global rollback happened).

    Phase C: a Multi-Flow run (aggregate summary with 'multi_flow': True)
    prints one block per flow via ``_print_multi_flow_summary`` instead.
    """
    if summary.get("multi_flow"):
        _print_multi_flow_summary(summary)
        return
    destinations = summary.get("destinations") or []
    multi = len(destinations) > 1
    overall = summary.get("overall_status") or "success"

    print("")
    print("=" * 52)
    if multi and overall == "partial_failure":
        print(f" ETL pipeline '{summary['pipeline']}' - PARTIAL FAILURE")
    elif multi and overall == "failed":
        print(f" ETL pipeline '{summary['pipeline']}' - FAILED "
              f"(all destinations)")
    else:
        print(f" ETL pipeline '{summary['pipeline']}' - SUCCESS")
    print("=" * 52)
    for name, source_type in summary["sources"]:
        print(f"   {'source':<16}: {name} ({source_type})")
    print(f"   {'extracted':<16}: {summary['extracted']} record(s)")
    print(f"   {'after transform':<16}: {summary['transformed']} record(s)")
    if multi:
        print(f"   {'destinations':<16}: "
              f"{summary.get('destinations_succeeded', 0)} succeeded, "
              f"{summary.get('destinations_failed', 0)} failed "
              f"[{overall}]")
        for result in destinations:
            location = (f"{result['schema']}.{result['table']}"
                        if result.get("schema") and result.get("table")
                        else result.get("table") or result.get("file") or "?")
            status_word = {"success": "OK", "failed": "FAILED"}.get(
                result.get("status"), result.get("status", "?"))
            line = (f"   - {result.get('name', '?'):<22} "
                    f"({result.get('type', '?')}) '{location}' "
                    f"[{result.get('mode', '?')}]: {status_word}")
            if result.get("status") == "success":
                line += f", {result.get('records_written', 0)} record(s) written"
                if result.get("records_inserted") is not None:
                    line += (f" ({result['records_inserted']} inserted, "
                             f"{result['records_updated']} updated)")
                if result.get("records_removed") is not None:
                    line += (f", {result['records_removed']} removed")
                if result.get("committed") is not None:
                    line += (", committed" if result["committed"]
                             else ", NOT committed")
            else:
                line += f" - {result.get('error', 'unknown error')}"
                if result.get("rolled_back"):
                    line += " (transaction rolled back)"
            print(line)
        print(f"   {'total written':<16}: {summary['loaded']} record(s)")
        print(f"   {'duration':<16}: {summary['duration']:.3f} s")
        print("=" * 52)
        print("   NOTE: each destination committed (or failed) in its own "
              "transaction. A destination that succeeded stays committed "
              "even when another destination failed - SmartETL does not "
              "provide a global distributed transaction.")
        return
    print(f"   {'load mode':<16}: {summary['load_mode']}")
    # Phase 3.4: batch and upsert numbers are shown only when they are real.
    if summary.get("batches") is not None:
        print(f"   {'batches':<16}: {summary['batches']} "
              f"(size {summary.get('batch_size', '?')})")
    if summary.get("inserted") is not None:
        print(f"   {'inserted':<16}: {summary['inserted']} record(s)")
        print(f"   {'updated':<16}: {summary['updated']} record(s)")
    if summary["load_mode"] == "refresh" and summary.get("refresh"):
        refresh = summary["refresh"]
        print(f"   {'before refresh':<16}: {refresh['before']} record(s)")
        print(f"   {'deleted':<16}: {refresh['deleted']} record(s)")
        print(f"   {'inserted':<16}: {refresh['inserted']} record(s)")
        print(f"   {'transaction':<16}: committed")
        print(f"   {'final count':<16}: {refresh['final_count']} record(s)")
    elif summary.get("inserted") is None:
        print(f"   {'inserted':<16}: {summary['loaded']} record(s)")
    # Phase 3.3: the destination line shows the generic output identity
    # (schema.table, file table, or the output file) - never assumes a table.
    destination_info = summary.get("destination") or {}
    location = (destination_info.get("table")
                or destination_info.get("file") or summary.get("table") or "?")
    if destination_info.get("schema") and destination_info.get("table"):
        location = f"{destination_info['schema']}.{destination_info['table']}"
    print(f"   {'destination':<16}: {destination_info.get('type', '')} "
          f"'{location}'")
    if summary.get("records_removed") is not None:
        print(f"   {'records removed':<16}: "
              f"{summary['records_removed']} record(s)")
    # Phase 3.4: incremental watermarks (before -> after) and retries.
    for name, info in (summary.get("watermarks") or {}).items():
        state = "advanced" if info.get("advanced") else "not advanced"
        print(f"   {'watermark':<16}: {name} [{info.get('column')}] "
              f"{_safe_display(info.get('saved'))} -> "
              f"{_safe_display(info.get('after'))} ({state})")
    if summary.get("retries"):
        print(f"   {'retries':<16}: {summary['retries']} transient "
              f"failure(s) recovered")
    # Phase 4 quality checks: honest report of what the rules found during
    # the run (report_only mode) - enforcement failures never reach the
    # summary because they stop the run before the load.
    quality_summary = summary.get("quality")
    if quality_summary:
        mode = quality_summary.get("execution_mode", "report_only")
        print(f"   {'quality':<16}: "
              f"{quality_summary.get('failed_rules', 0)} failed rule(s), "
              f"{quality_summary.get('failed_error_rules', 0)} with error "
              f"severity [{mode}]")
        for stage_name in ("combined", "transformed"):
            block = quality_summary.get(stage_name)
            if not block:
                continue
            metrics = block.get("metrics") or {}
            print(f"   {'  ' + stage_name:<16}: "
                  f"{len(block.get('results') or [])} rule(s), "
                  f"completeness {metrics.get('completeness_pct')}%")
    print(f"   {'duration':<16}: {summary['duration']:.3f} s")
    print("=" * 52)

def _print_profile_summary(report: dict) -> None:
    """Readable terminal summary of a profiling report."""
    meta = report.get("meta", {})
    print("")
    print("=" * 60)
    flow = meta.get("flow")
    print(f" Data profile '{meta.get('pipeline')}'"
          + (f" - flow '{flow}'" if flow else "")
          + f" - {meta.get('scope')}")
    print("=" * 60)

    for error in report.get("source_errors", []):
        print(f"   WARNING source '{error['name']}' unavailable: "
              f"{error['error']}")

    blocks = [("Combined raw data (before transformations)",
               (report.get("combined") or {}).get("profile"))]
    transformed = report.get("transformed") or {}
    if transformed.get("profile"):
        blocks.append(("Transformed pipeline output",
                       transformed["profile"]))
    for name, block in (report.get("source_profiles") or {}).items():
        blocks.append((f"Source '{name}'", block.get("profile")))

    for title, profile in blocks:
        if not profile:
            continue
        stats = profile["dataset"]
        print("")
        print(f"  {title}")
        print(f"    {'rows':<22}: {stats['rows']}")
        print(f"    {'columns':<22}: {stats['columns']}")
        print(f"    {'missing cells':<22}: {stats['missing_cells']}")
        print(f"    {'duplicate rows':<22}: {stats['duplicate_rows']}")
        completeness = stats.get("cell_completeness_pct")
        print(f"    {'completeness':<22}: "
              f"{'—' if completeness is None else f'{completeness}%'}")
        issues = profile.get("issues", [])
        print(f"    {'issues detected':<22}: {len(issues)}")

    quality = ((report.get("combined") or {}).get("profile") or {}).get(
        "quality")
    if quality and quality.get("results"):
        print("")
        print("  Quality rules (combined raw data)")
        for result in quality["results"]:
            status = "NOT EXECUTABLE" if result.get("error") else                 ("PASS" if result["passed"] else "FAIL")
            affected = "—" if result.get("affected") is None \
                else result["affected"]
            print(f"    [{result['severity'].upper():<7}] "
                  f"{result['name']:<24} {status:<14} "
                  f"affected: {affected}")
            print(f"      {result['explanation']}")

    error = report.get("error")
    if error:
        print("")
        print(f"  WARNING transformation failed: {error['message']}")
        print("  The before/after comparison could not be produced; the "
              "profiles\n  collected before the failure are included in "
              "the report.")

    comparison = report.get("comparison")
    if comparison:
        print("")
        print("  Before / after (combined -> transformed)")
        for row in comparison["rows"]:
            change = "—" if row["change"] is None else row["change"]
            print(f"    {row['metric']:<22}: "
                  f"{row['before']} -> {row['after']}  (change: {change})")

    files = report.get("files") or {}
    if files:
        print("")
        print("  Reports written:")
        for format_name, path in files.items():
            print(f"    {format_name:<9}: {path}")
    print("")
    print("=" * 60)

def _print_quality_results(outcome: dict) -> None:
    """Readable terminal output of the quality-check command."""
    print("")
    print("=" * 60)
    flow = outcome.get("flow")
    print(f" Quality checks '{outcome['pipeline']}'"
          + (f" flow '{flow}'" if flow else "")
          + f" (stage: {outcome['stage']}, dataset: {outcome.get('dataset',
          'combined sources')}, {outcome['records']} record(s), "
          f"execution_mode: {outcome.get('execution_mode', 'report_only')})")
    print("=" * 60)
    for error in outcome.get("source_errors", []):
        print(f"   WARNING source '{error['name']}' unavailable: "
              f"{error['error']}")
    if outcome.get("note"):
        print(f"   {outcome['note']}")
        print("=" * 60)
        return
    for result in outcome["results"]:
        if result.get("error"):
            status = "NOT EXECUTABLE"
        elif result.get("skipped"):
            status = "SKIPPED"
        else:
            status = "PASS" if result["passed"] else "FAIL"
        affected = "—" if result.get("affected") is None \
            else result["affected"]
        stage = result.get("stage") or "all"
        print(f"   [{result['severity'].upper():<7}] "
              f"{result['name']:<24} {status:<14} "
              f"affected: {affected} / {result.get('checked') or 0} "
              f"(stage: {stage})")
        print(f"     {result['explanation']}")
    metrics = outcome.get("metrics") or {}
    if metrics:
        print("")
        print(f"   completeness    : "
              f"{metrics.get('completeness_pct')}%")
        print(f"   duplicate rate  : "
              f"{metrics.get('duplicate_rate_pct')}% "
              f"({metrics.get('duplicate_rate_definition')})")
        print(f"   validation rate : "
              f"{metrics.get('validation_rate_pct')}% "
              f"({metrics.get('validation_rate_definition')})")
    files = outcome.get("report_files") or {}
    if files:
        print("")
        print("   Reports        : "
              + ", ".join(str(path) for path in files.values()))
    print("")
    print("   Exit code 0 = every error-severity rule passed; warnings do "
          "not\n   fail the command (see README section 'Exit codes').")
    print("=" * 60)
