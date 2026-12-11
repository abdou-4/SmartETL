"""Profiling / quality-check / dry-run orchestration (read-only).

``profile_pipeline``, ``quality_check_pipeline``, ``extract_for_dry_run``
and ``inspect_source`` reuse the same extraction, transformation and
validation helpers as :func:`core.engine.execution.run` - there is no
second engine. They never write to a destination.
"""

from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path
from typing import Any
import pandas as pd
# Phase 2: the Data Profiling and Quality Engine lives in the profiling/
# package - pure pandas, deterministic, no database access and no Streamlit.
# etl.py orchestrates it with the existing extractors and transformers; the
# profiling package never imports etl, so there is no import cycle.
from profiling import (build_dataset_quality, compare_profiles,
                       compute_quality_metrics, failed_error_rules,
                       profile_dataframe, run_quality_checks, stage_rules,
                       write_quality_report_files, write_report_files)
# Phase 3.1: the connector architecture. The source and destination
# implementations (and the generic SQLAlchemy helpers) moved into the
# connectors/ package; this engine resolves them through the registries.
# The public function names are re-exported below so every existing caller
# (tests, app.py) keeps working unchanged.
from connectors import get_source_connector
from connectors.base import ConfigError, ETLError, ExtractError, TransformError
from connectors.database import sanitize_error_text


from core.engine.config_loading import (  # noqa: F401
    load_config,
)

from core.engine.events import (  # noqa: F401
    ProgressCallback,
    _emit,
)

from core.engine.logging_setup import (  # noqa: F401
    log,
)

from core.engine.quality_gate import (  # noqa: F401
    _quality_rules_of,
    _quality_section,
)

from core.engine.validation import (  # noqa: F401
    _analysis_pipeline_view,
    validate_config,
)

import core.engine.extraction as extraction  # noqa: F401
import transformations.registry as transformations  # noqa: F401

PROFILE_REPORT_FORMATS = ("json", "markdown")

PROFILE_STAGES = ("raw", "transformed")

# Datasets the quality-check command can evaluate. 'raw' and 'combined'
# both mean the combined raw data ('raw' is the historical name, 'combined'
# the explicit one); 'transformed' is the output of the configured
# transformations. A single source is selected with --source.
QUALITY_CHECK_STAGES = ("raw", "combined", "transformed")

def _extract_for_profiling(source: dict,
                           progress: ProgressCallback | None = None
                           ) -> pd.DataFrame:
    """Extract one source for profiling, through the same code as ``run``."""
    _emit(progress, {"stage": "extract", "source": source["name"],
                     "source_type": source["type"], "status": "running"})
    try:
        frame = extraction._extract_source(source)
    except ETLError as exc:
        _emit(progress, {"stage": "extract", "source": source["name"],
                         "source_type": source["type"], "status": "failed",
                         "error": str(exc)})
        raise
    _emit(progress, {"stage": "extract", "source": source["name"],
                     "source_type": source["type"], "status": "success",
                     "records": len(frame)})
    return frame

def _extract_all_for_profiling(sources: list[dict],
                               progress: ProgressCallback | None = None
                               ) -> tuple[list[dict], list[dict]]:
    """Extract exactly the given sources - nothing else.

    Callers pass an already-scoped source list, so single-source profiling
    never connects to or queries any unrelated source. One offline source
    does not block the others: its error is collected in the returned
    ``source_errors`` list and profiling continues with the remaining
    sources (mirroring the Data Sources page behaviour).
    """
    frames: list[dict] = []
    source_errors: list[dict] = []
    for source in sources:
        try:
            frame = _extract_for_profiling(source, progress)
        except ETLError as exc:
            source_errors.append({"name": source["name"],
                                  "type": source["type"],
                                  "error": str(exc)})
            continue
        frames.append({"name": source["name"], "frame": frame})
    return frames, source_errors

def profile_pipeline(config_path: str | Path,
                     source_name: str | None = None,
                     progress: ProgressCallback | None = None,
                     output_dir: str | Path = "reports",
                     formats: list[str] | tuple[str, ...] =
                     PROFILE_REPORT_FORMATS,
                     write_files: bool = True,
                     flow: str | None = None) -> dict:
    """Profile the configured sources and the transformed output (read-only).

    Phase D: ``flow`` scopes the profiling to ONE flow of a Multi-Flow
    configuration (``pipeline.flows``): only that flow's sources are read
    and only its transformed result is compared. A Multi-Flow configuration
    without a ``flow`` selection is refused BEFORE any extraction - sources
    of different flows are never mixed into one profile. Quality rules stay
    PROJECT-level (they are shared configuration, also in Multi-Flow), so
    every rule applies to the selected flow's data. The report meta carries
    the flow name (``meta["flow"]``) - legacy profiles keep ``None``.

    The pipeline data is extracted with the exact same code the ETL run uses
    (``extract_csv`` / ``extract_mysql`` / ``apply_transforms``), then
    profiled with the ``profiling`` package. Nothing is loaded into
    PostgreSQL and no source is modified. Each profiled dataset is:

    - every requested source (individually),
    - the combined raw data (before transformations),
    - the transformed pipeline output (when transformations are configured).

    ``source_name`` restricts the profiling to one configured source. An
    offline source does not abort the run: its error is reported in
    ``report["source_errors"]``. If a transformation fails, the failure is
    reported in ``report["error"]`` and the comparison is simply not produced
    - never faked.

    When ``write_files`` is true, JSON/Markdown reports are written to
    ``output_dir`` with timestamped names such as
    ``reports/profile_2026-12-03_150000.json``. A relative ``output_dir``
    resolves against the directory of the configuration file - the same
    convention as the relative CSV paths of the pipeline.
    """
    started = time.perf_counter()

    _emit(progress, {"stage": "validate", "status": "running"})
    try:
        config = validate_config(load_config(config_path), config_path)
    except ETLError as exc:
        _emit(progress, {"stage": "validate", "status": "failed",
                         "error": str(exc)})
        raise
    _emit(progress, {"stage": "validate", "status": "success"})

    pipeline, flow_label = _analysis_pipeline_view(config, flow, "profiling")
    duplicate_keys, quality_checks = _quality_rules_of(config)

    sources = pipeline["sources"]
    if source_name is not None:
        sources = [source for source in sources
                   if source["name"] == source_name]
        if not sources:
            available = ", ".join(str(s["name"]) for s in pipeline["sources"])
            raise ConfigError(
                f"Unknown source {source_name!r} for profiling. "
                f"Configured sources: {available}.")

    log.info("=== Profiling '%s' started (config: %s, flow: %s, scope: %s)",
             pipeline["name"], Path(config_path), flow_label or "(legacy)",
             source_name or "all sources")

    # Extract exactly the selected scope: with --source, unrelated sources
    # are never connected to or queried, and the combined/transformed
    # profiles below are built from this source list only.
    frames, source_errors = _extract_all_for_profiling(sources, progress)
    if not frames:
        detail = ("; ".join(f"{e['name']}: {e['error']}"
                            for e in source_errors)
                  or "no source produced data")
        raise ExtractError(f"Profiling could not read any source ({detail}).")

    source_profiles: dict[str, dict] = {}
    # Rules declared for the 'raw' stage (or for every stage) also run on
    # each individual source dataset - the per-source view of PART 17.
    source_stage_rules = stage_rules(quality_checks, "source")
    for entry in frames:
        source_profiles[entry["name"]] = {"profile": profile_dataframe(
            entry["frame"], source_stage_rules, duplicate_keys)}

    # Quality rules are stage-aware: 'column' is evaluated on the raw data,
    # 'transformed_column' (when configured) on the transformed output - so
    # a rule survives a rename transformation without becoming unexecutable.
    raw_rules = stage_rules(quality_checks, "raw")
    transformed_rules = stage_rules(quality_checks, "transformed")

    # Combined raw data (before transformations) - same concatenation as run().
    combined = pd.concat([entry["frame"] for entry in frames],
                         ignore_index=True)
    combined_profile = profile_dataframe(combined, raw_rules,
                                         duplicate_keys)

    transformed_profile = None
    comparison = None
    transform_error = None
    if pipeline["transforms"]:
        try:
            transformed = transformations.apply_transforms(combined, pipeline["transforms"],
                                           progress=progress)
            transformed_profile = profile_dataframe(transformed,
                                                    transformed_rules,
                                                    duplicate_keys)
            comparison = compare_profiles(combined_profile,
                                          transformed_profile)
        except TransformError as exc:
            # Report the failure honestly; the profiles collected so far stay
            # in the report and the comparison is simply not produced.
            transform_error = str(exc)
            log.error("Profiling stopped at the transformation stage: %s",
                      sanitize_error_text(str(exc)))
    else:
        log.info("No transformation configured: transformed stage skipped")

    report: dict = {
        "meta": {
            "pipeline": pipeline["name"],
            "flow": flow_label,
            "config_file": str(config_path),
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "scope": source_name or "all configured sources",
            "source_names": [entry["name"] for entry in frames],
            "rules_configured": len(quality_checks),
            "read_only": True,
        },
        "source_profiles": source_profiles,
        "source_errors": source_errors,
        "combined": {"label": "Combined raw data (before transformations)",
                     "profile": combined_profile},
        "transformed": ({"label": "Transformed pipeline output",
                         "profile": transformed_profile}
                        if transformed_profile is not None else None),
        "comparison": comparison,
        "error": ({"stage": "transform", "message": transform_error}
                  if transform_error else None),
        "files": {},
    }

    if write_files:
        resolved_dir = Path(output_dir)
        if not resolved_dir.is_absolute():
            resolved_dir = Path(config_path).resolve().parent / resolved_dir
        report["files"] = write_report_files(report, resolved_dir, formats)
        log.info("Report written to %s",
                 ", ".join(report["files"].values()))

    duration = time.perf_counter() - started
    log.info("Profiling finished in %.3f s: %d source(s), %d combined "
             "record(s)", duration, len(frames), len(combined))
    _emit(progress, {"stage": "profile", "status": "success",
                     "records": len(combined), "duration": duration,
                     "transform_error": transform_error})
    return report

def extract_for_dry_run(config_path: str | Path,
                        source_name: str | None = None,
                        progress: ProgressCallback | None = None,
                        flow: str | None = None
                        ) -> pd.DataFrame:
    """Extract one dataset for the transformation dry-run preview (4.2).

    Returns the RAW dataset (a single configured source, or the combined
    raw data of all configured sources, concatenated exactly like
    ``run`` does) WITHOUT applying any transformation - the caller
    decides which steps to preview. The extraction reuses the exact
    same code as ``run``/``profile_pipeline`` (``_extract_source``), so
    there is no second connector layer.

    Read-only guarantees: no file is written, no source is modified, no
    destination is touched - there is no load step here at all.

    ``source_name`` restricts the extraction to one configured source;
    an unknown name raises :class:`ConfigError`, offline sources raise
    :class:`ExtractError` with the connector's own explanation.
    """
    _emit(progress, {"stage": "validate", "status": "running"})
    try:
        config = validate_config(load_config(config_path), config_path)
    except ETLError as exc:
        _emit(progress, {"stage": "validate", "status": "failed",
                         "error": str(exc)})
        raise
    _emit(progress, {"stage": "validate", "status": "success"})

    pipeline, _flow_label = _analysis_pipeline_view(config, flow,
                                                    "the dry run")
    sources = pipeline["sources"]
    if source_name is not None:
        sources = [source for source in sources
                   if source["name"] == source_name]
        if not sources:
            available = ", ".join(str(s["name"]) for s in pipeline["sources"])
            raise ConfigError(
                f"Unknown source {source_name!r} for the dry run. "
                f"Configured sources: {available}.")

    log.info("=== Dry-run dataset extraction started (config: %s, scope: "
             "%s) ===", pipeline["name"], source_name or "all sources")
    frames, source_errors = _extract_all_for_profiling(sources, progress)
    if not frames:
        detail = ("; ".join(f"{e['name']}: {e['error']}" for e in source_errors)
                  or "no source produced data")
        raise ExtractError(
            f"The dry run could not read any source ({detail}).")

    if source_name is not None:
        frame = frames[0]["frame"]
    else:
        frame = pd.concat([entry["frame"] for entry in frames],
                          ignore_index=True)
    log.info("Dry-run dataset ready: %d record(s), %d column(s)",
             len(frame), len(frame.columns))
    return frame

def quality_check_pipeline(config_path: str | Path,
                           stage: str = "raw",
                           source_name: str | None = None,
                           progress: ProgressCallback | None = None,
                           write_reports: bool = False,
                           output_dir: str | Path = "reports",
                           flow: str | None = None) -> dict:
    """Run the configured quality rules against the pipeline data (read-only).

    ``stage`` selects the checked dataset: ``raw`` or ``combined`` = the
    combined source data before transformations (default; both check the
    same dataset, ``raw`` is the historical name and ``combined`` the
    explicit one), ``transformed`` = after the configured transforms.
    ``source_name`` restricts the checks to ONE configured source (only
    allowed with the raw/combined stages - a single source has no
    transformed output). Only the requested sources are extracted, exactly
    once, with the same code as ``run``; nothing is loaded into any
    destination and no data is modified - the rules only count and explain.

    With ``write_reports`` the outcome is written as timestamped JSON and
    Markdown files into ``output_dir`` (resolved relative to the
    configuration file, like every relative output path). The returned
    outcome carries the deterministic results, the transparent metrics, the
    structured result models and the execution policy - no credentials, no
    DSNs and no record values.
    """
    if stage not in QUALITY_CHECK_STAGES:
        raise ConfigError(
            f"Unknown stage {stage!r}. Supported stages: "
            + ", ".join(QUALITY_CHECK_STAGES) + ".")
    if source_name is not None and stage == "transformed":
        raise ConfigError(
            "A single source has no transformed output: --source cannot be "
            "combined with --stage transformed.")

    started = time.perf_counter()
    _emit(progress, {"stage": "validate", "status": "running"})
    try:
        config = validate_config(load_config(config_path), config_path)
    except ETLError as exc:
        _emit(progress, {"stage": "validate", "status": "failed",
                         "error": str(exc)})
        raise
    _emit(progress, {"stage": "validate", "status": "success"})

    pipeline, flow_label = _analysis_pipeline_view(config, flow,
                                                   "quality-check")
    # Quality rules stay PROJECT-level configuration (also in Multi-Flow):
    # they judge the selected flow's data, and the outcome records which
    # flow was checked.
    section = _quality_section(config)
    duplicate_keys, quality_checks = (section["duplicate_keys"],
                                      section["checks"])

    def _outcome(note: str | None, **extra: Any) -> dict:
        duration = time.perf_counter() - started
        outcome: dict[str, Any] = {
            "pipeline": pipeline["name"],
            "flow": flow_label,
            "config_file": str(config_path),
            "stage": stage,
            "dataset": source_name or "combined sources",
            "execution_mode": section["execution_mode"],
            "quality_enabled": section["enabled"],
            "results": [], "metrics": None, "structured": None,
            "records": 0, "columns": 0,
            "rules_configured": len(quality_checks),
            "source_errors": [], "note": note,
            "generated_at": datetime.now().isoformat(timespec="seconds"),
            "duration_s": duration,
            "report_files": {},
        }
        outcome.update(extra)
        return outcome

    if not section["enabled"]:
        return _outcome(
            "Quality is disabled ('pipeline.quality.enabled: false'); "
            "no rule was evaluated.")
    if not quality_checks:
        return _outcome(
            "No quality rules are configured (optional 'pipeline.quality' "
            "section); nothing to check.")

    sources = pipeline["sources"]
    if source_name is not None:
        sources = [source for source in sources
                   if source["name"] == source_name]
        if not sources:
            available = ", ".join(str(s["name"]) for s in pipeline["sources"])
            raise ConfigError(
                f"Unknown source {source_name!r} for the quality checks. "
                f"Configured sources: {available}.")

    frames, source_errors = _extract_all_for_profiling(sources, progress)
    if not frames:
        detail = ("; ".join(f"{e['name']}: {e['error']}" for e in source_errors)
                  or "no source produced data")
        raise ExtractError(f"Quality checks could not read any source "
                           f"({detail}).")

    combined = pd.concat([entry["frame"] for entry in frames],
                         ignore_index=True)
    data = combined
    dataset_stage = "combined"
    if stage == "transformed":
        # A transformation failure here is a real failure of quality-check:
        # the requested dataset cannot be produced.
        data = transformations.apply_transforms(combined, pipeline["transforms"],
                                progress=progress)
        dataset_stage = "transformed"
    elif source_name is not None:
        data = frames[0]["frame"]
        dataset_stage = "source"

    # Stage-aware rules: a rule declared for one stage only runs at that
    # dataset position, and at the transformed stage a rule checks its
    # 'transformed_column' (when configured) instead of the raw 'column',
    # so a rename transformation cannot make a rule silently unexecutable.
    stage_checks = stage_rules(quality_checks, dataset_stage)
    results = run_quality_checks(data, stage_checks)
    metrics = compute_quality_metrics(data, results, rules=stage_checks,
                                      duplicate_keys=duplicate_keys)
    structured = build_dataset_quality(
        source_name or "combined", dataset_stage, data, results, metrics,
        rules=stage_checks)
    failed_errors = len(failed_error_rules(results))
    log.info("Quality checks (%s stage): %d rule(s), %d failed with error "
             "severity", stage, len(results), failed_errors)
    _emit(progress, {"stage": "quality", "status": "success",
                     "records": len(data), "rules": len(results),
                     "failed_errors": failed_errors})

    outcome = _outcome(None, results=results, metrics=metrics,
                       records=len(data), columns=len(data.columns),
                       structured=structured.to_dict(),
                       source_errors=source_errors)

    if write_reports:
        resolved_dir = Path(output_dir)
        if not resolved_dir.is_absolute():
            resolved_dir = Path(config_path).resolve().parent / resolved_dir
        outcome["report_files"] = write_quality_report_files(
            outcome, resolved_dir)
        log.info("Quality report written to %s",
                 ", ".join(outcome["report_files"].values()))
    return outcome

def inspect_source(config_path: str | Path,
                   source_name: str,
                   limit: int = 10,
                   flow: str | None = None) -> dict:
    """Inspect ONE configured source through its connector (read-only).

    Validates the configuration, resolves the named source through the
    registry and asks its connector for metadata and a small preview - the
    SAME connector the ETL run, the profiler and the Data Sources page use.
    Nothing is extracted in full, nothing is loaded, no file or database is
    modified. Returns a dictionary with ``source`` (the normalized
    configuration), ``metadata`` (SourceMetadata) and ``preview`` (a small
    DataFrame, or ``None`` when the source is unavailable).
    """
    config = validate_config(load_config(config_path), config_path)
    # Phase D: the inspection is flow-scoped - in a Multi-Flow configuration
    # the source name is resolved INSIDE the selected flow (two flows may
    # reuse one source name; the inspection reads exactly the requested
    # flow's configuration and never another flow's).
    pipeline, _flow_label = _analysis_pipeline_view(config, flow,
                                                    "inspect-source")
    sources = pipeline["sources"]
    source = next((entry for entry in sources
                   if str(entry.get("name")) == source_name), None)
    if source is None:
        available = ", ".join(str(entry.get("name")) for entry in sources)
        raise ConfigError(
            f"Unknown source {source_name!r}. Configured sources: {available}.")

    connector = get_source_connector(source["type"])
    metadata = connector.get_metadata(source)
    preview = None
    if metadata.available:
        try:
            preview = connector.preview(source, limit=limit)
        except ETLError as exc:
            # An unavailable preview does not make the inspection fail: the
            # metadata above already describes the source.
            metadata.error = str(exc)
            metadata.available = False
    log.info("Inspecting source '%s' (%s): available=%s",
             source_name, source["type"], metadata.available)
    return {"source": source, "metadata": metadata, "preview": preview}
