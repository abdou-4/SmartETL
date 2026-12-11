"""Report rendering and file export for the profiling engine (Phase 2).

Two formats are produced from the same structured report dictionary:

- JSON (``report_to_json``): the complete machine-readable profile.
- Markdown (``report_to_markdown``): a readable summary for humans.

Both contain only aggregates - no database credentials, no DSNs and no whole
source records (top values are limited to low-cardinality columns and
truncated). ``write_report_files`` writes timestamped files such as
``reports/profile_2026-12-03_150000.json`` without overwriting older ones.
"""

from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


# --------------------------------------------------------------------------- #
# JSON serialization
# --------------------------------------------------------------------------- #

def _jsonify(value: Any) -> Any:
    """Recursively convert a profile structure into JSON-safe plain types."""
    if value is None:
        return None
    if isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        return None if (math.isnan(value) or math.isinf(value)) else value
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating,)):
        number = float(value)
        return None if (math.isnan(number) or math.isinf(number)) else number
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, (pd.Timestamp, datetime)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _jsonify(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set, pd.Index)):
        return [_jsonify(item) for item in value]
    if isinstance(value, pd.DataFrame):  # profiles never contain frames
        return f"<DataFrame {value.shape[0]}x{value.shape[1]}>"
    return str(value)


def report_to_json(report: dict) -> str:
    """Full report as pretty-printed JSON (NaN/inf become null)."""
    return json.dumps(_jsonify(report), indent=2, ensure_ascii=False,
                      default=str)


# --------------------------------------------------------------------------- #
# Markdown rendering
# --------------------------------------------------------------------------- #

def _fmt(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:g}"
    return str(value)


def _pct(value: Any) -> str:
    return "—" if value is None else f"{value:g}%"


def _dataset_section(title: str, profile: dict) -> list[str]:
    """Markdown block for one profiled dataset."""
    lines = [f"### {title}", ""]
    stats = profile.get("dataset", {})
    lines += [
        "| Metric | Value |",
        "|---|---:|",
        f"| Records | {_fmt(stats.get('rows'))} |",
        f"| Columns | {_fmt(stats.get('columns'))} |",
        f"| Missing cells | {_fmt(stats.get('missing_cells'))} |",
        f"| Columns with missing values | {_fmt(stats.get('columns_with_missing'))} |",
        f"| Empty rows | {_fmt(stats.get('empty_rows'))} |",
        f"| Duplicate rows | {_fmt(stats.get('duplicate_rows'))} |",
        f"| Completeness | {_pct(stats.get('cell_completeness_pct'))} |",
        "",
    ]

    columns = profile.get("columns", {})
    if columns:
        lines += [
            "| Column | Type | Missing | Unique | Completeness |",
            "|---|---|---:|---:|---:|",
        ]
        for column in columns.values():
            completeness = None
            if column["non_null"] or column["missing"]:
                total = column["non_null"] + column["missing"]
                completeness = round(column["non_null"] / total * 100, 2) \
                    if total else None
            lines.append(
                f"| {_fmt(column['name'])} | {_fmt(column['dtype'])} "
                f"| {_fmt(column['missing'])} | {_fmt(column['unique'])} "
                f"| {_pct(completeness)} |")
        lines.append("")

    issues = profile.get("issues", [])
    if issues:
        lines += ["#### Detected issues", ""]
        for issue in issues:
            where = f" ({issue['column']})" if issue.get("column") else ""
            lines.append(f"- **[{issue['severity'].upper()}]** "
                         f"{issue['category'].replace('_', ' ')}{where}: "
                         f"{issue['detail']}")
        lines.append("")

    quality = profile.get("quality")
    if quality:
        results = quality.get("results", [])
        if results:
            lines += ["#### Quality rules", ""]
            lines += ["| Rule | Type | Column | Severity | Affected | "
                      "Checked | Status |", "|---|---|---|---|---:|---:|---|"]
            for result in results:
                if result.get("error"):
                    status = "not executable"
                elif result.get("skipped"):
                    status = "skipped"
                else:
                    status = "PASS" if result["passed"] else "FAIL"
                affected = "—" if result.get("affected") is None \
                    else _fmt(result["affected"])
                checked = "—" if result.get("checked") is None \
                    else _fmt(result["checked"])
                lines.append(
                    f"| {_fmt(result['name'])} | {_fmt(result['type'])} "
                    f"| {_fmt(result['column'])} | {_fmt(result['severity'])} "
                    f"| {affected} | {checked} | {status} |")
            lines.append("")
        metrics = quality.get("metrics", {})
        lines += ["#### Quality metrics", ""]
        lines += ["| Metric | Value |", "|---|---:|",
                  f"| Completeness | {_pct(metrics.get('completeness_pct'))} |",
                  f"| Duplicate rate | {_pct(metrics.get('duplicate_rate_pct'))} |",
                  f"| Validation rate | {_pct(metrics.get('validation_rate_pct'))} |",
                  ""]
        lines.append(f"*Duplicate rate definition: "
                     f"{metrics.get('duplicate_rate_definition', '—')}. "
                     f"Validation rate: "
                     f"{metrics.get('validation_rate_definition', '—')}.*")
        lines.append("")
    return lines


def report_to_markdown(report: dict) -> str:
    """Human-readable Markdown summary of the report."""
    meta = report.get("meta", {})
    lines = [
        "# SmartETL profile report", "",
        f"- Generated: {_fmt(meta.get('generated_at'))}",
        f"- Pipeline: {_fmt(meta.get('pipeline'))}",
        f"- Configuration: `{_fmt(meta.get('config_file'))}`",
        f"- Scope: {_fmt(meta.get('scope'))}",
        "- Mode: read-only profiling (no data was modified, no load executed)",
        "",
    ]

    for error in report.get("source_errors", []):
        lines.append(f"> **Source error** - {error.get('name')}: "
                     f"{error.get('error')}")
    if report.get("source_errors"):
        lines.append("")

    transform_error = report.get("error")
    if transform_error:
        lines += ["> **Transformation failed** - "
                  f"{transform_error.get('message')}",
                  "> The comparison between raw and transformed data could "
                  "not be completed; the profiles collected before the "
                  "failure are included below.", ""]

    for title, key in (("Combined raw data (before transformations)",
                        "combined"),
                       ("Transformed pipeline output", "transformed")):
        block = report.get(key)
        if block and block.get("profile"):
            lines += _dataset_section(title, block["profile"])

    for name, block in (report.get("source_profiles") or {}).items():
        lines += _dataset_section(f"Source '{name}'", block["profile"])

    comparison = report.get("comparison")
    if comparison:
        lines += ["## Before / after comparison (combined -> transformed)",
                  ""]
        lines += ["| Metric | Before | After | Change |",
                  "|---|---:|---:|---:|"]
        for row in comparison.get("rows", []):
            lines.append(f"| {_fmt(row['metric'])} | {_fmt(row['before'])} "
                         f"| {_fmt(row['after'])} | {_fmt(row['change'])} |")
        lines.append("")
        if comparison.get("rules"):
            lines += ["| Rule | Before | After |", "|---|---|---|"]
            for row in comparison["rules"]:
                lines.append(f"| {_fmt(row['rule'])} | {_fmt(row['before'])} "
                             f"| {_fmt(row['after'])} |")
            lines.append("")

    files = report.get("files") or {}
    if files:
        lines += ["## Written files", ""]
        for format_name, path in files.items():
            lines.append(f"- {format_name}: `{path}`")
        lines.append("")

    lines.append("---")
    lines.append("_Deterministic, read-only profiling. Metrics are reported "
                 "separately; no overall good/bad score is applied._")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Quality-check reports (deterministic results of one quality-check run)
# --------------------------------------------------------------------------- #

def quality_stem(now: datetime | None = None) -> str:
    """``quality_YYYY-MM-DD_HHMMSS`` stem used for quality report filenames."""
    moment = now or datetime.now()
    return moment.strftime("quality_%Y-%m-%d_%H%M%S")


def _status_of(result: dict) -> str:
    """PASS / FAIL / SKIPPED / NOT EXECUTABLE - the shared status vocabulary."""
    if result.get("error"):
        return "NOT EXECUTABLE"
    if result.get("skipped"):
        return "SKIPPED"
    passed = result.get("passed")
    if passed is None:
        return "SKIPPED"
    return "PASS" if passed else "FAIL"


def quality_outcome_to_markdown(outcome: dict) -> str:
    """Human-readable Markdown report of one quality-check run.

    Contains only deterministic aggregates: no credentials, no DSNs, no API
    keys and no record values (affected counts and record REFERENCES are
    included where available; references are positional indexes, not data).
    """
    meta = outcome.get("meta", {}) if "meta" in outcome else outcome
    lines = ["# SmartETL quality report", ""]
    lines += [
        f"- Generated: {_fmt(meta.get('generated_at'))}",
        f"- Pipeline: {_fmt(meta.get('pipeline'))}",
        f"- Configuration: `{_fmt(meta.get('config_file'))}`",
        f"- Stage: {_fmt(outcome.get('stage'))}",
        f"- Dataset: {_fmt(outcome.get('dataset') or 'combined sources')}",
        f"- Execution mode: {_fmt(meta.get('execution_mode'))}",
        "- Mode: read-only quality checks (no data was modified, no load "
        "executed)",
        "",
    ]

    for error in outcome.get("source_errors", []):
        lines.append(f"> **Source error** - {error.get('name')}: "
                     f"{error.get('error')}")
    if outcome.get("source_errors"):
        lines.append("")

    if outcome.get("note"):
        lines += [f"> {outcome['note']}", ""]
        return "\n".join(lines)

    duration = meta.get("duration_s")
    lines += [
        "| Metric | Value |", "|---|---:|",
        f"| Records checked | {_fmt(outcome.get('records'))} |",
        f"| Columns | {_fmt(outcome.get('columns'))} |",
        f"| Rules configured | {_fmt(meta.get('rules_configured'))} |",
        f"| Execution time | "
        f"{'—' if duration is None else format(duration, '.3f')} s |",
        "",
    ]

    results = outcome.get("results", [])
    if results:
        lines += ["## Quality rules", ""]
        lines += ["| Rule | Type | Column | Severity | Stage | Affected | "
                  "Checked | Status |",
                  "|---|---|---|---|---|---:|---:|---|"]
        for result in results:
            affected = "—" if result.get("affected") is None \
                else _fmt(result["affected"])
            checked = "—" if result.get("checked") is None \
                else _fmt(result["checked"])
            lines.append(
                f"| {_fmt(result.get('name'))} | {_fmt(result.get('type'))} "
                f"| {_fmt(result.get('column'))} "
                f"| {_fmt(result.get('severity'))} "
                f"| {_fmt(result.get('stage') or 'all')} "
                f"| {affected} | {checked} | {_status_of(result)} |")
        lines.append("")
        for result in results:
            if result.get("skipped"):
                lines.append(f"- **Skipped rule** `{result.get('name')}`: "
                             f"{result.get('explanation')}")
        if any(result.get("skipped") for result in results):
            lines.append("")

    metrics = outcome.get("metrics") or {}
    if metrics:
        lines += ["## Quality metrics", ""]
        lines += ["| Metric | Value |", "|---|---:|",
                  f"| Completeness | {_pct(metrics.get('completeness_pct'))} |",
                  f"| Duplicate rate | {_pct(metrics.get('duplicate_rate_pct'))} |",
                  f"| Validation rate | {_pct(metrics.get('validation_rate_pct'))} |",
                  f"| Rules passed | {_fmt(metrics.get('rules_passed'))} |",
                  f"| Rules failed | {_fmt(metrics.get('rules_failed'))} |",
                  f"| Rules skipped | {_fmt(metrics.get('rules_skipped'))} |",
                  f"| Rules not executable | {_fmt(metrics.get('rules_error'))} |",
                  ""]
        lines.append(f"*Duplicate rate definition: "
                     f"{metrics.get('duplicate_rate_definition', '—')}. "
                     f"Validation rate: "
                     f"{metrics.get('validation_rate_definition', '—')}.*")
        lines.append("")

    lines.append("---")
    lines.append("_Deterministic, read-only quality results. Metrics are "
                 "reported separately; no overall good/bad score is "
                 "applied._")
    return "\n".join(lines)


def write_quality_report_files(outcome: dict, output_dir: str | Path,
                               formats: list[str] | tuple[str, ...] =
                               ("json", "markdown"),
                               stem: str | None = None) -> dict[str, str]:
    """Write one quality-check outcome as timestamped JSON/Markdown files.

    Same conventions as :func:`write_report_files`: timestamped names such as
    ``reports/quality_2026-12-05_150000.json``, no overwriting, and the JSON
    payload is the complete machine-readable outcome.
    """
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    base = stem or quality_stem()
    renderers = {"json": (".json", report_to_json),
                 "markdown": (".md", quality_outcome_to_markdown)}
    written: dict[str, str] = {}
    for format_name in (name.lower() for name in formats):
        if format_name not in renderers:
            raise ValueError(
                f"Unsupported report format {format_name!r}. "
                "Supported formats: json, markdown.")
        extension, renderer = renderers[format_name]
        path = directory / f"{base}{extension}"
        counter = 1
        while path.exists():  # never overwrite an existing report
            counter += 1
            path = directory / f"{base}-{counter}{extension}"
        path.write_text(renderer(outcome), encoding="utf-8")
        written[format_name] = str(path)
    return written


# --------------------------------------------------------------------------- #
# File export
# --------------------------------------------------------------------------- #

def timestamped_stem(now: datetime | None = None) -> str:
    """``profile_YYYY-MM-DD_HHMMSS`` stem used for report filenames."""
    moment = now or datetime.now()
    return moment.strftime("profile_%Y-%m-%d_%H%M%S")


def write_report_files(report: dict, output_dir: str | Path,
                       formats: list[str] | tuple[str, ...] =
                       ("json", "markdown"),
                       stem: str | None = None) -> dict[str, str]:
    """Write the report in the requested formats with timestamped names.

    ``formats`` accepts ``"json"`` and ``"markdown"``. If a file with the same
    stem already exists (several runs within one second), a numeric suffix is
    appended instead of overwriting. Returns ``{"json": path, "markdown": ..
    }`` with the written paths as strings.
    """
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)

    base = stem or timestamped_stem()
    renderers = {"json": (".json", report_to_json),
                 "markdown": (".md", report_to_markdown)}
    written: dict[str, str] = {}

    for format_name in (name.lower() for name in formats):
        if format_name not in renderers:
            raise ValueError(
                f"Unsupported report format {format_name!r}. "
                "Supported formats: json, markdown.")
        extension, renderer = renderers[format_name]
        path = directory / f"{base}{extension}"
        counter = 1
        while path.exists():  # never overwrite an existing report
            counter += 1
            path = directory / f"{base}-{counter}{extension}"
        path.write_text(renderer(report), encoding="utf-8")
        written[format_name] = str(path)
    return written
