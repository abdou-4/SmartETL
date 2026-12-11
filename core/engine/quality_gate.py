"""The pre-load quality gate and the deterministic quality evaluation
helpers shared by the run path and the ``quality-check`` CLI command.

A run with incremental extraction executes the configured
error-severity rules BEFORE loading: a failing rule stops the run
before the destination is touched, so previous records and the
previous watermark stay intact.
"""

from __future__ import annotations

import pandas as pd
# Phase 2: the Data Profiling and Quality Engine lives in the profiling/
# package - pure pandas, deterministic, no database access and no Streamlit.
# etl.py orchestrates it with the existing extractors and transformers; the
# profiling package never imports etl, so there is no import cycle.
from profiling import (compute_quality_metrics, failed_error_rules,
                       run_quality_checks, stage_rules)
# Phase 3.1: the connector architecture. The source and destination
# implementations (and the generic SQLAlchemy helpers) moved into the
# connectors/ package; this engine resolves them through the registries.
# The public function names are re-exported below so every existing caller
# (tests, app.py) keeps working unchanged.
from connectors.base import ETLError

from core.engine.logging_setup import (  # noqa: F401
    log,
)

class QualityGateError(ETLError):
    """An error-severity quality rule failed for an incremental run.

    Phase 3.4: a run with incremental extraction executes the configured
    error-severity quality rules on the extracted data BEFORE loading. A
    failing rule stops the run before the destination is touched, so the
    previous records and the previous watermark stay intact.
    """

def _run_quality_gate(data: pd.DataFrame, config: dict,
                      context: str) -> None:
    """Error-severity quality rules for incremental runs (stop before load).

    The gate runs the configured rules on the combined extracted data (the
    same stage the ``quality-check`` command uses by default) and raises
    :class:`QualityGateError` when an error-severity rule failed - the load
    never starts, the previous destination data and the previous watermark
    stay intact. Warnings never block (same policy as the quality-check
    exit code). A quality section with ``enabled: false`` never gates.
    """
    section = _quality_section(config)
    if not section["enabled"] or data is None:
        return
    stage_checks = stage_rules(section["checks"], "combined")
    if not stage_checks:
        return
    results = run_quality_checks(data, stage_checks)
    failed = failed_error_rules(results)
    if failed:
        names = ", ".join(str(result["name"]) for result in failed)
        raise QualityGateError(
            f"Quality gate failed before loading ({context}): error-severity "
            f"rule(s) {names} did not pass on the extracted data. Nothing "
            f"was loaded and the previous watermark was preserved. Warnings "
            f"never block a run; fix the data or lower the severity.")
    log.info("Quality gate passed (%s): %d rule(s) checked on %d record(s)",
             context, len(results), len(data))

def _quality_enforcement_error(quality_summary: dict,
                               pipeline_name: str) -> QualityGateError:
    """The blocking error for a fail_on_error run with failed error rules."""
    failed = [result for result in quality_summary["results"]
              if result.get("severity") == "error"
              and (result.get("error") or result.get("passed") is False)]
    names = ", ".join(str(result["name"]) for result in failed)
    return QualityGateError(
        f"Quality enforcement stopped pipeline '{pipeline_name}' before the "
        f"destination load ({quality_summary['stage']} stage): "
        f"error-severity rule(s) {names} did not pass "
        f"(execution_mode: fail_on_error). Nothing was loaded. Warnings and "
        f"info findings never block a run; fix the data, lower the severity "
        f"or switch execution_mode back to report_only.")

def _quality_section(config: dict) -> dict:
    """The normalized quality section of the configuration (never None)."""
    quality = (config.get("pipeline") or {}).get("quality") or {}
    if not isinstance(quality, dict):
        return {"enabled": True, "execution_mode": "report_only",
                "duplicate_keys": [], "checks": []}
    return {
        "enabled": quality.get("enabled", True),
        "execution_mode": quality.get("execution_mode", "report_only"),
        "duplicate_keys": list(quality.get("duplicate_keys") or []),
        "checks": list(quality.get("checks") or []),
    }

def _quality_rules_of(config: dict) -> tuple[list[dict], list[dict]]:
    """(duplicate_keys, checks) of the optional quality section (normalized)."""
    section = _quality_section(config)
    return section["duplicate_keys"], section["checks"]

def _evaluate_quality(data: pd.DataFrame, config: dict,
                      dataset_stage: str) -> dict | None:
    """Run the stage-appropriate quality rules on one dataset (read-only).

    Returns ``None`` when quality is disabled or no rule applies at this
    dataset position; otherwise a small summary with the check results, the
    metrics and the failed error-severity rules - the SAME evaluation the
    ``quality-check`` command reports, reused by the pipeline so the run
    summary and the CLI never compute quality differently.
    """
    section = _quality_section(config)
    if not section["enabled"]:
        return None
    stage_checks = stage_rules(section["checks"], dataset_stage)
    if not stage_checks:
        return None
    results = run_quality_checks(data, stage_checks)
    metrics = compute_quality_metrics(data, results, rules=stage_checks,
                                      duplicate_keys=section["duplicate_keys"])
    return {
        "stage": dataset_stage,
        "execution_mode": section["execution_mode"],
        "results": results,
        "metrics": metrics,
        "failed_error_rules": len(failed_error_rules(results)),
        "failed_rules": len([r for r in results
                             if not r.get("error")
                             and r.get("passed") is False]),
    }
