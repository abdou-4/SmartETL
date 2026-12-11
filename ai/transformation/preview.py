"""Dry-run preview of proposed transformations (Phase 4.2).

Before approval, the user can see what the accepted recommendations
would ACTUALLY do. The preview is a DRY RUN with strict guarantees:

- it retrieves the dataset through the EXISTING source connectors (the
  engine's own read-only extraction - no second connector layer);
- it works on a deep copy; the input DataFrame is never modified;
- it applies transformations with the ENGINE's own deterministic
  functions (``etl.apply_transforms``) - AI-generated code is never
  executed (there is nothing to execute: the recommendations are
  configuration data for registered transformations);
- it never writes to a source, never modifies a file and never loads
  anything into a destination - there is no load step at all;
- it profiles the FULL result frame with the existing profiling engine
  and reports the real before/after numbers - improvements are never
  fabricated, and the preview is never silently limited to the first
  rows;
- steps that fail (or were rejected by validation) are reported
  honestly as "could not be previewed" - the run stops at the first
  failing step, exactly like a real pipeline run would.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from profiling.profiler import compare_profiles, profile_dataframe


@dataclass
class DryRunResult:
    """The complete, display-safe outcome of one dry run."""

    ok: bool = False
    error: str | None = None
    original_rows: int = 0
    original_columns: int = 0
    result_rows: int = 0
    result_columns: int = 0
    original_sample: pd.DataFrame | None = None
    result_sample: pd.DataFrame | None = None
    profile_before: dict | None = None
    profile_after: dict | None = None
    comparison: dict | None = None
    step_events: list[dict] = field(default_factory=list)
    steps_not_previewed: list[str] = field(default_factory=list)
    executed_steps: list[str] = field(default_factory=list)
    duration_ms: float | None = None


def run_dry_run(frame: pd.DataFrame,
                steps: list[dict],
                quality_rules: list[dict] | None = None,
                duplicate_keys: list[dict] | None = None,
                sample_rows: int = 10,
                progress: Any = None) -> DryRunResult:
    """Apply ``steps`` to a safe copy of ``frame`` and compare.

    ``steps`` is the full ordered list of engine steps (the configured
    ones followed by the accepted recommendations, or any other list the
    interface shows before saving). ``quality_rules`` /
    ``duplicate_keys`` come from the pipeline's quality section, so the
    quality metrics are recalculated on the SAME rules as the pipeline.

    The input frame is NEVER modified (the engine's
    ``apply_transforms`` copies, and this module deep-copies again -
    the tests assert both). Nothing is written anywhere.
    """
    result = DryRunResult()
    if frame is None:
        result.error = "No dataset was provided for the dry run."
        return result

    working = frame.copy(deep=True)
    result.original_rows = int(len(frame))
    result.original_columns = int(len(frame.columns))
    result.original_sample = frame.head(sample_rows).copy()

    started = time.monotonic()
    try:
        result.profile_before = profile_dataframe(
            frame, quality_rules, duplicate_keys)
    except Exception as exc:
        result.error = f"Profiling the original data failed: {exc}"
        return result

    # Apply the engine's own deterministic functions, capturing per-step
    # progress events (a failing step aborts the sequence, exactly like
    # a real run - the remaining steps are reported honestly).
    transformed = None
    try:
        transformed = _apply_with_events(working, steps, result)
    except Exception as exc:
        result.error = (f"The dry run stopped at the transformation "
                        f"stage: {exc}")
    finally:
        result.duration_ms = round((time.monotonic() - started) * 1000, 1)

    if transformed is None:
        result.steps_not_previewed = _remaining_steps(steps, result)
        return result

    result.result_rows = int(len(transformed))
    result.result_columns = int(len(transformed.columns))
    result.result_sample = transformed.head(sample_rows).copy()
    try:
        result.profile_after = profile_dataframe(
            transformed, quality_rules, duplicate_keys)
    except Exception as exc:
        result.error = (f"The transformed data could not be profiled: "
                        f"{exc}")
        return result
    result.comparison = compare_profiles(result.profile_before,
                                         result.profile_after)
    result.ok = True
    return result


def _apply_with_events(frame: pd.DataFrame, steps: list[dict],
                       result: DryRunResult) -> pd.DataFrame:
    """``etl.apply_transforms`` with per-step event capture.

    ``etl`` is imported lazily so this module stays importable without
    the engine (mirrors ``ai.transformation.registry``).
    """
    import etl  # lazy: keeps the AI layer lightweight

    def _on_event(event: dict) -> None:
        result.step_events.append(dict(event))
        if event.get("stage") == "transform" \
                and event.get("status") == "success":
            result.executed_steps.append(str(event.get("name")))

    return etl.apply_transforms(frame, list(steps), progress=_on_event)


def _remaining_steps(steps: list[dict], result: DryRunResult) -> list[str]:
    """The step names after the failure point (honesty about the halt)."""
    executed = len([event for event in result.step_events
                    if event.get("status") == "success"
                    and event.get("stage") == "transform"])
    remaining = []
    for index, step in enumerate(steps):
        if index >= executed:
            name = step.get("step") if isinstance(step, dict) else "?"
            remaining.append(str(name))
    return remaining


__all__ = ["DryRunResult", "run_dry_run"]
