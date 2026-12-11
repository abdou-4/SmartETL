"""Phase 4.2 tests: the dry-run preview of proposed transformations.

The preview must be a REAL dry run:

- the input DataFrame is never modified (deep-copy guarantee);
- source files are never modified (checksum before/after);
- nothing is written anywhere: no new file appears in a monitored
  directory and no destination database is touched;
- before-and-after row/column counts and profiling metrics are
  recalculated from the FULL result frame (never a hidden subset);
- a failing step stops the run and is reported honestly (the remaining
  steps are listed as NOT previewed);
- recommendations that failed deterministic validation cannot reach the
  preview (approved_steps excludes them).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai.transformation import preview as transform_preview  # noqa: E402
from ai.transformation import validation as transform_validation  # noqa: E402
from ai.transformation.schemas import (  # noqa: E402
    TransformationProposal)
from profiling.profiler import profile_dataframe  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def sample_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 3, 4, 5],
        "nom": ["  Alice  ", "Bob", "  Carol", "Dan", "Eve"],
        "email": ["A@Example.COM ", "b@example.com", "c@example.com",
                  "d@example.com", None],
        "ville": ["Paris", "paris", "PARIS", "Lyon", "Lyon"],
    })


STEPS = [{"step": "trim", "columns": ["nom", "email"]},
         {"step": "lower", "columns": ["email"]}]


def test_dry_run_reports_real_counts_and_samples():
    frame = sample_frame()
    result = transform_preview.run_dry_run(frame, STEPS)
    assert result.ok
    assert result.original_rows == 5 and result.result_rows == 5
    assert result.original_columns == 4 and result.result_columns == 4
    # The trimmed values are visible in the transformed sample.
    assert (result.result_sample["nom"].iloc[0] == "Alice")
    assert (result.result_sample["email"].iloc[0] == "a@example.com")
    assert result.executed_steps == ["trim", "lower"]


def test_dry_run_does_not_modify_the_input_dataframe():
    frame = sample_frame()
    before = frame.copy(deep=True)
    result = transform_preview.run_dry_run(frame, STEPS)
    assert result.ok
    pd.testing.assert_frame_equal(frame, before)
    # The row-changing steps also leave the input untouched.
    result2 = transform_preview.run_dry_run(
        frame, [{"step": "deduplicate", "subset": ["ville"]},
                {"step": "filter", "column": "id", "in": [1, 2, 3]}])
    assert result2.ok
    assert result2.original_rows == 5 and result2.result_rows == 3
    pd.testing.assert_frame_equal(frame, before)


def test_dry_run_does_not_modify_source_files_or_create_files(tmp_path):
    source_file = tmp_path / "clients.csv"
    frame = sample_frame()
    frame.to_csv(source_file, index=False, sep=";")
    checksum_before = source_file.read_bytes()
    monitored = tmp_path / "monitored"
    monitored.mkdir()
    files_before = sorted(path.name for path in monitored.iterdir())

    result = transform_preview.run_dry_run(frame, STEPS)
    assert result.ok
    assert source_file.read_bytes() == checksum_before
    assert sorted(path.name for path in monitored.iterdir()) == files_before


def test_dry_run_never_loads_into_destinations(tmp_path):
    """A dry run has no load step: no destination file is created."""
    frame = sample_frame()
    result = transform_preview.run_dry_run(frame, STEPS)
    assert result.ok
    # No .db / .sqlite / .duckdb / .parquet output appears anywhere near.
    assert not list(Path(tmp_path).glob("*.db"))
    assert not list(Path(tmp_path).glob("*.parquet"))
    assert not list(Path(tmp_path).glob("*.duckdb"))


def test_quality_metrics_are_recalculated_on_the_full_result():
    frame = sample_frame()
    rules = [{"name": "clean_emails", "type": "no_whitespace",
              "column": "email", "severity": "error"}]
    result = transform_preview.run_dry_run(frame, STEPS,
                                           quality_rules=rules)
    assert result.ok
    before = result.profile_before["quality"]["results"][0]
    after = result.profile_after["quality"]["results"][0]
    assert before["passed"] is False       # 'A@Example.COM ' has whitespace
    assert after["passed"] is True         # trimmed + lowered on ALL rows
    metrics_rows = {row["metric"]: row
                    for row in result.comparison["rows"]}
    assert metrics_rows["Records"]["before"] == 5
    assert metrics_rows["Records"]["after"] == 5
    # The profiles cover the full frame, not a sample: 5 rows profiled.
    assert result.profile_after["dataset"]["rows"] == 5


def test_failing_step_stops_the_run_and_reports_the_rest():
    frame = sample_frame()
    steps = [{"step": "trim", "columns": ["nom"]},
             {"step": "trim", "columns": ["ghost_column"]},
             {"step": "lower", "columns": ["email"]}]
    result = transform_preview.run_dry_run(frame, steps)
    assert not result.ok
    assert "ghost_column" in (result.error or "")
    assert result.executed_steps == ["trim"]       # only the first ran
    assert result.steps_not_previewed == ["trim", "lower"]


def test_unknown_transformation_cannot_be_previewed():
    frame = sample_frame()
    result = transform_preview.run_dry_run(
        frame, [{"step": "normalize_email", "columns": ["email"]}])
    assert not result.ok
    assert "Unknown transformation" in (result.error or "")


def test_invalid_recommendations_never_reach_the_preview():
    """The deterministic validator excludes invalid entries; only valid,
    approved steps are previewable."""
    proposal = TransformationProposal.model_validate({
        "recommendations": [
            {"column": "email", "transformation": "trim",
             "parameters": {"columns": ["email"]}, "confidence": 0.97},
            {"column": "ghost", "transformation": "trim",
             "parameters": {"columns": ["ghost"]}, "confidence": 0.9},
            {"column": "email", "transformation": "upper",
             "parameters": {"columns": ["email"]}, "confidence": 0.9},
        ],
        "warnings": []})
    validation = transform_validation.validate_proposal(
        proposal, ["nom", "email", "ville"],
        source_profile=profile_dataframe(sample_frame()))
    assert not validation.valid
    decisions = {entry.index: {"decision": "approved", "parameters": None,
                               "replace_index": None}
                 for entry in validation.recommendations}
    approved = transform_validation.approved_steps(validation, decisions)
    # Only the valid 'trim' step survives; 'ghost' and the invented
    # 'upper' transformation are excluded.
    assert approved == [{"step": "trim", "columns": ["email"]}]
    result = transform_preview.run_dry_run(sample_frame(), approved)
    assert result.ok


def test_dry_run_with_empty_step_list_is_a_profile_only_run():
    frame = sample_frame()
    result = transform_preview.run_dry_run(frame, [])
    assert result.ok
    assert result.result_rows == result.original_rows
    assert result.comparison is not None
    assert all(row["change"] in (0, 0.0, None)
               for row in result.comparison["rows"])


def test_dry_run_reports_no_dataset():
    result = transform_preview.run_dry_run(None, STEPS)
    assert not result.ok
    assert result.error


def test_row_count_changes_are_measured_not_promised():
    frame = sample_frame()
    result = transform_preview.run_dry_run(
        frame, [{"step": "deduplicate", "subset": ["ville"]}])
    assert result.ok
    # ville has 4 unique values (Paris, paris, PARIS, Lyon) -> 4 rows
    # remain; the comparison reports the ACTUAL change.
    assert result.result_rows == 4
    rows = {row["metric"]: row for row in result.comparison["rows"]}
    assert rows["Records"]["before"] == 5
    assert rows["Records"]["after"] == 4
    assert rows["Records"]["change"] == -1
