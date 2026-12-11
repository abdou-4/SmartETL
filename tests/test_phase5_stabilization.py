"""Regression tests for Phase 5 UI state, progress and HTML safety."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402


def _view(*, multi: bool = False, batch: bool = False) -> dict:
    pipeline = {
        "name": "phase5_test",
        "sources": [{"name": "source_a", "type": "csv", "path": "input.csv"}],
        "transforms": [{"step": "trim", "columns": ["name"]}],
        "execution": {"batch": {"enabled": batch, "size": 2}},
    }
    if multi:
        pipeline["targets"] = [
            {"name": "warehouse", "type": "sqlite", "path": "out.db",
             "table": "records", "mode": "refresh"},
            {"name": "archive", "type": "parquet", "path": "out.parquet",
             "mode": "overwrite"},
        ]
    else:
        pipeline["target"] = {
            "type": "postgres", "dsn": "${POSTGRES_DSN}",
            "table": "records", "mode": "refresh",
        }
    return app.describe_config({"pipeline": pipeline})


def _prepare_state(view: dict) -> dict:
    state = app.new_state()
    targets = view.get("targets") or [view["target"]]
    state["expected_destinations"] = [
        str(target.get("name") or f"destination_{index + 1}")
        for index, target in enumerate(targets)
    ]
    return state


def test_single_destination_load_events_update_loading_and_output_status():
    view = _view()
    state = _prepare_state(view)

    app.apply_event(state, {
        "stage": "load", "status": "running", "destination": "destination_1",
        "mode": "refresh", "table": "records", "destination_type": "postgres",
    })
    assert state["load"]["status"] == "running"

    app.apply_event(state, {
        "stage": "load", "status": "success", "destination": "destination_1",
        "mode": "refresh", "table": "records", "records": 5,
        "destination_type": "postgres", "before": 8, "deleted": 8,
        "inserted": 5, "committed": True, "final_count": 5,
    })

    assert state["destinations"]["destination_1"]["status"] == "success"
    assert state["load"]["status"] == "success"
    assert state["load"]["records"] == 5
    assert state["load"]["refresh"] == {
        "before": 8, "deleted": 8, "inserted": 5,
        "committed": True, "final_count": 5,
    }
    rendered = app.render_flow_strip(state, view)
    assert 'class="etl-node success"><div class="etl-t">LOADING' in rendered
    assert 'class="etl-node success"><div class="etl-t">POSTGRESQL OUTPUT' in rendered


def test_single_entry_targets_use_the_named_destination_event():
    view = app.describe_config({"pipeline": {
        "name": "one_target_list",
        "sources": [{"name": "s", "type": "csv", "path": "x.csv"}],
        "targets": [{"name": "local", "type": "sqlite", "path": "out.db",
                     "table": "records", "mode": "append"}],
    }})
    assert view["target"]["file"] == "out.db"
    assert view["target"]["table"] == "records"
    assert view["target"]["type"] == "sqlite"
    assert view["target"]["mode"] == "append"
    state = _prepare_state(view)
    app.apply_event(state, {
        "stage": "load", "status": "success", "destination": "local",
        "mode": "append", "records": 3, "table": "records",
    })
    assert state["load"]["status"] == "success"
    assert state["load"]["records"] == 3
    rendered = app.render_flow_strip(state, view)
    assert 'class="etl-node success"><div class="etl-t">LOADING' in rendered


def test_multi_destination_load_aggregate_tracks_partial_failure_truthfully():
    view = _view(multi=True)
    state = _prepare_state(view)

    app.apply_event(state, {
        "stage": "load", "status": "running", "destination": "warehouse",
        "mode": "refresh", "table": "records",
    })
    assert state["load"]["status"] == "running"

    app.apply_event(state, {
        "stage": "load", "status": "success", "destination": "warehouse",
        "mode": "refresh", "records": 4, "table": "records",
        "before": 6, "deleted": 6, "inserted": 4, "committed": True,
        "final_count": 4,
    })
    # One destination succeeded; the other has not finished yet.
    assert state["load"]["status"] == "running"

    app.apply_event(state, {
        "stage": "load", "status": "failed", "destination": "archive",
        "mode": "overwrite", "file": "out.parquet", "error": "write failed",
    })
    assert state["load"]["status"] == "partial_failure"
    assert state["load"]["records"] == 4
    rendered = app.render_flow_strip(state, view)
    assert "partial_failure" in rendered
    assert "1/2 destinations completed" in rendered
    assert "1 failed" in rendered


def test_multi_destination_all_success_and_all_failed_aggregates():
    view = _view(multi=True)
    state = _prepare_state(view)
    for name in ("warehouse", "archive"):
        app.apply_event(state, {
            "stage": "load", "status": "success", "destination": name,
            "mode": "append", "records": 2,
        })
    assert state["load"]["status"] == "success"

    failed = _prepare_state(view)
    for name in ("warehouse", "archive"):
        app.apply_event(failed, {
            "stage": "load", "status": "failed", "destination": name,
            "mode": "append", "error": "failed",
        })
    assert failed["load"]["status"] == "failed"
    failed_rendered = app.render_flow_strip(failed, view)
    assert "0/2 destinations completed" in failed_rendered
    assert "2 failed" in failed_rendered


def test_final_pipeline_destination_summary_is_authoritative_for_single_target():
    view = _view()
    state = _prepare_state(view)
    app.apply_event(state, {
        "stage": "pipeline", "status": "success", "overall_status": "success",
        "duration": 0.5, "destinations": [{
            "name": "destination_1", "status": "success", "records_written": 7,
            "mode": "refresh", "table": "records", "committed": True,
            "details": {"before": 9, "deleted": 9, "inserted": 7,
                         "committed": True, "final_count": 7},
        }],
    })
    assert state["load"]["status"] == "success"
    assert state["load"]["records"] == 7
    assert state["load"]["refresh"]["final_count"] == 7


def test_batch_load_events_keep_legacy_progress_state_without_destination_entry():
    state = _prepare_state(_view(batch=True))
    app.apply_event(state, {
        "stage": "load", "status": "running", "mode": "append",
        "batch": 2, "total_batches": 5, "records": 4, "extracted": 4,
    })
    assert state["load"]["status"] == "running"
    assert state["load"]["batch"] == 2
    assert state["destinations"] == {}
    app.apply_event(state, {
        "stage": "load", "status": "success", "mode": "append",
        "records": 11, "batches": 5,
    })
    assert state["load"]["status"] == "success"
    assert state["load"]["records"] == 11


def test_full_mode_progress_total_does_not_include_a_phantom_load_stage():
    view = _view()
    assert app._progress_total_units(view) == 1 + 1 + 1 + 1 + 1


def test_full_mode_progress_counts_logical_units_once_and_reserves_finalization():
    view = _view()
    completed = set()
    value, _ = app._progress_for_event(
        {"stage": "validate", "status": "success"}, view, completed)
    assert value > 0
    first_value = value
    value, _ = app._progress_for_event(
        {"stage": "validate", "status": "success"}, view, completed, value)
    assert value == first_value

    value, _ = app._progress_for_event(
        {"stage": "extract", "source": "source_a", "status": "success",
         "records": 3}, view, completed, value)
    assert value > first_value
    value, _ = app._progress_for_event(
        {"stage": "load", "destination": "destination_1", "status": "success"},
        view, completed, value)
    assert value <= 0.95
    final_value, text = app._progress_for_event(
        {"stage": "pipeline", "status": "success"}, view, completed, value)
    assert final_value == 1.0
    assert text == "Pipeline completed"


def test_batch_progress_uses_reported_batch_counts_and_is_monotonic():
    view = _view(batch=True)
    completed = set()
    value, _ = app._progress_for_event(
        {"stage": "validate", "status": "success"}, view, completed)
    halfway, label = app._progress_for_event(
        {"stage": "load", "status": "running", "batch": 2,
         "total_batches": 4, "records": 8}, view, completed, value)
    assert 0.05 < halfway < 0.90
    assert "Batch 2/4" in label
    same, _ = app._progress_for_event(
        {"stage": "load", "status": "running", "batch": 1,
         "total_batches": 4, "records": 4}, view, completed, halfway)
    assert same == halfway
    committed, _ = app._progress_for_event(
        {"stage": "load", "status": "success", "records": 14},
        view, completed, same)
    assert committed == 0.95
    complete, _ = app._progress_for_event(
        {"stage": "pipeline", "status": "success"}, view, completed, committed)
    assert complete == 1.0


def test_unknown_batch_total_does_not_fabricate_percentage():
    view = _view(batch=True)
    completed = set()
    value, text = app._progress_for_event(
        {"stage": "load", "status": "running", "batch": 3,
         "total_batches": None, "records": 21}, view, completed)
    assert value == 0.05
    assert "total batch count unavailable" in text


def test_dynamic_flow_values_are_escaped_and_status_class_is_whitelisted():
    rendered = app._node('<img src=x onerror=1>', '<script>alert(1)</script>',
                         'success onmouseover="x"')
    # Dynamic strings are rendered as escaped text, not interpreted markup.
    # The literal attribute text may remain visible after escaping; what must
    # never appear is an actual image element or an injected node attribute.
    assert "&lt;img src=x onerror=1&gt;" in rendered
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in rendered
    assert '<img src=x onerror=1>' not in rendered
    assert 'class="etl-node pending"' in rendered
    assert 'class="etl-node success onmouseover=' not in rendered


def test_event_line_escapes_config_and_connector_values():
    rendered = app.event_line({
        "stage": "extract", "source": '<script>alert("x")</script>',
        "source_type": "csv", "status": "success", "records": 2,
    })
    assert "&lt;script&gt;" in rendered
    assert "<script>" not in rendered


def test_kv_grid_only_allows_exact_generated_status_chip_html():
    trusted = app.status_chip("success")
    rendered = app.kv_grid([
        f"**Status:** {trusted}",
        '**Name:** <span class="etl-chip success" onclick="evil()">success</span>',
    ])
    assert rendered.count('<span class="etl-chip success">success</span>') == 1
    assert "&lt;span" in rendered
    assert 'onclick="evil()"' not in rendered


def test_section_label_escapes_dynamic_text(monkeypatch):
    captured = []
    monkeypatch.setattr(app.st, "markdown", lambda value, **kwargs: captured.append(value))
    app.section_label("<img src=x onerror=1>")
    assert "&lt;img" in captured[0]
    assert "<img" not in captured[0]


def test_dq_severity_chip_does_not_interpolate_unknown_severity():
    rendered = app._dq_severity_chip('<script>')
    assert 'class="etl-chip pending">UNKNOWN</span>' in rendered
    assert "&lt;script&gt;" not in rendered
    assert "<script>" not in rendered


def test_single_destination_failure_keeps_loading_and_output_failed():
    view = _view()
    state = _prepare_state(view)
    app.apply_event(state, {
        "stage": "load", "status": "running", "destination": "destination_1",
        "mode": "refresh",
    })
    app.apply_event(state, {
        "stage": "load", "status": "failed", "destination": "destination_1",
        "mode": "refresh", "rolled_back": True,
        "error": "DBAPIError: [parameters: {'email': 'hidden@example.test'}]",
    })
    assert state["load"]["status"] == "failed"
    assert state["load"]["rolled_back"] is True
    assert state["rolled_back"] is True
    assert "hidden@example.test" not in state["load"]["error"]
    rendered = app.render_flow_strip(state, view)
    assert 'class="etl-node failed"><div class="etl-t">LOADING' in rendered
    assert 'class="etl-node failed"><div class="etl-t">POSTGRESQL OUTPUT' in rendered


def test_single_target_list_preserves_schema_and_empty_refresh_metadata():
    view = app.describe_config({"pipeline": {
        "name": "one_postgres_target",
        "sources": [{"name": "s", "type": "csv", "path": "x.csv"}],
        "targets": [{"name": "analytics", "type": "postgres",
                     "dsn": "${POSTGRES_DSN}", "schema": "reporting",
                     "table": "records", "mode": "refresh",
                     "allow_empty_refresh": True}],
    }})
    assert view["target"]["schema"] == "reporting"
    assert view["target"]["raw_dsn"] == "${POSTGRES_DSN}"
    assert view["target"]["allow_empty_refresh"] is True


def test_single_file_target_uses_file_identity_in_flow_output():
    view = app.describe_config({"pipeline": {
        "name": "one_parquet_target",
        "sources": [{"name": "s", "type": "csv", "path": "x.csv"}],
        "targets": [{"name": "archive", "type": "parquet",
                     "path": "outputs/archive.parquet", "mode": "overwrite"}],
    }})
    state = _prepare_state(view)
    app.apply_event(state, {
        "stage": "load", "status": "success", "destination": "archive",
        "mode": "overwrite", "records": 4, "file": "outputs/archive.parquet",
    })
    rendered = app.render_flow_strip(state, view)
    assert "outputs/archive.parquet" in rendered
    assert 'class="etl-node success"><div class="etl-t">LOADING' in rendered


def test_unknown_quality_severity_uses_neutral_chip_not_success():
    rendered = app._dq_severity_chip("unrecognized-severity")
    assert 'class="etl-chip pending">UNKNOWN</span>' in rendered
    assert 'class="etl-chip success"' not in rendered


def test_streaming_load_failure_without_terminal_event_is_not_left_running():
    state = app.new_state()
    state["load"].update({"status": "running", "mode": "refresh"})
    marked = app._mark_in_progress_load_failed(
        state, "QualityGateError: rejected [parameters: {'email': 'secret@example.test'}]")
    assert marked is True
    assert state["load"]["status"] == "failed"
    assert state["load"].get("committed") is None
    assert state["run_state"] == "failed"
    assert state["failed_stage"] == "Loading / batch processing"
    assert "secret@example.test" not in state["load"]["error"]


def test_streaming_failure_does_not_overwrite_pending_or_committed_load():
    pending = app.new_state()
    assert app._mark_in_progress_load_failed(pending, "failure") is False
    assert pending["load"]["status"] == "pending"

    committed = app.new_state()
    committed["load"].update({"status": "success", "committed": True})
    assert app._mark_in_progress_load_failed(committed, "later failure") is False
    assert committed["load"]["status"] == "success"
    assert committed["load"]["committed"] is True


def test_batch_watermark_failure_does_not_label_committed_destination_as_failed():
    state = app.new_state()
    state["load"].update({"status": "running", "mode": "refresh"})
    error = app.etl.StateStoreError(
        "Destination load COMMITTED successfully, but the watermark could not be saved")
    assert app._mark_in_progress_load_failed(state, error) is True
    assert state["load"]["status"] == "success"
    assert state["load"]["committed"] is True
    assert state["run_state"] == "failed"
    assert state["failed_stage"] == "Watermark persistence"


@pytest.mark.parametrize("overall, expected_state", [
    ("success", "success"),
    ("partial_failure", "partial_failure"),
    ("failed", "failed"),
])
def test_final_pipeline_event_sets_truthful_terminal_state(overall, expected_state):
    state = _prepare_state(_view(multi=True))
    app.apply_event(state, {
        "stage": "pipeline", "status": overall,
        "overall_status": overall,
        "destinations": [
            {"name": "warehouse", "status": "success",
             "records_written": 3, "mode": "refresh", "committed": True},
            {"name": "archive", "status": "failed",
             "records_written": 0, "mode": "overwrite",
             "committed": False, "error": "destination failed"},
        ],
    })
    assert state["run_state"] == expected_state
    assert state["overall_status"] == overall


@pytest.mark.parametrize("overall", ["partial_failure", "failed"])
def test_failed_terminal_progress_does_not_show_one_hundred_percent(overall):
    view = _view(multi=True)
    completed = set()
    previous = 0.72
    value, label = app._progress_for_event(
        {"stage": "pipeline", "status": overall,
         "overall_status": overall}, view, completed, previous)
    assert value == previous
    assert value < 1.0
    assert "failure" in label.lower()


def test_event_line_uses_safe_fallback_for_non_string_status():
    rendered = app.event_line({"stage": "extract", "status": ["success"],
                               "source": "safe-source", "source_type": "csv"})
    assert "INFO" in rendered
    assert "etl-node" not in rendered


def test_source_aggregate_normalizes_unknown_status_values():
    state = app.new_state()
    state["sources"]["source_a"] = {"status": "unexpected", "records": 2}
    assert app._aggregate(["source_a"], state) == "pending"


def test_retry_events_preserve_progress_and_explain_the_retry():
    view = _view(batch=True)
    completed = set()
    previous = 0.62
    value, label = app._progress_for_event(
        {"stage": "retry", "attempt": 2, "max_retries": 3,
         "description": "batched load into archive",
         "error": "sensitive detail is deliberately not rendered"},
        view, completed, previous)
    assert value == previous
    assert "attempt 2/3" in label
    assert "batched load into archive" in label
    assert "sensitive detail" not in label


def test_batch_progress_retry_label_does_not_expose_provider_or_driver_error():
    view = _view(batch=True)
    value, label = app._progress_for_event(
        {"stage": "retry", "attempt": 2, "max_retries": 3,
         "description": "batched load", "error": "secret-value"},
        view, set(), 0.7)
    assert value == 0.7
    assert "Retrying batched load" in label
    assert "2/3" in label
    assert "secret-value" not in label


def test_batch_progress_caps_displayed_batch_at_reported_total_after_retry():
    view = _view(batch=True)
    value, label = app._progress_for_event(
        {"stage": "load", "status": "running", "batch": 7,
         "total_batches": 4, "records": 15}, view, set(), 0.7)
    assert value == 0.9
    assert "Batch 4/4" in label
