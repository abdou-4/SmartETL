"""Phase 4 Stage 5 tests: the Runs & Activity page.

Covered here:

- navigation integration (see test_interface.py) and the page itself:
  an execution summary BEFORE anything starts, the ESTABLISHED run
  controls (reused verbatim - one execution layer, no second engine),
  live event-driven results and the current-session activity view;
- NOTHING executes while a page renders: every run needs an explicit
  button press (asserted with a recorder around the shared
  ``execute_pipeline`` orchestrator);
- single-pipeline and multi-flow execution with real event streams,
  including "run all flows" and "run exactly one selected flow";
- destructive-load confirmation (legacy mode selector and per-flow
  confirmation scoping);
- success / partial failure / failed-run display with SANITIZED errors
  (no DSN, no credential);
- the Activity section: honest empty state, the always-present
  "history is not persisted" explanation, entries recorded exactly once
  with real values only, a bounded list - and full isolation across
  project switches (a project switch drops run state AND activity).

Stage 5 FOLLOW-UP coverage (same file):

- runs started on the Pipeline Overview (legacy AND multi-flow) are
  recorded in the activity IMMEDIATELY at the shared execution
  completion path (ui.services.execution) - no Runs & Activity visit
  needed, never duplicated, never erased by a later run;
- a project switch clears activity recorded from the Overview too;
- entries carry the run's REAL start/finish wall-clock times (run
  level and per flow), captured by the execution layer - parseable,
  ordered and inside the actual test window, never fabricated.

Stage 5 FOLLOW-UP 3 coverage (same file):

- the AGGREGATE run timestamps of a Multi-Flow run belong to the
  execution-call boundaries: started_at is captured exactly once
  immediately before the first execution call and finished_at only when
  the final execution call returns - per-flow events never overwrite
  them (proven with a deterministic monotonic clock, two flows);
- an early failure yields valid run-level timestamps but invents NO
  execution times for flows that never started.

All destinations are throwaway SQLite objects in ``tmp_path`` - no live
service, no credential, no real database is touched.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
import yaml
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402
import etl  # noqa: E402
import streamlit as st  # noqa: E402
from ui import state as ui_state  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers: throwaway configurations (same shapes as the Phase D tests)
# --------------------------------------------------------------------------- #


def _write_csv(path: Path, rows: int = 3, prefix: str = "") -> None:
    names = ["Ali", "Sarah", "Karim", "Lea", "Omar", "Nadia"]
    pd.DataFrame({
        "id": list(range(1, rows + 1)),
        "nom": [f"{prefix}{names[index % len(names)]}"
                for index in range(rows)],
        "email": [f"user{index}@x.io" for index in range(rows)],
    }).to_csv(path, index=False, sep=";")


def _csv_source(name: str, path: Path, **extra) -> dict:
    return {"name": name, "type": "csv", "path": str(path),
            "separator": ";", **extra}


def _sqlite_target(name: str | None, path: Path, table: str = "customers",
                   **extra) -> dict:
    target = {"type": "sqlite", "path": str(path), "table": table,
              "mode": "append", "create_if_missing": True, **extra}
    if name is not None:
        target = {"name": name, **target}
    return target


def _flow(name: str, sources: list[dict], *, target: dict | None = None,
          transforms: list[dict] | None = None) -> dict:
    flow: dict = {"name": name, "sources": sources}
    if transforms:
        flow["transforms"] = transforms
    flow["target"] = target
    return flow


def _legacy_config(tmp_path: Path, mode: str = "append") -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    config = {
        "pipeline": {
            "name": "legacy_pipe",
            "sources": [_csv_source("only_src", tmp_path / "alpha.csv")],
            "target": _sqlite_target("legacy_db", tmp_path / "l.db",
                                     table="legacy", mode=mode),
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return path


def _two_flows_config(tmp_path: Path, beta_mode: str = "append") -> Path:
    """Two flows with DISTINCT csv sources, sqlite append destinations."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    _write_csv(tmp_path / "alpha.csv", rows=3, prefix="A")
    _write_csv(tmp_path / "beta.csv", rows=4, prefix="B")
    config = {
        "pipeline": {
            "name": "stage5_pipe",
            "flows": [
                _flow("flow_alpha",
                      [_csv_source("shared_src", tmp_path / "alpha.csv")],
                      target=_sqlite_target("alpha_db", tmp_path / "a.db",
                                            table="alpha")),
                _flow("flow_beta",
                      [_csv_source("shared_src", tmp_path / "beta.csv")],
                      target=_sqlite_target("beta_db", tmp_path / "b.db",
                                            table="beta", mode=beta_mode)),
            ],
        }
    }
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def _clean_session(monkeypatch):
    """Hermetic session state around every test (bare-mode session state
    persists across tests in one process)."""
    monkeypatch.delenv("MYSQL_DSN", raising=False)
    monkeypatch.delenv("POSTGRES_DSN", raising=False)
    yield
    for key in list(st.session_state.keys()):
        del st.session_state[key]


def _flatten(block) -> list[str]:
    texts: list[str] = []
    children = getattr(block, "children", None)
    items = list(children.values()) if hasattr(children, "values") \
        else (children or [])
    for element in items:
        if hasattr(element, "children"):
            texts.extend(_flatten(element))
        else:
            value = getattr(element, "value", None)
            label = getattr(element, "label", None)
            if isinstance(value, (str, int, float)) and value != "":
                texts.append(str(value))
            elif hasattr(value, "to_string"):
                texts.append(str(value))
            if isinstance(label, str) and label:
                texts.append(label)
    return texts


def _runs_page(monkeypatch, config_path: Path) -> AppTest:
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_runs_activity_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at


def _legacy_success_execute(calls: list[dict], load_mode: str | None):
    """A realistic, event-complete fake of ONE legacy run (no flow keys)."""
    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append({"load_mode": load_mode,
                      "confirm_refresh": confirm_refresh,
                      "confirm_overwrite": confirm_overwrite,
                      "flow": flow})
        mode = load_mode or "append"
        emit({"stage": "validate", "status": "success"})
        emit({"stage": "extract", "status": "success", "source": "only_src",
              "source_type": "csv", "records": 3})
        emit({"stage": "combine", "status": "success", "records": 3})
        emit({"stage": "load", "status": "success", "destination": "legacy_db",
              "destination_type": "sqlite", "table": "legacy", "mode": mode,
              "records": 3, "inserted": 3, "committed": True,
              "duration_s": 0.01})
        emit({"stage": "pipeline", "status": "success",
              "overall_status": "success", "duration": 0.05,
              "destinations": [{"name": "legacy_db", "status": "success",
                                "records_written": 3, "mode": mode,
                                "committed": True, "duration_s": 0.01}]})
        return {"overall_status": "success", "duration": 0.05, "loaded": 3,
                "extracted": 3, "transformed": 3, "load_mode": mode,
                "table": "legacy",
                "source_details": [{"name": "only_src", "type": "csv",
                                    "records": 3}],
                "destinations": [{"name": "legacy_db", "status": "success",
                                  "records_written": 3, "mode": mode,
                                  "committed": True, "table": "legacy",
                                  "type": "sqlite"}]}
    return fake_execute


def _multi_flow_success_execute(calls: list[dict]):
    """A realistic, flow-scoped fake of a Multi-Flow run (or one flow)."""
    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append({"flow": flow, "confirm_refresh": confirm_refresh,
                      "confirm_overwrite": confirm_overwrite})
        selected = [flow] if flow else ["flow_alpha", "flow_beta"]
        loaded = 0
        for name in selected:
            records = 3 if name == "flow_alpha" else 4
            loaded += records
            emit({"stage": "flow", "status": "running", "flow": name})
            emit({"stage": "validate", "status": "success", "flow": name})
            emit({"stage": "extract", "status": "success", "flow": name,
                  "source": "shared_src", "records": records})
            emit({"stage": "pipeline", "status": "success", "flow": name,
                  "records": records, "duration": 0.01})
            emit({"stage": "flow", "status": "success", "flow": name,
                  "duration": 0.01, "overall_status": "success"})
        # The final AGGREGATE event of a Multi-Flow run (no flow key):
        emit({"stage": "pipeline", "status": "success", "duration": 0.02,
              "flows": [{"flow": name, "state": "success",
                         "loaded": 3 if name == "flow_alpha" else 4,
                         "duration": 0.01, "error": None}
                        for name in selected]})
        return {"multi_flow": True, "overall_status": "success",
                "loaded": loaded, "duration": 0.02,
                "flows": [{"flow": name, "state": "success",
                           "loaded": 3 if name == "flow_alpha" else 4,
                           "duration": 0.01, "error": None}
                          for name in selected],
                "flows_total": len(selected),
                "flows_succeeded": len(selected), "flows_failed": 0}
    return fake_execute


# --------------------------------------------------------------------------- #
# Safety: nothing executes during page rendering
# --------------------------------------------------------------------------- #


def test_no_execution_during_page_rendering(monkeypatch, tmp_path):
    """Rendering the page (legacy AND multi-flow) never starts a run: the
    execution layer is touched only by the explicit Run action."""
    calls: list[dict] = []

    def counting_execute(*args, **kwargs):
        calls.append({"args": args, "kwargs": kwargs})
        raise AssertionError("execution must never start during rendering")

    monkeypatch.setattr(app, "execute_pipeline", counting_execute)

    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    assert not at.exception
    assert calls == []
    body = " ".join(_flatten(at.main))
    assert "Run ETL Pipeline" in body
    assert "No execution yet" in body

    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    assert not at.exception
    assert calls == []
    body = " ".join(_flatten(at.main))
    assert "Run all flows" in body
    assert calls == []


# --------------------------------------------------------------------------- #
# Legacy single-pipeline experience
# --------------------------------------------------------------------------- #


def test_legacy_page_shows_summary_and_honest_empty_history(
        monkeypatch, tmp_path):
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    assert not at.exception
    body = " ".join(_flatten(at.main))
    # Execution summary BEFORE anything starts:
    assert "EXECUTION SUMMARY" in body
    assert "1. Validate" in body and "4. Load" in body
    assert "only_src" in body and "legacy_db" in body
    assert "Append - add records, never delete" in body
    # Honest activity empty state: history is not persisted AND no runs yet.
    assert "does not persist run history" in body
    assert "No runs recorded in this session yet" in body


def test_single_pipeline_run_starts_only_on_explicit_action(
        monkeypatch, tmp_path):
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    assert calls == []                     # render did NOT execute

    button = [b for b in at.button if b.label == "Run ETL Pipeline"][0]
    assert not button.disabled
    button.click().run()
    assert not at.exception
    # Exactly ONE run, through the ONE orchestrator, with the append mode.
    assert len(calls) == 1
    assert calls[0]["load_mode"] == "append"
    assert calls[0]["confirm_refresh"] is False
    assert calls[0]["confirm_overwrite"] is False
    body = " ".join(_flatten(at.main))
    assert "Pipeline completed successfully" in body
    assert "Extracted 3 record(s) from only_src (csv)." in body


def test_single_pipeline_results_and_activity_entry(monkeypatch, tmp_path):
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()

    body = " ".join(_flatten(at.main))
    # Real extraction / loading results, straight from the event stream:
    assert "Extracted 3 record(s) from only_src (csv)." in body
    # The run was recorded ONCE in the session activity - with real values.
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1
    entry = entries[0]
    assert entry["label"] == "Single-pipeline run"
    assert entry["run_state"] == "success"
    assert entry["loaded"] == 3
    assert entry["config"] == "config.yaml" or entry["config"].endswith(
        "config.yaml")
    assert entry["duration"] == 0.05
    destinations = entry["destinations"]
    assert destinations and destinations[0]["status"] == "success"
    assert destinations[0]["records"] == 3
    # Re-rendering the page does not duplicate the entry.
    at.run()
    assert len(at.session_state["ra_activity"]["entries"]) == 1
    # The not-persisted explanation stays visible even WITH entries.
    assert "does not persist run history" in " ".join(_flatten(at.main))


def test_destructive_legacy_run_requires_confirmation(monkeypatch, tmp_path):
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "refresh"))
    at = _runs_page(monkeypatch, _legacy_config(tmp_path, mode="refresh"))
    body = " ".join(_flatten(at.main))
    assert "REFRESH mode" in body or "Refresh - replace the table content" \
        in body
    button = [b for b in at.button if b.label == "Run ETL Pipeline"][0]
    assert button.disabled               # unconfirmed destructive load:
    assert calls == []                   # nothing ran without confirmation

    checkbox = [c for c in at.checkbox if c.key == "refresh_confirmed"][0]
    checkbox.set_value(True).run()
    button = [b for b in at.button if b.label == "Run ETL Pipeline"][0]
    assert not button.disabled
    button.click().run()
    assert not at.exception
    assert len(calls) == 1
    assert calls[0]["load_mode"] == "refresh"
    assert calls[0]["confirm_refresh"] is True


# --------------------------------------------------------------------------- #
# Multi-Flow experience
# --------------------------------------------------------------------------- #


def test_multi_flow_page_lists_flows_and_execution_order(
        monkeypatch, tmp_path):
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "flow_alpha" in body and "flow_beta" in body
    assert "SEQUENTIALLY" in body
    assert "2" in body                     # flow count in summary and metrics
    assert "alpha_db" in body and "beta_db" in body
    assert "No execution yet" in body
    assert "does not persist run history" in body


def test_multi_flow_run_all_and_single_flow(monkeypatch, tmp_path):
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _multi_flow_success_execute(calls))
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))

    run_all = [b for b in at.button if b.label == "Run all flows"][0]
    assert not run_all.disabled            # append/append: nothing destructive
    run_all.click().run()
    assert not at.exception
    assert calls and calls[-1]["flow"] is None
    body = " ".join(_flatten(at.main))
    # The real aggregate event of the engine's orchestrator:
    assert "Pipeline finished successfully in 0.020 s." in body
    assert "etl-chip success" in body      # per-flow cards turn success
    assert at.session_state["multi_flow_state"]["run_state"] == "success"
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1
    assert entries[0]["label"] == "All flows (2)"
    assert [flow["flow"] for flow in entries[0]["flows"]] == \
        ["flow_alpha", "flow_beta"]
    assert entries[0]["flows"][1]["loaded"] == 4

    # A SECOND, different session: run exactly ONE selected flow.
    for key in list(st.session_state.keys()):
        del st.session_state[key]
    calls.clear()
    monkeypatch.setattr(app, "execute_pipeline",
                        _multi_flow_success_execute(calls))
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    selector = [box for box in at.selectbox
                if box.key == "mf_run_flow_selection"][0]
    selector.set_value("flow_beta").run()
    button = [b for b in at.button if b.label == "Run flow 'flow_beta'"][0]
    button.click().run()
    assert not at.exception
    assert calls and calls[-1]["flow"] == "flow_beta"
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1
    assert entries[0]["label"] == "Flow 'flow_beta'"
    assert entries[0]["loaded"] == 4


def test_multi_flow_destructive_confirmation_is_scoped(
        monkeypatch, tmp_path):
    """flow_beta runs in refresh mode: Run all needs ITS confirmation;
    running flow_alpha alone never asks for (or waits on) flow_beta's."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _multi_flow_success_execute(calls))
    at = _runs_page(monkeypatch,
                    _two_flows_config(tmp_path, beta_mode="refresh"))
    body = " ".join(_flatten(at.main))
    assert "destructive loading mode" in body.lower()
    run_all = [b for b in at.button if b.label == "Run all flows"][0]
    assert run_all.disabled                # unconfirmed destructive flow
    assert calls == []                     # nothing ran without confirmation
    run_one = [b for b in at.button
               if b.label == "Run flow 'flow_alpha'"][0]
    assert not run_one.disabled            # the OTHER flow is not destructive

    checkbox = [c for c in at.checkbox
                if c.key == "mf_refresh_confirmed_all_flow_beta_beta_db"][0]
    checkbox.set_value(True).run()
    run_all = [b for b in at.button if b.label == "Run all flows"][0]
    assert not run_all.disabled
    run_all.click().run()
    assert not at.exception
    assert calls and calls[-1]["flow"] is None
    assert calls[-1]["confirm_refresh"] is True


# --------------------------------------------------------------------------- #
# Outcome display and sanitized errors
# --------------------------------------------------------------------------- #


def test_partial_failure_is_displayed_truthfully(monkeypatch, tmp_path):
    calls: list[dict] = []

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append({})
        emit({"stage": "validate", "status": "success"})
        emit({"stage": "extract", "status": "success", "source": "only_src",
              "source_type": "csv", "records": 3})
        emit({"stage": "load", "status": "failed", "destination": "legacy_db",
              "destination_type": "sqlite", "table": "legacy",
              "mode": "append",
              "error": "disk I/O error", "rolled_back": True})
        emit({"stage": "pipeline", "status": "failed",
              "overall_status": "failed", "duration": 0.02,
              "destinations": [{"name": "legacy_db", "status": "failed",
                                "rolled_back": True,
                                "error": "disk I/O error"}]})
        return {"overall_status": "failed", "duration": 0.02,
                "extracted": 3, "transformed": 3, "load_mode": "append",
                "table": "legacy",
                "source_details": [{"name": "only_src", "type": "csv",
                                    "records": 3}],
                "destinations": [{"name": "legacy_db", "status": "failed",
                                  "rolled_back": True,
                                  "error": "disk I/O error", "mode": "append",
                                  "table": "legacy", "type": "sqlite"}]}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "FAILED" in body
    assert "rolled back" in body.lower()
    entries = at.session_state["ra_activity"]["entries"]
    assert entries and entries[0]["run_state"] == "failed"
    assert entries[0]["destinations"][0]["rolled_back"] is True
    assert "disk I/O error" in body


def test_partial_failure_across_destinations(monkeypatch, tmp_path):
    """A partial_failure summary is never shown as success."""
    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        emit({"stage": "validate", "status": "success"})
        emit({"stage": "load", "status": "success", "destination": "ok_db",
              "destination_type": "sqlite", "records": 3, "committed": True})
        emit({"stage": "load", "status": "failed", "destination": "bad_db",
              "destination_type": "sqlite", "error": "locked",
              "rolled_back": True})
        emit({"stage": "pipeline", "status": "partial_failure",
              "overall_status": "partial_failure", "duration": 0.02,
              "destinations": [
                  {"name": "ok_db", "status": "success", "committed": True},
                  {"name": "bad_db", "status": "failed",
                   "rolled_back": True, "error": "locked"}]})
        return {"overall_status": "partial_failure", "duration": 0.02,
                "destinations_succeeded": 1, "destinations_total": 2,
                "extracted": 3, "transformed": 3, "load_mode": "append",
                "destinations": [
                    {"name": "ok_db", "status": "success",
                     "committed": True, "mode": "append",
                     "table": "legacy", "type": "sqlite",
                     "records_written": 3},
                    {"name": "bad_db", "status": "failed",
                     "rolled_back": True, "error": "locked",
                     "mode": "append", "table": "legacy",
                     "type": "sqlite"}]}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "PARTIAL FAILURE" in body
    entry = at.session_state["ra_activity"]["entries"][0]
    assert entry["run_state"] == "partial_failure"


def test_errors_are_sanitized_before_display(monkeypatch, tmp_path):
    """A failing run shows a sanitized error: no DSN, no password."""
    def failing_execute(emit, load_mode=None, confirm_refresh=False,
                        confirm_overwrite=False, flow=None):
        raise etl.ETLError(
            "Connection refused: mysql://etl_user:sup3rs3cret@"
            "db.internal.example:3306/warehouse")

    monkeypatch.setattr(app, "execute_pipeline", failing_execute)
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "sup3rs3cret" not in body
    assert "Pipeline failed" in body
    entry = at.session_state["ra_activity"]["entries"][0]
    assert entry["run_state"] == "failed"
    assert "sup3rs3cret" not in str(entry["error"])


def test_broken_config_shows_error_and_never_executes(
        monkeypatch, tmp_path):
    calls: list[dict] = []

    def counting_execute(*args, **kwargs):
        calls.append({})
        raise AssertionError("a broken configuration must never execute")

    monkeypatch.setattr(app, "execute_pipeline", counting_execute)
    broken = tmp_path / "broken.yaml"
    broken.write_text("pipeline: {name: broken\n  sources: [",
                      encoding="utf-8")
    at = _runs_page(monkeypatch, broken)
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "could not be read" in body
    assert calls == []
    # The activity section still renders (honest, empty).
    assert "does not persist run history" in body


# --------------------------------------------------------------------------- #
# Activity: recording semantics and project-switch isolation
# --------------------------------------------------------------------------- #


def test_activity_recording_is_once_bounded_and_value_only():
    """Unit level: a terminal run is recorded exactly once, the list stays
    bounded, and the entry owns plain values (no live-state references)."""
    state = ui_state.get_state()
    state.update({"run_state": "success", "overall_status": "success",
                  "duration": 1.5, "error": None, "failed_stage": None,
                  "rolled_back": None,
                  "destinations": {"legacy_db": {"status": "success",
                                                 "records": 3}},
                  "load": {"records": 3}})
    ui_state.get_activity_state()["entries"] = [
        {"label": f"old {index}"} for index in range(25)]

    app.record_finished_runs()
    entries = ui_state.get_activity_state()["entries"]
    assert len(entries) == app.MAX_ACTIVITY_ENTRIES    # bounded, newest first
    assert entries[0]["label"] == "Single-pipeline run"
    assert entries[0]["loaded"] == 3
    # Recorded exactly once: a second pass adds nothing.
    app.record_finished_runs()
    assert len(ui_state.get_activity_state()["entries"]) == \
        app.MAX_ACTIVITY_ENTRIES
    # Plain values only - mutating the live state must not change history.
    state["destinations"]["legacy_db"]["records"] = 999
    assert entries[0]["destinations"][0]["records"] == 3


def test_activity_and_run_state_are_isolated_across_project_switches(
        monkeypatch, tmp_path):
    """A project switch drops the previous project's run state AND its
    activity: project B never sees project A's execution results - even
    with the same flow/pipeline names."""
    config_a = _legacy_config(tmp_path / "a")
    config_b = _legacy_config(tmp_path / "b")
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))

    def page_under_test():
        import streamlit as st  # noqa: F401
        import app  # noqa: F401
        # AppTest re-executes this source in a fresh module: the switch
        # target travels through the session (which PERSISTS across runs).
        switch_target = st.session_state.get("ra_switch_to")
        if switch_target:
            app.set_active_config_path(switch_target)
        app.render_runs_activity_page()

    monkeypatch.setattr(app, "CONFIG_PATH", config_a)
    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert len(at.session_state["ra_activity"]["entries"]) == 1
    assert "legacy_pipe" in " ".join(_flatten(at.main))

    # Switch the active project to B inside the SAME session.
    at.session_state["ra_switch_to"] = str(config_b)
    at.run()
    assert not at.exception
    body = " ".join(_flatten(at.main))
    assert "does not persist run history" in body
    assert "No runs recorded in this session yet" in body
    assert at.session_state["ra_activity"]["entries"] == []
    assert at.session_state["pipeline_state"]["run_state"] == "idle"
    assert at.session_state["multi_flow_state"]["run_state"] == "idle"
    # Project A's loaded counts are gone from the page.
    assert "Single-pipeline run" not in body


def test_same_named_flows_in_two_projects_do_not_share_activity(
        monkeypatch, tmp_path):
    """Two projects with IDENTICAL pipeline/flow names: the activity of
    project A never appears after switching to project B."""
    config_a = _two_flows_config(tmp_path / "same_a")
    config_b = _two_flows_config(tmp_path / "same_b")
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _multi_flow_success_execute(calls))

    def page_under_test():
        import streamlit as st  # noqa: F401
        import app  # noqa: F401
        switch_target = st.session_state.get("ra_switch_to")
        if switch_target:
            app.set_active_config_path(switch_target)
        app.render_runs_activity_page()

    monkeypatch.setattr(app, "CONFIG_PATH", config_a)
    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    assert len(at.session_state["ra_activity"]["entries"]) == 1

    at.session_state["ra_switch_to"] = str(config_b)
    at.run()
    assert not at.exception
    assert at.session_state["ra_activity"]["entries"] == []
    assert at.session_state["multi_flow_state"]["run_state"] == "idle"
    assert "All flows (2)" not in " ".join(_flatten(at.main))


# --------------------------------------------------------------------------- #
# Follow-up C1/C2: recording at the shared completion path, real timestamps
# --------------------------------------------------------------------------- #


def _overview_page(monkeypatch, config_path: Path) -> AppTest:
    monkeypatch.setattr(app, "CONFIG_PATH", config_path)

    def page_under_test():
        import app  # noqa: F401
        app.render_overview_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    return at


def test_overview_legacy_run_is_recorded_in_activity_immediately(
        monkeypatch, tmp_path):
    """A legacy run started on the Pipeline Overview is recorded in the
    session activity IMMEDIATELY when it completes - without visiting the
    Runs & Activity page (recording lives at the shared completion path)."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))
    at = _overview_page(monkeypatch, _legacy_config(tmp_path))
    assert calls == []                     # render did NOT execute
    assert "ra_activity" not in at.session_state or \
        at.session_state["ra_activity"]["entries"] == []

    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert not at.exception
    assert len(calls) == 1
    # Recorded in the SAME script run - no Runs & Activity visit needed:
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1
    entry = entries[0]
    assert entry["label"] == "Single-pipeline run"
    assert entry["run_state"] == "success"
    assert entry["loaded"] == 3
    assert entry["destinations"][0]["status"] == "success"


def test_overview_multi_flow_run_is_recorded_in_activity_immediately(
        monkeypatch, tmp_path):
    """A multi-flow run started on the Pipeline Overview is recorded
    immediately too - with the same once-only guarantee."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _multi_flow_success_execute(calls))
    at = _overview_page(monkeypatch, _two_flows_config(tmp_path))
    assert "ra_activity" not in at.session_state or \
        at.session_state["ra_activity"]["entries"] == []

    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    assert not at.exception
    assert len(calls) == 1
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1
    assert entries[0]["label"] == "All flows (2)"
    assert [flow["flow"] for flow in entries[0]["flows"]] == \
        ["flow_alpha", "flow_beta"]
    # Re-rendering the Overview never duplicates the entry (guard flag):
    at.run()
    assert not at.exception
    assert len(at.session_state["ra_activity"]["entries"]) == 1


def test_runs_activity_runs_are_recorded_exactly_once(monkeypatch, tmp_path):
    """Both recording paths (shared completion hook AND the render-time
    safety net) together still record a run exactly once."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert not at.exception
    assert len(at.session_state["ra_activity"]["entries"]) == 1

    # The render-time safety net (and any later call) adds NOTHING:
    app.record_finished_runs()
    assert len(at.session_state["ra_activity"]["entries"]) == 1
    at.run()
    assert len(at.session_state["ra_activity"]["entries"]) == 1


def test_subsequent_run_does_not_erase_earlier_activity(monkeypatch, tmp_path):
    """A second run ADDS its entry; the earlier entry stays intact."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    run_button = [b for b in at.button if b.label == "Run ETL Pipeline"][0]

    run_button.click().run()
    assert not at.exception
    run_button.click().run()
    assert not at.exception
    assert len(calls) == 2

    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 2               # newest first, nothing erased
    assert entries[0]["label"] == "Single-pipeline run"
    assert entries[1]["label"] == "Single-pipeline run"
    assert entries[1]["loaded"] == 3 and entries[0]["loaded"] == 3
    first = datetime.strptime(entries[1]["finished_at"], "%Y-%m-%d %H:%M:%S")
    second = datetime.strptime(entries[0]["finished_at"], "%Y-%m-%d %H:%M:%S")
    assert first <= second                 # real chronological order
    # And the page still shows BOTH entries.
    body = " ".join(_flatten(at.main))
    assert body.count("Single-pipeline run") >= 2


def test_project_switch_clears_activity_recorded_from_overview(
        monkeypatch, tmp_path):
    """Activity recorded by an OVERVIEW run is dropped by a project switch
    too: the next project never sees the previous project's results."""
    config_a = _legacy_config(tmp_path / "ov_a")
    config_b = _legacy_config(tmp_path / "ov_b")
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))

    def page_under_test():
        import streamlit as st  # noqa: F401
        import app  # noqa: F401
        switch_target = st.session_state.get("ra_switch_to")
        if switch_target:
            app.set_active_config_path(switch_target)
        app.render_overview_page()

    monkeypatch.setattr(app, "CONFIG_PATH", config_a)
    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert len(at.session_state["ra_activity"]["entries"]) == 1

    at.session_state["ra_switch_to"] = str(config_b)
    at.run()
    assert not at.exception
    # The project switch DROPS the activity key with the rest of the
    # project context (or recreates it empty): nothing carries over.
    assert "ra_activity" not in at.session_state or \
        at.session_state["ra_activity"]["entries"] == []
    assert at.session_state["pipeline_state"]["run_state"] == "idle"
    assert "Single-pipeline run" not in " ".join(_flatten(at.main))


def test_activity_entry_records_start_and_finish_timestamps(
        monkeypatch, tmp_path):
    """Entries carry the run's REAL start and finish wall-clock times:
    parseable, ordered, inside the actual test window - never fabricated."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _legacy_success_execute(calls, "append"))
    window_start = datetime.now() - timedelta(seconds=1)
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    window_end = datetime.now() + timedelta(seconds=1)
    assert not at.exception

    entry = at.session_state["ra_activity"]["entries"][0]
    assert entry["started_at"] and entry["finished_at"]
    started = datetime.strptime(entry["started_at"], "%Y-%m-%d %H:%M:%S")
    finished = datetime.strptime(entry["finished_at"], "%Y-%m-%d %H:%M:%S")
    assert window_start <= started <= finished <= window_end
    assert entry["recorded_at"]            # snapshot time still present

    # The page displays the real times (started ... finished ...):
    body = " ".join(_flatten(at.main))
    assert f"started {entry['started_at']}" in body
    assert f"finished {entry['finished_at']}" in body


def test_multi_flow_entries_carry_per_flow_timestamps(monkeypatch, tmp_path):
    """Per-flow activity lines carry each flow's actual start/finish
    observations (first event -> terminal flow event)."""
    calls: list[dict] = []
    monkeypatch.setattr(app, "execute_pipeline",
                        _multi_flow_success_execute(calls))
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    assert not at.exception

    entry = at.session_state["ra_activity"]["entries"][0]
    assert entry["started_at"] and entry["finished_at"]
    for flow in entry["flows"]:
        assert flow["started_at"] and flow["finished_at"]
        started = datetime.strptime(flow["started_at"], "%Y-%m-%d %H:%M:%S")
        finished = datetime.strptime(flow["finished_at"], "%Y-%m-%d %H:%M:%S")
        assert started <= finished
    body = " ".join(_flatten(at.main))
    assert f"{entry['flows'][0]['started_at']} to " \
           f"{entry['flows'][0]['finished_at']}" in body


# --------------------------------------------------------------------------- #
# Follow-up 2: timestamps wrap the ACTUAL execution call; engine flow
# timestamps are authoritative
# --------------------------------------------------------------------------- #


def test_timestamps_surround_the_actual_execution_call(monkeypatch, tmp_path):
    """The run-level started_at is already captured when execute_pipeline
    is ENTERED and finished_at is still unset at that moment: the capture
    wraps the actual execution call, not the progress rendering."""
    calls: list[dict] = []
    observed: dict = {}

    def legacy_fake(emit, load_mode=None, confirm_refresh=False,
                    confirm_overwrite=False, flow=None):
        snapshot = st.session_state["pipeline_state"]
        observed["legacy_at_call"] = {"started": snapshot.get("started_at"),
                                      "finished": snapshot.get("finished_at")}
        calls.append("legacy")
        return _legacy_success_execute(calls, "append")(emit, load_mode,
                                                        confirm_refresh,
                                                        confirm_overwrite,
                                                        flow)

    monkeypatch.setattr(app, "execute_pipeline", legacy_fake)
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    assert not at.exception
    at_call = observed["legacy_at_call"]
    assert at_call["started"]               # captured BEFORE the call
    assert at_call["finished"] is None      # NOT captured before the call
    state = at.session_state["pipeline_state"]
    assert state["finished_at"]             # captured AFTER the call
    assert datetime.strptime(state["started_at"], "%Y-%m-%d %H:%M:%S") \
        <= datetime.strptime(state["finished_at"], "%Y-%m-%d %H:%M:%S")

    # Same guarantee for the multi-flow run control.
    for key in list(st.session_state.keys()):
        del st.session_state[key]
    calls.clear()
    observed.clear()

    def flows_fake(emit, load_mode=None, confirm_refresh=False,
                   confirm_overwrite=False, flow=None):
        snapshot = st.session_state["multi_flow_state"]
        observed["flows_at_call"] = {"started": snapshot.get("started_at"),
                                     "finished": snapshot.get("finished_at")}
        calls.append("flows")
        return _multi_flow_success_execute(calls)(emit, load_mode,
                                                  confirm_refresh,
                                                  confirm_overwrite, flow)

    monkeypatch.setattr(app, "execute_pipeline", flows_fake)
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    assert not at.exception
    at_call = observed["flows_at_call"]
    assert at_call["started"] and at_call["finished"] is None
    state = at.session_state["multi_flow_state"]
    assert state["started_at"] and state["finished_at"]
    assert len(at.session_state["ra_activity"]["entries"]) == 1


def test_engine_flow_timestamps_are_preserved_exactly(monkeypatch, tmp_path):
    """Per-flow started_at/finished_at values reported by the engine in
    summary['flows'] are copied into the activity entry EXACTLY as
    returned (engine ISO format preserved verbatim, overriding any UI
    event observation)."""
    engine_started = {"flow_alpha": "2026-01-15T08:30:00",
                      "flow_beta": "2026-01-15T08:30:05"}
    engine_finished = {"flow_alpha": "2026-01-15T08:30:03",
                       "flow_beta": "2026-01-15T08:30:07"}
    calls: list[dict] = []

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append({})
        selected = [flow] if flow else ["flow_alpha", "flow_beta"]
        for name in selected:
            emit({"stage": "flow", "status": "running", "flow": name})
            emit({"stage": "flow", "status": "success", "flow": name,
                  "duration": 0.01, "overall_status": "success"})
        return {"multi_flow": True, "overall_status": "success",
                "loaded": 7, "duration": 0.02,
                "flows": [{"flow": name, "state": "success", "loaded": 3,
                           "duration": 0.01, "error": None,
                           "started_at": engine_started[name],
                           "finished_at": engine_finished[name]}
                          for name in selected],
                "flows_total": len(selected), "flows_succeeded":
                len(selected), "flows_failed": 0}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    assert not at.exception
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1                # recorded immediately, once
    flows = entries[0]["flows"]
    assert [flow["flow"] for flow in flows] == ["flow_alpha", "flow_beta"]
    for flow in flows:
        # EXACT engine values - unchanged, never re-derived:
        assert flow["started_at"] == engine_started[flow["flow"]]
        assert flow["finished_at"] == engine_finished[flow["flow"]]
    # The run-level timestamps remain UI wall-clock captures:
    entry = entries[0]
    assert datetime.strptime(entry["started_at"], "%Y-%m-%d %H:%M:%S") \
        <= datetime.strptime(entry["finished_at"], "%Y-%m-%d %H:%M:%S")


def test_early_failure_still_gets_valid_run_level_timestamps(
        monkeypatch, tmp_path):
    """A run that fails BEFORE any event still receives a valid, ordered
    run-level start/finish pair and is recorded immediately, exactly
    once."""
    calls: list[dict] = []

    def failing_execute(emit, load_mode=None, confirm_refresh=False,
                        confirm_overwrite=False, flow=None):
        calls.append({})
        raise etl.ETLError("Connection refused before any stage ran")

    monkeypatch.setattr(app, "execute_pipeline", failing_execute)
    window_start = datetime.now() - timedelta(seconds=1)
    at = _runs_page(monkeypatch, _legacy_config(tmp_path))
    [b for b in at.button if b.label == "Run ETL Pipeline"][0].click().run()
    window_end = datetime.now() + timedelta(seconds=1)
    assert not at.exception

    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1                # recorded immediately, once
    entry = entries[0]
    assert entry["run_state"] == "failed"
    assert entry["started_at"] and entry["finished_at"]
    started = datetime.strptime(entry["started_at"], "%Y-%m-%d %H:%M:%S")
    finished = datetime.strptime(entry["finished_at"], "%Y-%m-%d %H:%M:%S")
    assert window_start <= started <= finished <= window_end


# --------------------------------------------------------------------------- #
# Follow-up 3: the AGGREGATE run timestamps of a Multi-Flow run belong to
# the execution-call boundaries - captured exactly once, never per flow
# --------------------------------------------------------------------------- #


def test_aggregate_timestamps_belong_to_execution_call_boundaries(
        monkeypatch, tmp_path):
    """Two flows run sequentially inside ONE execute_pipeline call, and the
    aggregate run timestamps belong to THAT call's boundaries: started_at
    is the stamp captured immediately before the first (and only)
    execution call, finished_at is the stamp captured only when the final
    execution call has returned. Per-flow events observed during the run
    never overwrite either aggregate stamp, and the engine's per-flow
    timestamps from summary['flows'] are preserved exactly.

    A deterministic monotonic clock replaces ``_now_stamp`` so every stamp
    can be identified by its position in ``history`` - the test proves the
    capture counts, not just the final values."""
    from ui.services import execution as execution_service

    history: list[str] = []

    def fake_stamp() -> str:
        n = len(history) + 1
        stamp = f"2026-01-15 08:{30 + n // 60:02d}:{n % 60:02d}"
        history.append(stamp)
        return stamp

    monkeypatch.setattr(execution_service, "_now_stamp", fake_stamp)

    calls: list[str] = []
    probes: dict = {}

    def fake_execute(emit, load_mode=None, confirm_refresh=False,
                     confirm_overwrite=False, flow=None):
        calls.append("execute")
        mf = st.session_state["multi_flow_state"]
        # Entered RIGHT AFTER the aggregate started_at capture:
        probes["at_call"] = {"started": mf.get("started_at"),
                             "finished": mf.get("finished_at")}
        for name, records in (("flow_alpha", 3), ("flow_beta", 4)):
            emit({"stage": "flow", "status": "running", "flow": name})
            # A per-flow event was just observed: the AGGREGATE stamps
            # must stay untouched (no per-flow re-assignment).
            probes[f"{name}_started"] = {
                "started": mf.get("started_at"),
                "finished": mf.get("finished_at")}
            emit({"stage": "validate", "status": "success", "flow": name})
            emit({"stage": "extract", "status": "success", "flow": name,
                  "source": "shared_src", "records": records})
            emit({"stage": "pipeline", "status": "success", "flow": name,
                  "records": records, "duration": 0.01})
            emit({"stage": "flow", "status": "success", "flow": name,
                  "duration": 0.01, "overall_status": "success"})
            probes[f"{name}_finished"] = {
                "started": mf.get("started_at"),
                "finished": mf.get("finished_at")}
        probes["before_return"] = {"started": mf.get("started_at"),
                                   "finished": mf.get("finished_at")}
        return {"multi_flow": True, "overall_status": "success",
                "loaded": 7, "duration": 0.02,
                "flows": [
                    {"flow": "flow_alpha", "state": "success", "loaded": 3,
                     "duration": 0.01, "error": None,
                     "started_at": "2026-01-15T08:30:02",
                     "finished_at": "2026-01-15T08:30:03"},
                    {"flow": "flow_beta", "state": "success", "loaded": 4,
                     "duration": 0.01, "error": None,
                     "started_at": "2026-01-15T08:30:04",
                     "finished_at": "2026-01-15T08:30:05"},
                ],
                "flows_total": 2, "flows_succeeded": 2, "flows_failed": 0}

    monkeypatch.setattr(app, "execute_pipeline", fake_execute)
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    assert not at.exception
    assert calls == ["execute"]         # ONE execution call for two flows

    # The aggregate start was already captured at call entry - with the
    # stamp taken immediately before the first execution call - and the
    # aggregate finish was NOT captured before the call:
    assert probes["at_call"] == {"started": history[0], "finished": None}
    # Per-flow events NEVER touch the aggregate stamps: the start stays
    # the first-call stamp through every flow boundary, and the finish is
    # still unset even AFTER the final flow's terminal event - it belongs
    # to the moment the final execution call RETURNS, not to a flow:
    for key in ("flow_alpha_started", "flow_alpha_finished",
                "flow_beta_started", "flow_beta_finished", "before_return"):
        assert probes[key] == {"started": history[0], "finished": None}, key

    # Exactly six stamps for a two-flow run: 1 aggregate start + 2 per-flow
    # starts + 2 per-flow finishes + 1 aggregate finish (after the call).
    # A per-flow assignment of the AGGREGATE stamps would add more.
    assert len(history) == 6

    state = at.session_state["multi_flow_state"]
    assert state["started_at"] == history[0]
    assert state["finished_at"] == history[-1]

    # Full ordering: aggregate start <= first flow start <= first flow
    # finish <= second flow start <= second flow finish <= aggregate finish.
    def _parse(value: str) -> datetime:
        return datetime.fromisoformat(value)

    assert _parse(state["started_at"]) \
        <= _parse("2026-01-15T08:30:02") \
        <= _parse("2026-01-15T08:30:03") \
        <= _parse("2026-01-15T08:30:04") \
        <= _parse("2026-01-15T08:30:05") \
        <= _parse(state["finished_at"])

    # The individual flow timestamps are the ENGINE values, preserved
    # exactly as returned by summary['flows']:
    meta = state["flow_meta"]
    assert meta["flow_alpha"]["started_at"] == "2026-01-15T08:30:02"
    assert meta["flow_alpha"]["finished_at"] == "2026-01-15T08:30:03"
    assert meta["flow_beta"]["started_at"] == "2026-01-15T08:30:04"
    assert meta["flow_beta"]["finished_at"] == "2026-01-15T08:30:05"

    # The activity entry was recorded once, AFTER the aggregate timestamps
    # were finalized, and carries exactly those values:
    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1
    entry = entries[0]
    assert entry["started_at"] == history[0]
    assert entry["finished_at"] == history[-1]
    assert [flow["started_at"] for flow in entry["flows"]] \
        == ["2026-01-15T08:30:02", "2026-01-15T08:30:04"]
    assert [flow["finished_at"] for flow in entry["flows"]] \
        == ["2026-01-15T08:30:03", "2026-01-15T08:30:05"]


def test_early_failure_gets_aggregate_timestamps_and_no_invented_flow_times(
        monkeypatch, tmp_path):
    """When execute_pipeline fails before ANY flow executes, the run still
    gets valid aggregate start/finish timestamps (captured around the
    failing call), the flow entries that never started carry NO invented
    execution times, and the run is recorded immediately, exactly once."""
    calls: list[str] = []
    probes: dict = {}

    def failing_execute(emit, load_mode=None, confirm_refresh=False,
                        confirm_overwrite=False, flow=None):
        calls.append("execute")
        mf = st.session_state["multi_flow_state"]
        probes["at_call"] = {"started": mf.get("started_at"),
                             "finished": mf.get("finished_at")}
        raise etl.ETLError("Connection refused before any flow started")

    monkeypatch.setattr(app, "execute_pipeline", failing_execute)
    window_start = datetime.now() - timedelta(seconds=1)
    at = _runs_page(monkeypatch, _two_flows_config(tmp_path))
    [b for b in at.button if b.label == "Run all flows"][0].click().run()
    window_end = datetime.now() + timedelta(seconds=1)
    assert not at.exception
    assert calls == ["execute"]

    # The aggregate start was captured before the (failing) call; the
    # finish was not:
    assert probes["at_call"]["started"]
    assert probes["at_call"]["finished"] is None

    state = at.session_state["multi_flow_state"]
    assert state["run_state"] == "failed"
    assert state["started_at"] == probes["at_call"]["started"]
    assert state["finished_at"]
    started = datetime.strptime(state["started_at"], "%Y-%m-%d %H:%M:%S")
    finished = datetime.strptime(state["finished_at"], "%Y-%m-%d %H:%M:%S")
    assert window_start <= started <= finished <= window_end

    # Neither flow ever started: NO execution times are invented for them
    # (they stay pending, without started_at/finished_at/duration).
    for name in ("flow_alpha", "flow_beta"):
        info = state["flow_meta"][name]
        assert info["state"] == "pending"
        assert info["started_at"] is None
        assert info["finished_at"] is None
        assert info["duration"] is None

    entries = at.session_state["ra_activity"]["entries"]
    assert len(entries) == 1                # recorded immediately, exactly once
    entry = entries[0]
    assert entry["run_state"] == "failed"
    assert entry["started_at"] == state["started_at"]
    assert entry["finished_at"] == state["finished_at"]
    assert all(flow["started_at"] is None and flow["finished_at"] is None
               for flow in entry["flows"])
