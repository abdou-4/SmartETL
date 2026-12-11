"""Tests for the Phase 1.5 visual interface (app.py) and its glue code.

Like the Phase 1 tests, these need **no** MySQL or PostgreSQL server:

- the pure helpers of app.py (transform descriptions, error sanitizing,
  configuration flattening, flow strip rendering) are tested directly,
- the progress callback and the enriched summary of etl.run() are tested with
  a faked MySQL extraction and a faked load (the CSV extraction is real),
- app.py is only ever *imported*, never started: a dedicated test proves that
  importing the Streamlit page does not execute the pipeline.

It is a stand-in, not a replacement for a real database integration test.
"""

import importlib
import sys
from pathlib import Path

import pandas as pd
import pytest

# Make the project root (the folder containing etl.py and app.py) importable.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import etl  # noqa: E402
from connectors import mysql_source, postgres_target  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = PROJECT_ROOT / "config.yaml"


@pytest.fixture
def view() -> dict:
    """Display-ready view of the shipped config.yaml (no DSN inside)."""
    return app.describe_config(etl.load_config(CONFIG_PATH))


# --------------------------------------------------------------------------- #
# Transformation explanations (Section C of the interface)
# --------------------------------------------------------------------------- #


def test_transform_display_matches_the_shipped_config(view):
    displays = [app.transform_display(step) for step in view["transforms"]]

    assert [display["title"] for display in displays] == [
        "Select columns", "Rename", "Trim", "Lowercase", "Deduplicate",
    ]
    assert displays[0]["description"] == \
        "Keep only the columns required by the destination database."
    assert displays[0]["detail"] == "Columns kept: id, nom, email, ville"
    assert displays[1]["detail"] == "nom -> nom_complet"
    assert displays[2]["description"] == \
        "Remove unnecessary spaces at the beginning and end of text values."
    assert displays[3]["description"] == \
        "Convert email addresses to lowercase for consistent formatting."
    assert displays[4]["description"] == "Remove records with repeated identifiers."
    assert displays[4]["detail"] == "Identifier(s): id"


def test_unknown_transform_keeps_its_configured_name():
    display = app.transform_display({"step": "explode", "custom_option": 1})

    assert display["title"] == "explode"          # the configured name
    assert display["description"]                 # a generic description
    assert "explode" not in app.TRANSFORM_HELP    # and it is not a known step


def test_malformed_steps_do_not_crash():
    for step in (None, "rename", {}, {"columns": ["id"]}):
        display = app.transform_display(step)
        assert display["description"]
        assert display["title"]


def test_bonus_transformations_have_explanations():
    filter_display = app.transform_display(
        {"step": "filter", "column": "ville", "equals": "Paris"})
    assert filter_display["detail"] == "ville = Paris"

    in_display = app.transform_display(
        {"step": "filter", "column": "ville", "in": ["Paris", "Madrid"]})
    assert in_display["detail"] == "ville in [Paris, Madrid]"

    add_display = app.transform_display(
        {"step": "add_column", "name": "source", "value": "csv"})
    assert add_display["detail"] == "New column: source"


# --------------------------------------------------------------------------- #
# Security helpers
# --------------------------------------------------------------------------- #


def test_sanitize_error_masks_passwords():
    dirty = ("MySQL query failed for "
             "mysql+pymysql://etl_user:s3cret@localhost:3306/db and "
             "postgresql+psycopg2://admin:hunter2@localhost:5432/db")
    clean = app.sanitize_error(dirty)

    assert "s3cret" not in clean
    assert "hunter2" not in clean
    assert clean.count("***") == 2
    assert "etl_user" in clean and "admin" in clean  # users stay visible


def test_sanitize_error_keeps_urls_without_password():
    url = "postgresql+psycopg2://etl_user@localhost:5432/db"
    assert app.sanitize_error(f"cannot reach {url}") == f"cannot reach {url}"


def test_describe_config_never_exposes_dsn(view):
    """The display view may keep the raw '${VAR}' placeholders, but never an
    expanded DSN, a connection URL or any credential."""
    rendered = repr(view)

    assert "mysql+pymysql://" not in rendered
    assert "postgresql+psycopg2://" not in rendered
    assert "://" not in rendered
    assert "@" not in rendered            # no user:password@host anywhere
    assert view["sources"][0]["query"].startswith("SELECT")
    assert view["sources"][1]["file_name"] == "clients.csv"
    assert view["sources"][1]["separator"] == ";"
    assert view["target"]["type"] == "postgres"
    assert view["target"]["table"] == "dim_clients"
    assert view["target"]["mode"] == "append"


def test_describe_config_survives_empty_or_invalid_config():
    empty = app.describe_config({})

    assert empty["name"] == "(unnamed)"
    assert empty["sources"] == []
    assert empty["transforms"] == []
    assert empty["target"]["mode"] == "append"


# --------------------------------------------------------------------------- #
# Execution glue: etl.run progress callback and enriched summary
# --------------------------------------------------------------------------- #

PIPELINE_CONFIG = """
pipeline:
  name: "ui_pipeline"
  sources:
    - name: "mysql_source"
      type: "mysql"
      dsn: "${MYSQL_DSN}"
      query: "SELECT id, nom, email FROM clients"
    - name: "csv_source"
      type: "csv"
      path: "people.csv"
      separator: ";"
  transforms:
    - step: "trim"
      columns: ["nom"]
    - step: "lower"
      columns: ["email"]
  target:
    type: "postgres"
    dsn: "${POSTGRES_DSN}"
    table: "dim_people"
    mode: "append"
"""

PEOPLE_CSV = """id;nom;email
4; David Lee ;DAVID@EXAMPLE.COM
5;Emma Petit;emma@example.com
"""


def _mysql_rows() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 3],
        "nom": [" Alice Dupont ", " Bob Martin ", " Carlos Ruiz "],
        "email": ["ALICE@EXAMPLE.COM", "BOB@EXAMPLE.COM", "CARLOS@EXAMPLE.COM"],
    })


def _write_pipeline(tmp_path: Path) -> Path:
    (tmp_path / "people.csv").write_text(PEOPLE_CSV, encoding="utf-8")
    config_path = tmp_path / "config.yaml"
    config_path.write_text(PIPELINE_CONFIG, encoding="utf-8")
    return config_path


def test_run_reports_events_and_enriched_summary(tmp_path, monkeypatch):
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")
    monkeypatch.setattr(mysql_source, "extract_mysql",
                        lambda dsn, query: _mysql_rows())
    monkeypatch.setattr(postgres_target, "load_postgres",
                        lambda frame, dsn, table, column_mapping=None,
                               schema=None, create_schema=False: len(frame))

    events: list[dict] = []
    summary = etl.run(config_path, progress=events.append)

    assert [(event["stage"], event["status"]) for event in events] == [
        ("validate", "running"), ("validate", "success"),
        ("extract", "running"), ("extract", "success"),
        ("extract", "running"), ("extract", "success"),
        ("combine", "running"), ("combine", "success"),
        ("transform", "running"), ("transform", "success"),
        ("transform", "running"), ("transform", "success"),
        ("load", "running"), ("load", "success"),
        ("pipeline", "success"),
    ]

    extracted = [e for e in events
                 if e["stage"] == "extract" and e["status"] == "success"]
    assert [(e["source"], e["source_type"], e["records"])
            for e in extracted] == [("mysql_source", "mysql", 3),
                                    ("csv_source", "csv", 2)]
    combined = next(e for e in events
                    if e["stage"] == "combine" and e["status"] == "success")
    assert combined["records"] == 5
    steps = [e for e in events
             if e["stage"] == "transform" and e["status"] == "success"]
    assert [(e["name"], e["records"]) for e in steps] == [("trim", 5), ("lower", 5)]
    load = next(e for e in events
                if e["stage"] == "load" and e["status"] == "success")
    assert load["records"] == 5 and load["table"] == "dim_people"

    # The summary keeps every key the CLI already used ...
    assert summary["pipeline"] == "ui_pipeline"
    assert summary["sources"] == [("mysql_source", "mysql"), ("csv_source", "csv")]
    assert summary["extracted"] == 5
    assert summary["transformed"] == 5
    assert summary["loaded"] == 5
    assert summary["table"] == "dim_people"
    assert isinstance(summary["duration"], float)
    # ... and adds the per-source / per-step details for the interface.
    assert summary["source_details"] == [
        {"name": "mysql_source", "type": "mysql", "records": 3},
        {"name": "csv_source", "type": "csv", "records": 2},
    ]
    assert [(detail["name"], detail["records"])
            for detail in summary["transform_details"]] == [("trim", 5), ("lower", 5)]
    assert all(detail["status"] == "success"
               for detail in summary["transform_details"])


def test_failure_event_stops_later_stages(tmp_path, monkeypatch):
    config_path = _write_pipeline(tmp_path)
    monkeypatch.setenv("MYSQL_DSN", "mysql+pymysql://u:p@localhost/db")
    monkeypatch.setenv("POSTGRES_DSN", "postgresql+psycopg2://u:p@localhost/db")

    def broken_extract(dsn, query):
        raise etl.ExtractError("boom: MySQL unreachable")

    load_calls: list = []
    monkeypatch.setattr(mysql_source, "extract_mysql", broken_extract)
    monkeypatch.setattr(postgres_target, "load_postgres",
                        lambda *args, **kwargs: load_calls.append(args))

    events: list[dict] = []
    with pytest.raises(etl.ExtractError):
        etl.run(config_path, progress=events.append)

    failed = [event for event in events if event["status"] == "failed"]
    assert len(failed) == 1
    assert failed[0]["stage"] == "extract"
    assert failed[0]["source"] == "mysql_source"
    assert "boom" in failed[0]["error"]

    # validate had succeeded before the failure, and nothing later ran.
    assert ("validate", "success") in [(e["stage"], e["status"]) for e in events]
    assert not any(e["stage"] == "combine" and e["status"] == "success"
                   for e in events)
    assert not any(e["stage"] == "load" for e in events)
    assert load_calls == []


def test_apply_transforms_emits_per_step_events():
    frame = pd.DataFrame({"nom": [" a ", " b "]})
    events: list[dict] = []

    result = etl.apply_transforms(frame, [{"step": "trim", "columns": ["nom"]}],
                                  progress=events.append)

    assert [(event["status"], event.get("records")) for event in events] == [
        ("running", None), ("success", 2),
    ]
    assert len(result) == 2


def test_apply_transforms_reports_failed_step():
    events: list[dict] = []

    with pytest.raises(etl.TransformError, match="not found"):
        etl.apply_transforms(pd.DataFrame({"id": [1]}),
                             [{"step": "trim", "columns": ["nom"]}],
                             progress=events.append)

    assert [event["status"] for event in events] == ["running", "failed"]
    assert "not found" in events[-1]["error"]


def test_execute_pipeline_uses_etl_run_with_callback(monkeypatch):
    calls: dict = {}

    def fake_run(path, progress=None, load_mode=None, confirm_refresh=False,
                 confirm_overwrite=False, flow=None):
        calls["path"] = Path(path)
        calls["progress"] = progress
        calls["load_mode"] = load_mode
        calls["confirm_refresh"] = confirm_refresh
        calls["confirm_overwrite"] = confirm_overwrite
        return {"ok": True}

    def fake_setup():
        calls["logging"] = True

    monkeypatch.setattr(etl, "run", fake_run)
    monkeypatch.setattr(etl, "setup_logging", fake_setup)

    marker = lambda event: None  # noqa: E731  (identity marker object)
    assert app.execute_pipeline(marker) == {"ok": True}
    assert calls["path"] == PROJECT_ROOT / "config.yaml"
    assert calls["progress"] is marker
    assert calls["load_mode"] is None       # YAML mode decides by default
    assert calls["confirm_refresh"] is False
    assert calls["confirm_overwrite"] is False
    assert calls["logging"] is True  # runs land in logs/etl.log like CLI runs

    # An interface refresh run forwards the selected mode and its confirmation.
    assert app.execute_pipeline(marker, load_mode="refresh",
                                confirm_refresh=True) == {"ok": True}
    assert calls["load_mode"] == "refresh"
    assert calls["confirm_refresh"] is True


# --------------------------------------------------------------------------- #
# The Streamlit page is import-only
# --------------------------------------------------------------------------- #


def test_importing_app_does_not_execute_the_pipeline(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("etl.run must not be called when app.py is imported")

    monkeypatch.setattr(etl, "run", forbidden)
    importlib.reload(app)  # re-executes the module top level

    assert callable(app.main)
    assert app.CONFIG_PATH.name == "config.yaml"


# --------------------------------------------------------------------------- #
# UI state and rendering helpers
# --------------------------------------------------------------------------- #


def test_apply_event_tracks_stages():
    state = app.new_state()

    app.apply_event(state, {"stage": "validate", "status": "running"})
    assert state["run_state"] == "running"
    app.apply_event(state, {"stage": "validate", "status": "success"})

    app.apply_event(state, {"stage": "extract", "source": "s1",
                            "source_type": "csv", "status": "success",
                            "records": 3})
    assert state["sources"]["s1"] == {"status": "success", "records": 3}

    app.apply_event(state, {"stage": "transform", "index": 1, "name": "trim",
                            "status": "success", "records": 3})
    assert state["steps"][1] == {"status": "success", "records": 3, "name": "trim"}

    app.apply_event(state, {"stage": "load", "status": "success",
                            "records": 3, "table": "dim", "mode": "append"})
    # Phase 3.4: the load entry also carries the (still empty) batch and
    # upsert counters - values the pipeline has not reported stay None.
    assert state["load"]["status"] == "success"
    assert state["load"]["records"] == 3
    assert state["load"]["mode"] == "append"
    assert state["load"]["refresh"] is None
    assert state["load"]["batch"] is None
    assert state["load"]["batches"] is None
    assert state["load"]["inserted"] is None

    app.apply_event(state, {"stage": "pipeline", "status": "success",
                            "records": 3, "duration": 0.359})
    assert state["duration"] == 0.359


def test_apply_event_failure_records_the_stage():
    state = app.new_state()

    app.apply_event(state, {"stage": "load", "status": "running",
                            "table": "dim_people"})
    app.apply_event(state, {"stage": "load", "status": "failed", "error": "x",
                            "table": "dim_people"})

    assert state["run_state"] == "failed"
    assert state["failed_stage"] == "Loading into PostgreSQL table 'dim_people'"
    assert state["load"]["status"] == "failed"


def test_event_line_renders_every_event_kind():
    events = [
        {"stage": "validate", "status": "running"},
        {"stage": "validate", "status": "success"},
        {"stage": "extract", "source": "s", "source_type": "csv",
         "status": "success", "records": 2},
        {"stage": "combine", "status": "success", "records": 5},
        {"stage": "transform", "index": 1, "name": "trim",
         "status": "success", "records": 5},
        {"stage": "load", "table": "dim", "status": "running"},
        {"stage": "pipeline", "status": "success", "records": 5,
         "duration": 0.359},
    ]
    lines = [app.event_line(event) for event in events]

    assert all(line.startswith("<span") for line in lines)
    assert "0.359 s" in lines[-1]


def test_flow_strip_reflects_the_pipeline_state(view):
    state = app.new_state()

    html = app.render_flow_strip(state, view)
    assert "MySQL" in html and "POSTGRESQL OUTPUT" in html
    assert html.count("etl-node pending") >= 6  # muted before the first run

    # A successful run turns every node green with real record counts.
    # Mark every source in the actual configuration successful. This keeps
    # the extraction aggregate honest when owners add sources such as MongoDB.
    source_record_counts = {"clients_mysql": 3, "clients_csv": 2}
    for source in view["sources"]:
        state["sources"][source["name"]] = {
            "status": "success",
            "records": source_record_counts.get(source["name"], 1),
        }
    state["combine"] = "success"
    state["combine_records"] = 5
    for index, name in enumerate(
            ["select_columns", "rename", "trim", "lower", "deduplicate"], 1):
        state["steps"][index] = {"status": "success", "records": 5, "name": name}
    state["load"] = {"status": "success", "records": 5}
    state["summary"] = {"transformed": 5}

    html = app.render_flow_strip(state, view)
    # Each configured source contributes one node, followed by the five
    # pipeline nodes: extraction, combination, transformations, loading, output.
    assert html.count("etl-node success") == len(view["sources"]) + 5
    assert "3 records" in html and "5 records" in html


def test_status_chip_labels():
    assert "waiting" in app.status_chip("pending")
    assert "running" in app.status_chip("running")
    assert "success" in app.status_chip("success")
    assert "failed" in app.status_chip("failed")


def test_flow_strip_uses_progress_counts_before_final_summary(view):
    """The final transform callback arrives before etl.run() returns summary."""
    state = app.new_state()
    state["sources"]["clients_mysql"] = {"status": "success", "records": 3}
    state["sources"]["clients_csv"] = {"status": "success", "records": 2}
    state["combine"] = "success"
    state["combine_records"] = 5
    for index, name in enumerate(
            ["select_columns", "rename", "trim", "lower", "deduplicate"], 1):
        state["steps"][index] = {"status": "success", "records": 5, "name": name}

    # etl.run() has not returned at this point, so summary is still None.
    assert state["summary"] is None
    html = app.render_flow_strip(state, view)
    assert "TRANSFORM" in html
    assert "5 records" in html
