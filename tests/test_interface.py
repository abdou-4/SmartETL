"""Phase 1.6 tests: the Streamlit interface itself.

Two kinds of checks:

1. String-level tests - no emoji anywhere in the visible interface, and every
   status is rendered as plain text.
2. AppTest interaction tests - the real app.py is executed headlessly:
   the two navigation pages render, and Refresh strictly requires an explicit
   confirmation before the pipeline can run.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import etl  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = PROJECT_ROOT / "config.yaml"


@pytest.fixture
def view() -> dict:
    """Display-ready view of the shipped config.yaml (no DSN inside)."""
    return app.describe_config(etl.load_config(CONFIG_PATH))


# --------------------------------------------------------------------------- #
# No emojis, text-only status labels
# --------------------------------------------------------------------------- #


def _visible_strings(view: dict) -> list[str]:
    """Every string the interface can show (constants + rendered output)."""
    strings: list[str] = []
    for meta in app.TRANSFORM_HELP.values():
        strings.append(meta["title"])
        strings.extend(value for key, value in meta.items()
                       if key.startswith("description"))
    strings.append(app.UNKNOWN_TRANSFORM["description"])
    strings.extend(app.CHIP_LABELS.values())
    strings.extend(app.LOAD_MODE_LABELS.values())
    strings.extend(app.SOURCE_EXPLANATIONS.values())
    strings.extend(app.STATUS_WORDS.values())

    for status in ("pending", "running", "success", "failed"):
        strings.append(app.status_chip(status))
        strings.append(app.event_line({"stage": "load", "status": status,
                                       "table": "dim_clients",
                                       "mode": "refresh", "records": 5,
                                       "deleted": 5, "inserted": 5,
                                       "committed": True}))
    for event in (
        {"stage": "validate", "status": "running"},
        {"stage": "validate", "status": "failed", "error": "x"},
        {"stage": "extract", "source": "s", "source_type": "mysql",
         "status": "success", "records": 3},
        {"stage": "combine", "status": "success", "records": 5},
        {"stage": "transform", "index": 1, "name": "trim",
         "status": "success", "records": 5},
        {"stage": "load", "status": "failed", "table": "t", "mode": "refresh",
         "rolled_back": True, "error": "x"},
        {"stage": "pipeline", "status": "success", "records": 5,
         "duration": 0.359},
    ):
        strings.append(app.event_line(event))
        strings.append(app.describe_event(event))

    state = app.new_state()
    strings.append(app.render_flow_strip(state, view))
    for step in view["transforms"]:
        display = app.transform_display(step)
        strings.extend(display.values())
    strings.append(app.CSS)
    strings.extend([
        "DATA SOURCES", "FINAL OUTPUT", "TRANSFORMATIONS", "PIPELINE OVERVIEW",
        "EXECUTION MODE", "POSTGRESQL OUTPUT", "EXTRACTION", "COMBINATION",
        "LOADING",
    ])
    return strings


def test_no_emoji_in_any_interface_string(view):
    strings = _visible_strings(view)
    assert len(strings) > 40  # the collection itself must be substantial
    offenders = [(s, app.EMOJI_PATTERN.search(str(s)).group())
                 for s in strings if app.contains_emoji(s)]
    assert offenders == [], f"emojis found in the interface: {offenders}"


def test_transform_labels_are_text_only(view):
    for step in view["transforms"]:
        display = app.transform_display(step)
        assert not app.contains_emoji(display["title"])
        assert not app.contains_emoji(display["description"])


def test_flow_strip_uses_text_nodes(view):
    html = app.render_flow_strip(app.new_state(), view)
    for label in ("MySQL", "CSV", "EXTRACTION", "COMBINATION",
                  "TRANSFORMATIONS", "LOADING", "POSTGRESQL OUTPUT"):
        assert label in html
    assert not app.contains_emoji(html)


# --------------------------------------------------------------------------- #
# The real application, executed headlessly (Streamlit AppTest)
# --------------------------------------------------------------------------- #


@pytest.fixture
def at() -> AppTest:
    instance = AppTest.from_file(str(PROJECT_ROOT / "app.py"),
                                 default_timeout=60)
    instance.run()
    yield instance


def test_overview_page_renders_prominent_sections(at):
    assert not at.exception

    body = " ".join(_flatten(at.main))
    # Phase 3.5: the page is a header + flow + run panel + detail tabs
    # (Result / Sources / Transformations / Output).
    for expected in ("SmartETL", "Execution mode",
                     "Run ETL Pipeline", "MySQL", "CSV", "PostgreSQL",
                     "dim_clients", "Select columns", "No execution yet"):
        assert expected in body, f"missing on the page: {expected}"


def test_navigation_offers_the_pages(monkeypatch):
    """The sidebar navigation exposes the required pages, grouped in the
    Phase 4 Stage 1 information-architecture sections.

    Phase 1.6 added Data Sources; Phase 2 adds the Data Quality page;
    Phase 3.3 adds the Pipeline Configuration page; Phase 4.0 adds the
    AI Settings page (the one place to manage the AI system); Phase 4.1
    adds the AI Schema Mapping page (the mapping assistant workflow);
    Phase 4.2 adds the AI Transformation Assistant page; Phase 4 Stage 2
    adds the Project Settings page (the explicit, safe selection of the
    active configuration). The Phase 2 architecture refactor removed the
    dedicated University DW page: the University Data Warehouse stays
    available as a normal multi-flow example project opened through
    Project Settings and inspected through these same generic pages.

    Stage 1 grouped the existing pages into sections; Stage 2 adds the
    "Project" section with the Project Settings page. Stage 3 replaces
    Data Sources with the Connections page; Stage 4 replaces the Pipeline
    Configuration entry with the generic, metadata-driven Flow Editor.
    Stage 5 adds the Runs & Activity page (Overview section): the
    dedicated execution and current-session activity page - no
    placeholder, the real established run controls and the honest
    no-persistent-history activity view.
    """
    import streamlit as st

    created = []
    real_page = st.Page

    def fake_page(function, *, title=None, icon=None, **kwargs):
        created.append({"title": title, "function": function})
        return real_page(function, title=title, icon=icon, **kwargs)

    monkeypatch.setattr(app.st, "Page", fake_page)
    sections = app.build_pages()

    assert list(sections) == ["Overview", "Pipelines", "Connections",
                              "AI", "AI Assistance", "Project"]
    assert len(created) == 9
    assert [entry["title"] for entry in created] == \
        ["Pipeline Overview", "Runs & Activity", "Flow Editor",
         "Data Quality", "Connections", "AI Settings",
         "AI Schema Mapping", "AI Transformation Assistant",
         "Project Settings"]
    assert "University DW" not in [entry["title"] for entry in created]
    by_title = {entry["title"]: entry["function"] for entry in created}
    assert by_title["Pipeline Overview"] is app.render_overview_page
    assert by_title["Runs & Activity"] is app.render_runs_activity_page
    assert by_title["Flow Editor"] is app.render_flow_editor_page
    assert by_title["Data Quality"] is app.render_data_quality_page
    assert by_title["Connections"] is app.render_connections_page
    assert by_title["AI Settings"] is app.render_ai_settings_page
    assert by_title["AI Schema Mapping"] is app.render_ai_schema_mapping_page
    assert by_title["AI Transformation Assistant"] is \
        app.render_ai_transformation_page
    assert by_title["Project Settings"] is app.render_project_settings_page
    # The AI-assisted workflows are grouped in their OWN section, separate
    # from the AI system settings; Project Settings has its own section.
    # Section membership follows construction order (dict insertion order);
    # st.Page.title needs a script context, so grouping is asserted through
    # section sizes + creation order.
    assert [len(group) for group in sections.values()] == [2, 2, 1, 1, 2, 1]
    assert created[0]["title"] == "Pipeline Overview" \
        and created[0]["function"] is app.render_overview_page
    assert created[1]["title"] == "Runs & Activity" \
        and created[1]["function"] is app.render_runs_activity_page
    assert created[5]["title"] == "AI Settings" \
        and created[5]["function"] is app.render_ai_settings_page
    assert created[6]["title"] == "AI Schema Mapping" \
        and created[6]["function"] is app.render_ai_schema_mapping_page
    assert created[7]["title"] == "AI Transformation Assistant" \
        and created[7]["function"] is app.render_ai_transformation_page
    assert created[8]["title"] == "Project Settings" \
        and created[8]["function"] is app.render_project_settings_page


def test_connections_page_renders_without_a_database(monkeypatch):
    """The explorer works with no MYSQL_DSN: the CSV part keeps working."""
    # The .env file (created and loaded automatically by tests/conftest.py)
    # may legitimately provide MYSQL_DSN: this test renders the page without
    # it, so the variable is removed explicitly to stay hermetic.
    monkeypatch.delenv("MYSQL_DSN", raising=False)

    def page_under_test():
        import app  # noqa: F401  (AppTest.from_function has no module globals)
        app.render_connections_page()

    at = AppTest.from_function(page_under_test, default_timeout=60)
    at.run()
    assert not at.exception

    body = " ".join(_flatten(at.main))
    assert "Connections" in body
    assert "clients.csv" in body
    assert "available" in body          # file availability
    assert "David Lee" in body          # a real record from clients.csv
    # MYSQL_DSN is not set in the test environment: the interface must say so
    # instead of crashing, and the CSV explorer must still render.
    assert "MYSQL_DSN" in body


def test_refresh_requires_explicit_confirmation(at, monkeypatch):
    calls: list[dict] = []

    def fake_run(path, progress=None, load_mode=None, confirm_refresh=False,
             confirm_overwrite=False, flow=None):
        calls.append({"load_mode": load_mode,
                      "confirm_refresh": confirm_refresh})
        return {"pipeline": "integration_clients", "sources": [],
                "source_details": [], "source_previews": [],
                "extracted": 5, "transform_details": [], "transformed": 5,
                "loaded": 5, "load_mode": load_mode or "append",
                "refresh": None,
                "output_preview": {"source": "transformed", "label": "x",
                                   "frame": None},
                "duration": 0.1, "table": "dim_clients"}

    monkeypatch.setattr(etl, "run", fake_run)

    at.radio(key="load_mode").set_value("refresh")
    at.run()
    assert not at.exception

    # The warning names the table that will be cleared ...
    body = " ".join(_flatten(at.main))
    assert "dim_clients" in body
    assert "delete" in body.lower() or "replaced" in body.lower()

    # ... and the Run button cannot start anything before the confirmation:
    # Streamlit disables it, and AppTest refuses the click like a browser.
    from streamlit.testing.v1.errors import AppTestError
    with pytest.raises(AppTestError):
        at.button[0].click()
    assert calls == []                  # nothing ran without confirmation
    assert not at.exception

    # Tick the confirmation: only then does the pipeline actually run.
    at.checkbox(key="refresh_confirmed").check()
    at.run()                            # re-render: the button is now enabled
    at.button[0].click()
    at.run()
    assert len(calls) == 1
    assert calls[0]["load_mode"] == "refresh"
    assert calls[0]["confirm_refresh"] is True


def test_append_runs_without_any_confirmation(at, monkeypatch):
    calls: list[dict] = []

    def fake_run(path, progress=None, load_mode=None, confirm_refresh=False,
             confirm_overwrite=False, flow=None):
        calls.append({"load_mode": load_mode,
                      "confirm_refresh": confirm_refresh})
        return {"pipeline": "integration_clients", "sources": [],
                "source_details": [], "source_previews": [],
                "extracted": 5, "transform_details": [], "transformed": 5,
                "loaded": 5, "load_mode": "append", "refresh": None,
                "output_preview": {"source": "transformed", "label": "x",
                                   "frame": None},
                "duration": 0.1, "table": "dim_clients"}

    monkeypatch.setattr(etl, "run", fake_run)

    at.button[0].click()                # append is the default mode
    at.run()
    assert len(calls) == 1
    assert calls[0]["load_mode"] == "append"
    assert calls[0]["confirm_refresh"] is False


def test_refresh_confirmation_is_reset_per_run(at, monkeypatch):
    """Two refreshes in a row each need their own confirmation."""
    calls: list[dict] = []

    def fake_run(path, progress=None, load_mode=None, confirm_refresh=False,
             confirm_overwrite=False, flow=None):
        calls.append({"confirm_refresh": confirm_refresh})
        return {"pipeline": "p", "sources": [], "source_details": [],
                "source_previews": [], "extracted": 0,
                "transform_details": [], "transformed": 0, "loaded": 0,
                "load_mode": "refresh",
                "refresh": {"before": 0, "deleted": 0, "inserted": 0,
                            "committed": True, "final_count": 0},
                "output_preview": {"source": "transformed", "label": "x",
                                   "frame": None},
                "duration": 0.1, "table": "dim_clients"}

    monkeypatch.setattr(etl, "run", fake_run)

    at.radio(key="load_mode").set_value("refresh")
    at.run()
    at.checkbox(key="refresh_confirmed").check()
    at.run()
    at.button[0].click()
    at.run()
    assert len(calls) == 1 and calls[0]["confirm_refresh"] is True

    # After the run the confirmation is consumed: although the checkbox still
    # shows a tick, the button is locked until the user confirms again.
    at.run()
    from streamlit.testing.v1.errors import AppTestError
    with pytest.raises(AppTestError):
        at.button[0].click()
    assert len(calls) == 1              # second run was refused

    # Re-ticking the checkbox grants a new, fresh confirmation.
    at.checkbox(key="refresh_confirmed").uncheck()
    at.run()
    at.checkbox(key="refresh_confirmed").check()
    at.run()
    at.button[0].click()
    at.run()
    assert len(calls) == 2              # second refresh ran with confirmation


def test_mode_change_drops_the_previous_confirmation(at):
    at.radio(key="load_mode").set_value("refresh")
    at.run()
    at.checkbox(key="refresh_confirmed").check()
    at.run()

    # Switching back to append and again to refresh resets the checkbox.
    at.radio(key="load_mode").set_value("append")
    at.run()
    at.radio(key="load_mode").set_value("refresh")
    at.run()
    assert at.checkbox(key="refresh_confirmed").value is False


# --------------------------------------------------------------------------- #
# Helper: flatten the AppTest element tree (children is a dict)
# --------------------------------------------------------------------------- #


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
            elif hasattr(value, "to_string"):   # DataFrames shown on the page
                texts.append(str(value))
            if isinstance(label, str) and label:
                texts.append(label)
    return texts
