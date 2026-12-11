"""Tests of the Streamlit Data Quality page (Phase 2).

The page is executed headlessly with Streamlit's AppTest. Profiling never
runs automatically on page load (informative empty state + explicit button),
and the page renders from a canned report without touching any database.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402  (import after the sys.path tweak above)
import etl  # noqa: E402


def _flatten(block):
    children = getattr(block, "children", None)
    items = (list(children.values()) if hasattr(children, "values")
             else (children or []))
    for child in items:
        if hasattr(child, "children"):
            yield from _flatten(child)
        else:
            yield child


def _body(at) -> str:
    """Text of the rendered page (values + labels of every element)."""
    parts = []
    for element in _flatten(at.main):
        parts.append(str(getattr(element, "value", "")))
        parts.append(str(getattr(element, "label", "")))
    return " ".join(parts)


def _page_under_test():
    import app  # noqa: F401  (AppTest.from_function has no module globals)
    app.render_data_quality_page()


@pytest.fixture
def quality_config(tmp_path, monkeypatch):
    """A CSV-only configuration the page can profile without any database."""
    (tmp_path / "clients.csv").write_text(
        "id;nom;email;ville\n"
        "1;Ali ;ALI@EXAMPLE.COM ;Paris\n"
        "2;Sarah;sarah@example.com;Lyon\n",
        encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: page_demo\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
        "  transforms:\n"
        "    - step: trim\n"
        "      columns: [nom, email, ville]\n"
        "  target:\n"
        "    type: postgres\n"
        "    dsn: postgresql+psycopg2://u:p@localhost:5432/db\n"
        "    table: t\n"
        "    mode: append\n"
        "  quality:\n"
        "    checks:\n"
        "      - name: email_required\n"
        "        type: not_null\n"
        "        column: email\n"
        "        severity: error\n",
        encoding="utf-8")
    monkeypatch.setattr(app, "CONFIG_PATH", config)
    return config


def test_sidebar_navigation_exposes_three_pages():
    """Pipeline Overview, Connections and Data Quality are all present."""
    def build():
        import app  # noqa: F401  (AppTest.from_function has no module globals)
        import streamlit as st
        # Phase 4 Stage 1: build_pages() returns SECTIONS - flatten them.
        pages = [page for group in app.build_pages().values() for page in group]
        st.markdown("|".join(page.title for page in pages))

    at = AppTest.from_function(build, default_timeout=30)
    at.run()
    assert not at.exception
    body = _body(at)
    for title in ("Pipeline Overview", "Connections", "Data Quality"):
        assert title in body


def test_page_shows_informative_empty_state_before_first_run(quality_config):
    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.run()
    assert not at.exception
    body = _body(at)
    assert "Data Quality" in body
    assert "Run Data Profiling" in body
    assert "No profiling has been run yet" in body
    # Nothing was profiled behind the user's back: no metric is rendered.
    assert "Rows analyzed" not in body


def test_page_runs_profiling_on_button_click(quality_config):
    at = AppTest.from_function(_page_under_test, default_timeout=120)
    at.run()
    assert not at.exception

    at.button(key="dq_run_button").click().run()
    assert not at.exception
    body = _body(at)
    # Real numbers from the CSV data, rendered only after the explicit run.
    assert "Rows analyzed" in body
    assert "Last run" in body
    # The combined dataset of this CSV-only config has 2 records.
    assert "2" in body


def test_page_profiles_single_source(quality_config):
    at = AppTest.from_function(_page_under_test, default_timeout=120)
    at.run()
    at.selectbox(key="dq_dataset_selection").select(
        "Source: clients_csv").run()
    at.button(key="dq_run_button").click().run()
    assert not at.exception
    report = at.session_state[app.DQ_STATE_KEY]["report"]
    assert report["meta"]["scope"] == "clients_csv"


def _canned_report(profile: dict) -> dict:
    return {
        "meta": {"pipeline": "canned", "config_file": "config.yaml",
                 "generated_at": "2026-12-03T15:00:00",
                 "scope": "all configured sources",
                 "source_names": ["clients_csv"], "rules_configured": 1,
                 "read_only": True},
        "source_profiles": {"clients_csv": {"profile": profile}},
        "source_errors": [],
        "combined": {"label": "Combined raw data", "profile": profile},
        "transformed": None,
        "comparison": None,
        "error": None,
        "files": {},
    }


def test_page_renders_a_canned_report_without_any_database(quality_config):
    """A stored report renders directly; no re-profiling happens on rerun."""
    df = pd.DataFrame({
        "id": [1, 2, 2],
        "email": ["a@x.com", None, "bad"],
        "ville": ["Paris", "paris", "PARIS"],
    })
    rules = [{"name": "email_required", "type": "not_null", "column": "email",
              "severity": "error"}]
    profile = etl.profile_dataframe(df, quality_rules=rules)

    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.session_state[app.DQ_STATE_KEY] = {
        "report": _canned_report(profile), "error": None, "ran": True}
    at.run()
    assert not at.exception
    body = _body(at)
    assert "Rows analyzed" in body
    assert "DATA-QUALITY ISSUES" in body
    assert "Missing values" in body
    assert "Download JSON report" in body
    assert "email_required" in body


def test_page_shows_transform_error_honestly(quality_config):
    profile = etl.profile_dataframe(pd.DataFrame({"a": [1]}))
    report = _canned_report(profile)
    report["error"] = {"stage": "transform", "message": "step 1 failed"}

    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.session_state[app.DQ_STATE_KEY] = {
        "report": report, "error": None, "ran": True}
    at.run()
    assert not at.exception
    assert "transformation failed" in _body(at).lower()


def test_interface_strings_stay_emoji_free(quality_config):
    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.run()
    assert not at.exception
    assert not app.contains_emoji(_body(at))
