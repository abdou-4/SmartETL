"""Regression tests for the Data Quality rule pass/fail chart (Phase 5).

``st.bar_chart()`` was called with a color list sliced by the number of
*rows* while Streamlit expects one color per DataFrame *column*; any run
with two or more rule statuses raised:

    streamlit.errors.StreamlitAPIException: The list of colors
    ['#4C9A6E', '#D9B45C'] must have the same length as the list of
    columns to be colored ['count'].

The fix renders the chart through Altair (bundled with Streamlit) with a
categorical color encoding, so every status keeps its own color. These
tests cover:

- the chart-data preparation (``app._dq_status_chart_data``), tested as a
  plain function with one, two and four status categories, frequency
  ordering and an empty result set (no exception allowed);
- the real rendering path of the Data Quality page through Streamlit's
  AppTest with one and four status categories (previously raised for
  anything but a single status).

A zero-count status cannot be produced by the application itself (a
status only appears when at least one rule reported it), and an empty
status dataset is guarded by the caller; both cases are still covered
without exceptions above.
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


# --------------------------------------------------------------------------
# Chart-data preparation (tested separately from Streamlit rendering).
# --------------------------------------------------------------------------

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


def _rows(*statuses):
    return [{"Rule": f"rule_{i}", "Status": status}
            for i, status in enumerate(statuses)]


def test_status_chart_data_single_category():
    frame = app._dq_status_chart_data(_rows("Passed"))
    assert not frame.empty
    assert frame["Status"].tolist() == ["Passed"]
    assert frame["Count"].tolist() == [1]
    assert frame["Color"].tolist() == ["#4C9A6E"]


def test_status_chart_data_two_categories():
    frame = app._dq_status_chart_data(_rows("Passed", "Failed"))
    # Most frequent first; each status keeps its dedicated color.
    assert frame["Status"].tolist() == ["Passed", "Failed"]
    assert frame["Count"].tolist() == [1, 1]
    assert frame.set_index("Status")["Color"].to_dict() == {
        "Passed": "#4C9A6E", "Failed": "#C25B4E"}


def test_status_chart_data_all_four_categories():
    frame = app._dq_status_chart_data(
        _rows("Passed", "Failed", "Skipped", "Not executable"))
    assert frame["Status"].tolist() == [
        "Passed", "Failed", "Skipped", "Not executable"]
    assert frame.set_index("Status")["Color"].to_dict() == app.DQ_STATUS_COLORS


def test_status_chart_data_orders_by_frequency():
    frame = app._dq_status_chart_data(
        _rows("Failed", "Passed", "Passed", "Skipped", "Passed"))
    assert frame["Status"].tolist() == ["Passed", "Failed", "Skipped"]
    assert frame["Count"].tolist() == [3, 1, 1]


def test_status_chart_data_empty_without_exception():
    frame = app._dq_status_chart_data([])
    assert frame.empty


def test_status_chart_data_unknown_status_keeps_neutral_color():
    frame = app._dq_status_chart_data(_rows("Passed", "New status"))
    assert frame.set_index("Status")["Color"]["New status"] == "#8A8F98"


# --------------------------------------------------------------------------
# Real rendering path of the Data Quality page (Streamlit AppTest).
# --------------------------------------------------------------------------

@pytest.fixture
def quality_config(tmp_path, monkeypatch):
    """A CSV-only configuration the page can load without any database."""
    (tmp_path / "clients.csv").write_text(
        "id;email\n1;a@x.com\n2;bad\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        "pipeline:\n"
        "  name: chart_demo\n"
        "  sources:\n"
        "    - name: clients_csv\n"
        "      type: csv\n"
        "      path: clients.csv\n"
        "      separator: ';'\n"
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


def _page_under_test():
    import app  # noqa: F401  (AppTest.from_function has no module globals)
    app.render_data_quality_page()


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


def _profile_with_rule_statuses(statuses):
    """A real profile whose quality results are set to the given statuses."""
    profile = etl.profile_dataframe(
        pd.DataFrame({"email": ["a@x.com", None, "bad"]}),
        quality_rules=[{"name": "email_required", "type": "not_null",
                        "column": "email", "severity": "error"}])
    base = profile["quality"]["results"][0]
    results = []
    for i, status in enumerate(statuses):
        result = dict(base)
        result["name"] = f"rule_{i}"
        result.pop("error", None)
        result.pop("skipped", None)
        if status == "Failed":
            result["passed"] = False
        elif status == "Passed":
            result["passed"] = True
        elif status == "Skipped":
            result["passed"] = None
            result["skipped"] = True
        else:  # "Not executable"
            result["passed"] = None
            result["error"] = "synthetic rule failure"
        results.append(result)
    profile["quality"]["results"] = results
    return profile


def test_page_renders_chart_with_one_status(quality_config):
    profile = _profile_with_rule_statuses(["Passed"])
    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.session_state[app.DQ_STATE_KEY] = {
        "report": _canned_report(profile), "error": None, "ran": True}
    at.run()
    assert not at.exception
    assert "Rule pass/fail distribution" in _body(at)


def test_page_renders_chart_with_four_statuses(quality_config):
    """Previously raised StreamlitAPIException with more than one status."""
    profile = _profile_with_rule_statuses(
        ["Passed", "Failed", "Skipped", "Not executable"])
    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.session_state[app.DQ_STATE_KEY] = {
        "report": _canned_report(profile), "error": None, "ran": True}
    at.run()
    assert not at.exception
    assert "Rule pass/fail distribution" in _body(at)


def test_page_renders_chart_with_two_statuses(quality_config):
    profile = _profile_with_rule_statuses(["Passed", "Failed"])
    at = AppTest.from_function(_page_under_test, default_timeout=60)
    at.session_state[app.DQ_STATE_KEY] = {
        "report": _canned_report(profile), "error": None, "ran": True}
    at.run()
    assert not at.exception
