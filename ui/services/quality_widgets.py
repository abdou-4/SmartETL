"""Deterministic data-quality widgets: profile overview, column tables,
issues, rules, charts, comparison and export. All content comes from
the profiling package; nothing here decides quality itself.
"""

from __future__ import annotations

import html as _html
import re
import pandas as pd
import streamlit as st
# Altair ships with Streamlit (declared transitive dependency) and is used for
# the rule pass/fail chart, which needs one color per status *category*:
# st.bar_chart() can only color one series per DataFrame column.
import altair as alt
import etl  # noqa: E402  (shared engine - the interface has no second one)
from profiling import report_to_json, report_to_markdown  # noqa: E402

from ui.components.widgets import (  # noqa: F401
    _inline,
)

from ui.services.display import (  # noqa: F401
    sanitize_error,
)

from ui.state import (  # noqa: F401
    get_quality_state,
)

from ui.theme import (  # noqa: F401
    _status_class,
)

import ui.state as _ui_state  # noqa: F401

DQ_COMBINED = "Combined raw data (before transformations)"

DQ_TRANSFORMED = "Transformed pipeline output"

# Severity -> existing chip classes of the dark theme (text labels, no emoji).
DQ_SEVERITY_CHIP = {"error": "failed", "warning": "running", "info": "success"}

DQ_SEVERITY_LABEL = {"error": "ERROR", "warning": "WARNING", "info": "INFO"}

# Issue category -> short human-readable name (order = display order).
DQ_ISSUE_LABELS = [
    ("missing_values", "Missing values"),
    ("duplicates", "Duplicates"),
    ("email_format", "Invalid e-mail format"),
    ("whitespace", "Whitespace problems"),
    ("categorical_inconsistency", "Categorical inconsistencies"),
    ("mixed_types", "Type inconsistencies"),
]

def _dq_severity_chip(severity: str) -> str:
    safe_severity = str(severity or "info").lower()
    label = DQ_SEVERITY_LABEL.get(safe_severity, "UNKNOWN")
    chip = _status_class(DQ_SEVERITY_CHIP.get(safe_severity, "pending"))
    return f'<span class="etl-chip {chip}">{_html.escape(label)}</span>'

def _dq_dataset_options(view: dict) -> list[str]:
    """Selectable datasets: combined, transformed, then every source."""
    options = [DQ_COMBINED, DQ_TRANSFORMED]
    options += [f"Source: {source['name']}" for source in view["sources"]]
    return options

def _dq_selected_profile(report: dict | None, selection: str) -> dict | None:
    """The profile belonging to the selected dataset entry."""
    if not report:
        return None
    if selection == DQ_COMBINED:
        block = report.get("combined")
    elif selection == DQ_TRANSFORMED:
        block = report.get("transformed")
    else:
        name = selection.split("Source: ", 1)[-1]
        block = (report.get("source_profiles") or {}).get(name)
    return (block or {}).get("profile")

def _dq_column_frame(profile: dict) -> pd.DataFrame:
    """Column overview table (Column | Type | Missing | Duplicates |
    Validity | Completeness)."""
    # Per-column rule findings: only executed rules count toward Validity,
    # so the value always reflects what was really checked.
    rule_state: dict[str, list[bool]] = {}
    for result in (profile.get("quality") or {}).get("results", []):
        column = result.get("column")
        if not column or result.get("error") or result.get("skipped"):
            continue
        if result.get("passed") is not None:
            rule_state.setdefault(str(column), []).append(
                bool(result["passed"]))
    rows = []
    for column in profile.get("columns", {}).values():
        total = column["non_null"] + column["missing"]
        completeness = (round(column["non_null"] / total * 100, 2)
                        if total else None)
        duplicates = max(column["non_null"] - column["unique"], 0)
        checked = rule_state.get(str(column["name"]))
        if checked:
            validity = f"{sum(checked)}/{len(checked)} rules passed"
        else:
            validity = None
        rows.append({
            "Column": column["name"],
            "Type": column["dtype"],
            "Missing": column["missing"],
            "Duplicates": duplicates if duplicates else 0,
            "Validity": validity if validity else "—",
            "Completeness (%)": completeness
            if completeness is not None else None,
        })
    return pd.DataFrame(rows)

def _dq_finding_counts(profile: dict) -> dict:
    """Failed-rule counts by severity, from the REAL executed results.

    A rule counts as a finding only when it really ran and failed: skipped
    rules (column unavailable) and non-executable rules are reported
    separately by the rule table, never smuggled into these counts.
    """
    quality = profile.get("quality") or {}
    counts = {"error": 0, "warning": 0, "info": 0}
    for result in quality.get("results", []):
        if result.get("error") or result.get("skipped"):
            continue
        if result.get("passed") is False:
            severity = result.get("severity", "error")
            counts[severity] = counts.get(severity, 0) + 1
    counts["failed_total"] = sum(counts.values())
    return counts

def render_quality_overview(profile: dict) -> None:
    """Overview metric rows - every number comes from the real profile."""
    stats = profile.get("dataset", {})
    quality = profile.get("quality") or {}
    metrics = quality.get("metrics") or {}
    findings = _dq_finding_counts(profile)
    row = st.columns(4)
    row[0].metric("Rows analyzed", str(stats.get("rows", 0)))
    row[1].metric("Columns", str(stats.get("columns", 0)))
    row[2].metric("Missing cells", str(stats.get("missing_cells", 0)))
    row[3].metric("Duplicate rows", str(stats.get("duplicate_rows", 0)))
    row = st.columns(4)
    completeness = metrics.get("completeness_pct")
    row[0].metric("Completeness",
                  "—" if completeness is None else f"{completeness}%")
    if quality:
        row[1].metric("Failed rules", str(findings["failed_total"]))
        row[2].metric("Error findings", str(findings["error"]))
        row[3].metric("Warning findings", str(findings["warning"]))
    else:
        row[1].metric("Failed rules", "no rules")
        row[2].metric("Error findings", "no rules")
        row[3].metric("Warning findings", "no rules")

def render_quality_column_table(profile: dict) -> None:
    """Interactive column overview with a detail view for one column."""
    frame = _dq_column_frame(profile)
    if frame.empty:
        st.info("This dataset has no column to display.")
        return
    st.dataframe(frame, use_container_width=True, hide_index=True)

    names = [str(name) for name in profile.get("columns", {})]
    selected = st.selectbox("Inspect a column", names, key="dq_column_detail")
    column = profile["columns"][selected]
    with st.container(border=True):
        st.markdown(f"**{selected}** — pandas dtype `{column['dtype']}` "
                    f"({column.get('kind', '?')})")
        detail_rows = [
            ("Non-null values", column["non_null"]),
            ("Missing (null/NaN)", column["missing"]),
            ("Missing %", column["missing_pct"]),
            ("Unique values", column["unique"]),
            ("Uniqueness %", column["unique_pct"]),
            ("Contains duplicates", "yes" if column["has_duplicates"]
             else "no"),
        ]
        if column.get("kind") == "numeric":
            detail_rows += [("Minimum", column.get("min")),
                            ("Maximum", column.get("max")),
                            ("Mean", column.get("mean")),
                            ("Median", column.get("median")),
                            ("Standard deviation", column.get("std"))]
        if column.get("kind") == "text":
            detail_rows += [
                ("Shortest value length", column.get("min_length")),
                ("Longest value length", column.get("max_length")),
                ("Average value length", column.get("avg_length")),
                ("Empty strings", column.get("empty_string_count")),
                ("Whitespace-only strings",
                 column.get("whitespace_only_count")),
                ("Leading/trailing whitespace",
                 column.get("leading_trailing_whitespace_count")),
            ]
            if column.get("mixed_types"):
                detail_rows.append(("Mixed value types",
                                    ", ".join(column["mixed_types"])))
        if column.get("categorical_like"):
            detail_rows.append(("Distinct categories", column["unique"]))
        for label, value in detail_rows:
            shown = "—" if value is None else str(value)
            st.markdown(f"- **{label}:** {shown}")
        if column.get("top_values"):
            st.caption("Most frequent values (aggregate only, truncated):")
            st.dataframe(pd.DataFrame(column["top_values"],
                                      columns=["Value", "Count"]),
                         use_container_width=True, hide_index=True)

def render_quality_issues(profile: dict) -> None:
    """Severity-tagged, filterable list of the detected issues.

    The filters narrow the DISPLAY only - every issue stays part of the
    deterministic result set and of every export. The dataset (and with it
    the source and the pipeline stage) is chosen by the dataset selector at
    the top of the page.
    """
    issues = profile.get("issues", [])
    if not issues:
        st.success("No issue detected by the deterministic checks for this "
                   "dataset.")
        return
    severities = sorted({issue["severity"] for issue in issues})
    columns = sorted({str(issue["column"]) for issue in issues
                      if issue.get("column")})
    categories = sorted({issue["category"] for issue in issues})
    filters = st.columns(3)
    picked_severities = filters[0].multiselect(
        "Severity", severities, default=severities, key="dq_filter_severity")
    picked_columns = filters[1].multiselect(
        "Column", columns, default=columns, key="dq_filter_column")
    picked_categories = filters[2].multiselect(
        "Issue type", categories, default=categories,
        key="dq_filter_category",
        format_func=lambda category: dict(DQ_ISSUE_LABELS).get(
            category, category.replace("_", " ")))
    shown = 0
    for category, label in DQ_ISSUE_LABELS:
        if picked_categories and category not in picked_categories:
            continue
        group = [issue for issue in issues
                 if issue["category"] == category
                 and (not picked_severities
                      or issue["severity"] in picked_severities)
                 and (not picked_columns
                      or str(issue.get("column")) in picked_columns
                      or not issue.get("column"))]
        if not group:
            continue
        shown += len(group)
        st.markdown(f"**{label}**")
        for issue in group:
            where = (f' — <code>{_html.escape(str(issue["column"]))}</code>'
                     if issue.get("column") else "")
            count = issue.get("count")
            count_text = "—" if count is None else _html.escape(str(count))
            detail_html = _inline(issue.get("detail", ""))
            st.markdown(
                f'<div class="etl-issue-row">{_dq_severity_chip(issue["severity"])} '
                f'{detail_html}{where} '
                f'<span class="etl-tag process">affected: {count_text}</span>'
                f'</div>', unsafe_allow_html=True)
    if shown == 0:
        st.info("No issue matches the selected filters.")

def render_quality_rules(profile: dict) -> None:
    """Configured rules evaluated on this dataset (deterministic results)."""
    quality = profile.get("quality")
    if not quality or not quality.get("results"):
        st.caption("No quality rule is configured (optional "
                   "'pipeline.quality' section of config.yaml).")
        return
    rows = []
    for result in quality["results"]:
        rows.append({
            "Rule": result["name"],
            "Type": result["type"],
            "Column": result.get("column"),
            "Severity": result["severity"].upper(),
            "Affected": "—" if result.get("affected") is None
            else result["affected"],
            "Checked": "—" if result.get("checked") is None
            else result["checked"],
            "Status": ("NOT EXECUTABLE" if result.get("error")
                       else ("SKIPPED" if result.get("skipped")
                             else ("PASS" if result["passed"] else "FAIL"))),
        })
    st.dataframe(pd.DataFrame(rows), use_container_width=True,
                 hide_index=True)
    metrics = quality.get("metrics") or {}
    caption_rows = [
        f"**Completeness:** {metrics.get('completeness_pct', '—')}%",
        f"**Duplicate rate:** {metrics.get('duplicate_rate_pct', '—')}% "
        f"({metrics.get('duplicate_rate_definition', '')})",
        f"**Validation rate:** {metrics.get('validation_rate_pct', '—')}% "
        f"({metrics.get('validation_rate_definition', '')})",
    ]
    st.caption(" · ".join(caption_rows) + " — metrics are reported "
               "separately; no overall good/bad score is applied.")

# Fixed status order and per-status palette of the rule pass/fail chart
# (colors from the existing project palette).
DQ_STATUS_ORDER = ["Passed", "Failed", "Skipped", "Not executable"]

DQ_STATUS_COLORS = {
    "Passed": "#4C9A6E",
    "Failed": "#C25B4E",
    "Skipped": "#D9B45C",
    "Not executable": "#8A8F98",
}

def _dq_status_chart_data(status_rows: list) -> pd.DataFrame:
    """Rule pass/fail distribution as chart data (Status | Count | Color).

    Previously the chart passed ``value_counts()`` plus a row-count-sliced
    color list to ``st.bar_chart()``, which raised
    ``StreamlitAPIException``: Streamlit colors one series per DataFrame
    *column*, not per row/category. The preparation is kept separate from
    Streamlit rendering so it can be tested directly.

    Ordering follows the previous chart (most frequent status first, ties
    broken in the fixed status order); every status keeps its dedicated
    color from the project palette.
    """
    counts: dict = {}
    for row in status_rows:
        status = row["Status"]
        counts[status] = counts.get(status, 0) + 1
    frame = pd.DataFrame([{"Status": status, "Count": count}
                          for status, count in counts.items()])
    if frame.empty:
        return frame
    fixed_order = {status: i for i, status in enumerate(DQ_STATUS_ORDER)}
    frame = frame.sort_values(
        ["Count", "Status"],
        ascending=[False, True],
        key=lambda column: (column.map(fixed_order)
                            if column.name == "Status" else column),
    ).reset_index(drop=True)
    frame["Color"] = frame["Status"].map(
        lambda status: DQ_STATUS_COLORS.get(status, "#8A8F98"))
    return frame

def render_quality_charts(profile: dict) -> None:
    """A small set of charts built strictly from the profiled data."""
    frame = _dq_column_frame(profile)
    if frame.empty:
        return
    left, right = st.columns(2)
    with left:
        st.caption("Missing values per column")
        if frame["Missing"].sum():
            st.bar_chart(frame.set_index("Column")["Missing"])
        else:
            st.markdown("No missing value in this dataset.")
    with right:
        st.caption("Completeness per column (%)")
        st.bar_chart(frame.set_index("Column")["Completeness (%)"])

    stats = profile.get("dataset", {})
    if stats.get("duplicate_rows"):
        dup = pd.DataFrame({
            "Records": {"Unique rows": stats["rows"] - stats["duplicate_rows"],
                        "Duplicated rows": stats["duplicate_rows"]}})
        st.bar_chart(dup, color="#D9B45C")

    quality = profile.get("quality")
    if quality and quality.get("results"):
        st.caption("Rule pass/fail distribution")
        status_rows = []
        for result in quality["results"]:
            if result.get("error"):
                status = "Not executable"
            elif result.get("skipped"):
                status = "Skipped"
            else:
                status = "Passed" if result["passed"] else "Failed"
            status_rows.append({"Rule": result["name"], "Status": status})
        chart_frame = _dq_status_chart_data(status_rows)
        if chart_frame.empty:
            st.markdown("No rule result to display.")
        else:
            # One bar per status category; each status keeps its own color
            # through the Altair categorical encoding (per-row colors are
            # not expressible with st.bar_chart, which colors per column).
            domain = chart_frame["Status"].tolist()
            colors = chart_frame["Color"].tolist()
            chart = alt.Chart(chart_frame).mark_bar().encode(
                x=alt.X("Status:N", sort=domain, title="Rule status"),
                y=alt.Y("Count:Q", title="Rules"),
                color=alt.Color("Status:N", scale=alt.Scale(
                    domain=domain, range=colors), legend=None),
            )
            st.altair_chart(chart, use_container_width=True)

    categorical = [name for name, column in profile.get("columns", {}).items()
                   if column.get("categorical_like")
                   and column.get("top_values")]
    if categorical:
        pick = st.selectbox("Distribution of a categorical column",
                            categorical, key="dq_categorical_chart")
        top = profile["columns"][pick]["top_values"]
        chart_frame = pd.DataFrame(top, columns=["Value", "Count"])
        st.bar_chart(chart_frame.set_index("Value")["Count"])

def render_quality_comparison(report: dict) -> None:
    """Before/after comparison (combined raw -> transformed)."""
    comparison = report.get("comparison")
    if not comparison:
        error = report.get("error")
        if error:
            st.warning("The before/after comparison is not available: the "
                       "transformation failed. " + error["message"])
        elif report.get("meta", {}).get("rules_configured") is not None:
            st.caption("No transformation is configured, or this profiling "
                       "run covered a single source; the comparison compares "
                       "the combined raw data with the transformed output.")
        return
    st.markdown("**Before / after comparison** (combined raw data -> "
                "transformed pipeline output)")
    rows_frame = pd.DataFrame(comparison["rows"])
    st.dataframe(rows_frame, use_container_width=True, hide_index=True)
    chartable = rows_frame.dropna(subset=["change"])
    if not chartable.empty:
        st.bar_chart(chartable.set_index("metric")["change"])

def render_quality_export(report: dict) -> None:
    """Download buttons for the JSON and Markdown report of the last run.

    Phase D: the filename is flow-specific - it carries the pipeline name,
    the profiled flow (when set) and the generation timestamp, so exports
    of two flows can never be confused.
    """
    if not report:
        return
    meta = report.get("meta", {})
    generated = str(meta.get("generated_at", "report"))
    stem = "profile_"
    pipeline_label = re.sub(r"[^A-Za-z0-9_-]+", "_",
                            str(meta.get("pipeline", "pipeline")))
    stem += pipeline_label
    flow_label = meta.get("flow")
    if flow_label:
        stem += "_flow_" + re.sub(r"[^A-Za-z0-9_-]+", "_", str(flow_label))
    stem += "_" + re.sub(r"[^0-9]", "", generated)[:14]
    left, right = st.columns(2)
    with left:
        st.download_button("Download JSON report",
                           data=report_to_json(report),
                           file_name=f"{stem}.json",
                           mime="application/json",
                           key="dq_download_json")
    with right:
        st.download_button("Download Markdown report",
                           data=report_to_markdown(report),
                           file_name=f"{stem}.md",
                           mime="text/markdown",
                           key="dq_download_markdown")
    st.caption("Reports contain aggregates only - no credentials, no DSN and "
               "no full source records.")

def run_data_profiling(selection: str, flow: str | None = None) -> None:
    """Execute the profiling for the selected scope (explicit control only).

    Nothing is profiled on page load or on rerun: the profiling runs only
    when this function is called from the Run button. No report file is
    written from the interface; exports happen through the download buttons.

    Phase D: ``flow`` scopes the profiling to ONE flow of a Multi-Flow
    configuration - only that flow's sources are read; the sources of the
    other flows are never connected to or profiled.
    """
    state = get_quality_state(flow)
    state["error"] = None
    try:
        source_name = None
        if selection.startswith("Source: "):
            source_name = selection.split("Source: ", 1)[1]
        with st.spinner("Profiling (read-only extraction and analysis)..."):
            report = etl.profile_pipeline(_ui_state.active_config_path(), source_name=source_name,
                                          write_files=False, flow=flow)
        state["report"] = report
    except etl.ETLError as exc:
        state["error"] = sanitize_error(str(exc))
    except Exception as exc:  # keep the interface alive on unexpected errors
        state["error"] = sanitize_error(
            f"Unexpected profiling error ({type(exc).__name__}): {exc}")
