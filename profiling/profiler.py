"""The profiling engine: DataFrame in, structured JSON-safe profile out.

``profile_dataframe`` is the single entry point used by the CLI, the Streamlit
interface and the tests. It combines dataset statistics, column statistics,
duplicate analysis, deterministic issue detection and (when rules are
configured) quality-check results and quality metrics.

The input DataFrame is never modified and the profile contains no raw record
dumps: only aggregates, and top values only for low-cardinality columns.
"""

from __future__ import annotations

import pandas as pd

from profiling.quality import compute_quality_metrics, run_quality_checks
from profiling.statistics import (column_statistics, dataset_statistics,
                                  duplicate_statistics)

# Issue categories produced by ``detect_issues`` - the interface maps them to
# fixed labels and severity indicators.
ISSUE_CATEGORIES = ("missing_values", "duplicates", "email_format",
                    "whitespace", "categorical_inconsistency",
                    "mixed_types")


def profile_dataframe(df: pd.DataFrame,
                      quality_rules: list[dict] | None = None,
                      duplicate_keys: list[dict] | None = None) -> dict:
    """Build the complete structured profile of one DataFrame (read-only)."""
    stats = dataset_statistics(df)
    columns = column_statistics(df)
    duplicates = duplicate_statistics(df, duplicate_keys)
    issues = detect_issues(df, columns, duplicates)

    quality = None
    if quality_rules:
        results = run_quality_checks(df, quality_rules)
        metrics = compute_quality_metrics(df, results,
                                          rules=quality_rules,
                                          duplicate_keys=duplicate_keys)
        quality = {"results": results, "metrics": metrics}

    return {"dataset": stats, "columns": columns,
            "duplicates": duplicates, "issues": issues, "quality": quality}


def detect_issues(df: pd.DataFrame, columns: dict[str, dict],
                   duplicates: dict) -> list[dict]:
    """Aggregate the deterministic problem signals of one dataset.

    Every issue is a small dictionary with a fixed ``category`` so the
    interface and the Markdown report can group them consistently. Issues are
    informational: nothing is ever removed, merged or corrected.
    """
    issues: list[dict] = []
    rows = int(len(df))

    for name, column in columns.items():
        # Missing values (nulls) and blanks (empty / whitespace strings).
        if column["missing"] > 0:
            issues.append({
                "category": "missing_values", "column": name,
                "count": column["missing"], "total": rows,
                "severity": "warning",
                "detail": f"{column['missing']} null/NaN value(s) "
                          f"({column['missing_pct']}% of the column).",
            })
        blank = (column.get("empty_string_count", 0)
                 + column.get("whitespace_only_count", 0))
        if blank:
            issues.append({
                "category": "missing_values", "column": name,
                "count": blank, "total": rows, "severity": "warning",
                "detail": f"{blank} blank value(s) (empty or whitespace-only "
                          "strings) that are not null.",
            })

        # Whitespace problems in text columns.
        leading_trailing = column.get("leading_trailing_whitespace_count", 0)
        if leading_trailing:
            issues.append({
                "category": "whitespace", "column": name,
                "count": leading_trailing, "total": rows,
                "severity": "warning",
                "detail": f"{leading_trailing} value(s) with leading or "
                          "trailing whitespace.",
            })

        # E-mail format problems (deterministic: column name contains 'mail').
        if "mail" in name.lower() and column.get("kind") == "text":
            invalid = _invalid_email_count(df[name])
            if invalid:
                issues.append({
                    "category": "email_format", "column": name,
                    "count": invalid, "total": rows, "severity": "warning",
                    "detail": f"{invalid} value(s) do not look like valid "
                              "e-mail addresses.",
                })

        # Categorical formatting inconsistencies (Paris / paris / PARIS).
        inconsistencies = column.get("inconsistencies")
        if inconsistencies:
            issues.append({
                "category": "categorical_inconsistency", "column": name,
                "count": inconsistencies[0]["affected_values"],
                "total": rows, "severity": "info",
                "detail": f"{len(inconsistencies[0]['groups'])} value group(s) "
                          "written in different ways (review; nothing was "
                          "merged).",
            })

        # Mixed / unsupported types.
        mixed = column.get("mixed_types")
        if mixed:
            issues.append({
                "category": "mixed_types", "column": name,
                "count": column.get("non_string_count", 0), "total": rows,
                "severity": "info",
                "detail": "Column mixes value types: "
                          + ", ".join(mixed) + ".",
            })

    # Duplicates: full rows first, then configured key combinations.
    if duplicates["duplicate_rows"] > 0:
        issues.append({
            "category": "duplicates", "column": None,
            "count": duplicates["duplicate_rows"], "total": rows,
            "severity": "warning",
            "detail": f"{duplicates['duplicate_rows']} fully duplicated "
                      f"row(s) ({duplicates['duplicate_records']} records "
                      "belong to a duplicated group).",
        })
    for key in duplicates.get("keys", []):
        if key.get("error"):
            issues.append({
                "category": "duplicates", "column": None,
                "count": None, "total": rows, "severity": "info",
                "detail": f"Duplicate key '{key.get('name')}' could not be "
                          f"evaluated: {key['error']}.",
            })
        elif key.get("extra_records", 0) > 0:
            issues.append({
                "category": "duplicates",
                "column": ", ".join(str(c) for c in key.get("columns", [])),
                "count": key["extra_records"], "total": rows,
                "severity": "warning",
                "detail": f"Key '{key.get('name')}' has "
                          f"{key['extra_records']} extra record(s) "
                          f"({key['duplicate_records']} records involved).",
            })

    return issues


def _invalid_email_count(series: pd.Series) -> int:
    """Number of present (non-null) values that fail the basic e-mail check."""
    from profiling.quality import EMAIL_RE  # local import avoids a cycle

    values = series.dropna()
    strings = values[values.map(lambda v: isinstance(v, str))]
    return int((~strings.map(lambda v: bool(EMAIL_RE.match(str(v))))).sum())


def compare_profiles(before: dict, after: dict) -> dict:
    """Before/after comparison of two profiles of the same pipeline stage.

    Reports the actual changes only - a metric may get better, worse or stay
    the same; the comparison never assumes improvements.
    """
    before_stats = before["dataset"]
    after_stats = after["dataset"]

    def _row(metric: str, before_value, after_value, lower_is_better=None):
        if before_value is None or after_value is None:
            change = None
        else:
            change = round(after_value - before_value, 2)
        return {"metric": metric, "before": before_value, "after": after_value,
                "change": change, "lower_is_better": lower_is_better}

    rows = [
        _row("Records", before_stats["rows"], after_stats["rows"]),
        _row("Columns", before_stats["columns"], after_stats["columns"]),
        _row("Missing cells", before_stats["missing_cells"],
             after_stats["missing_cells"], lower_is_better=True),
        _row("Empty rows", before_stats["empty_rows"],
             after_stats["empty_rows"], lower_is_better=True),
        _row("Duplicate rows", before_stats["duplicate_rows"],
             after_stats["duplicate_rows"], lower_is_better=True),
        _row("Completeness (%)", before_stats["cell_completeness_pct"],
             after_stats["cell_completeness_pct"], lower_is_better=False),
    ]

    # Quality-rule results side by side, matched by rule name.
    rule_rows = []
    before_rules = {(r.get("name") or ""): r
                    for r in (before.get("quality") or {}).get("results", [])}
    after_rules = {(r.get("name") or ""): r
                   for r in (after.get("quality") or {}).get("results", [])}
    for name in sorted(set(before_rules) | set(after_rules)):
        before_result = before_rules.get(name)
        after_result = after_rules.get(name)
        rule_rows.append({
            "rule": name,
            "before": _rule_state(before_result),
            "after": _rule_state(after_result),
        })

    before_metrics = (before.get("quality") or {}).get("metrics") or {}
    after_metrics = (after.get("quality") or {}).get("metrics") or {}
    metric_rows = []
    for metric, label in (("completeness_pct", "Completeness (%)"),
                          ("duplicate_rate_pct", "Duplicate rate (%)"),
                          ("validation_rate_pct", "Validation rate (%)")):
        metric_rows.append(
            _row(label, before_metrics.get(metric), after_metrics.get(metric),
                 lower_is_better=(metric == "duplicate_rate_pct")))

    return {"rows": rows, "rules": rule_rows, "metrics": metric_rows}


def _rule_state(result: dict | None) -> str:
    if result is None:
        return "not evaluated"
    if result.get("error"):
        return "not executable"
    if result.get("skipped"):
        return "skipped (column not available)"
    return "passed" if result["passed"] else \
        f"failed ({result['affected']} record(s))"
