"""Source schema extraction for the mapping request (Phase 4.1).

The source side of a mapping is described by the EXISTING profiling engine
(``etl.profile_pipeline``) - this module only re-shapes the profile report
into the compact schema the AI request needs. There is no second profiling
implementation here: columns, dtypes and statistics come from
``profiling.statistics.column_statistics`` through the report the engine
produced.

What leaves the machine for a source column (metadata only, unless the
user explicitly opts into representative sample values):

- name, pandas dtype, profile kind (numeric / text / datetime / boolean);
- non-null count, missing percentage, unique count;
- numeric min/max/mean or text length statistics when available.

Top values (the profiler's aggregate per-column value counts, truncated)
are used as the opt-in "representative sample values" - no raw dataset is
ever read a second time for this feature.
"""

from __future__ import annotations

from typing import Any

# Profile-report keys -> the stage label used in the interface.
STAGE_COMBINED = "combined"
STAGE_TRANSFORMED = "transformed"

# Number of top values per column used as representative samples when the
# user opts in (the profiler already truncates its aggregate).
MAX_SAMPLE_VALUES = 3

# Columns whose NAME alone makes their values sensitive - their samples are
# always redacted regardless of content heuristics.
SENSITIVE_NAME_MARKERS = ("password", "passwd", "secret", "token", "apikey",
                          "api_key", "key", "ssn", "iban", "creditcard",
                          "credit_card", "card_number", "pin")


def report_stage_keys(report: dict | None) -> list[str]:
    """The selectable dataset stages actually present in a profile report."""
    if not report:
        return []
    stages = []
    if report.get("combined", {}).get("profile"):
        stages.append(STAGE_COMBINED)
    if (report.get("transformed") or {}).get("profile"):
        stages.append(STAGE_TRANSFORMED)
    return stages


def source_names(report: dict | None) -> list[str]:
    """The individually profiled source names of a report (errors included)."""
    if not report:
        return []
    return list((report.get("source_profiles") or {}).keys())


def profile_for_stage(report: dict | None, stage: str) -> dict | None:
    """The profile of the selected stage (combined / transformed)."""
    if not report:
        return None
    if stage not in (STAGE_COMBINED, STAGE_TRANSFORMED):
        return None
    block = (report.get(stage) or {}) if isinstance(report.get(stage),
                                                    dict) else {}
    return block.get("profile") or None


def profile_for_source(report: dict | None, name: str) -> dict | None:
    """The profile of one individually profiled source."""
    if not report:
        return None
    block = (report.get("source_profiles") or {}).get(name)
    return (block or {}).get("profile") if isinstance(block, dict) else None


def _column_summary(profile_column: dict) -> dict[str, Any]:
    """The compact, send-safe statistics of one profiled column."""
    summary: dict[str, Any] = {
        "name": profile_column.get("name"),
        "dtype": profile_column.get("dtype"),
        "kind": profile_column.get("kind"),
        "non_null": profile_column.get("non_null"),
        "missing_pct": profile_column.get("missing_pct"),
        "unique": profile_column.get("unique"),
    }
    kind = profile_column.get("kind")
    if kind == "numeric":
        for key in ("min", "max", "mean"):
            if profile_column.get(key) is not None:
                summary[key] = profile_column[key]
    elif kind == "text":
        for key in ("min_length", "max_length", "avg_length"):
            if profile_column.get(key) is not None:
                summary[key] = profile_column[key]
    elif kind == "datetime":
        for key in ("min", "max"):
            if profile_column.get(key) is not None:
                summary[key] = profile_column[key]
    return summary


def build_source_schema(profile: dict | None, dataset_label: str
                        ) -> dict[str, Any] | None:
    """The source-schema block of the mapping payload (or ``None``).

    ``profile`` is one ``profile_dataframe`` result (from the profiling
    engine report). The result contains column NAMES and TYPES plus
    aggregate statistics - never a dataset, never an identifier of the
    local machine.
    """
    if not profile:
        return None
    columns = profile.get("columns") or {}
    if not columns:
        return None
    dataset = profile.get("dataset") or {}
    return {
        "dataset": dataset_label,
        "row_count": dataset.get("rows"),
        "columns": [_column_summary(column) for column in columns.values()],
    }


def sample_values_for(profile: dict | None, column_name: str,
                      limit: int = MAX_SAMPLE_VALUES) -> list[str]:
    """Opt-in representative values of one column (truncated, as strings).

    The values come from the profiler's aggregated ``top_values`` - a
    frequency table, NOT raw records. Values are stringified and truncated
    to a safe length; redaction happens in
    :mod:`ai.mapping.request` (it knows the destination payload rules).
    """
    if not profile:
        return []
    column = (profile.get("columns") or {}).get(column_name) or {}
    top_values = column.get("top_values") or []
    samples: list[str] = []
    for entry in top_values:
        if len(samples) >= limit:
            break
        if not isinstance(entry, (list, tuple)) or not entry:
            continue
        value = entry[0]
        if value is None:
            continue
        text = str(value)
        if len(text) > 120:
            text = text[:117] + "..."
        samples.append(text)
    return samples


def column_name_looks_sensitive(column_name: str) -> bool:
    """True when the column NAME suggests sensitive content.

    Conservative name-based heuristic (password, token, ssn, ...): samples
    of such columns are always redacted even when the values look harmless.
    """
    lowered = str(column_name).lower()
    return any(marker in lowered for marker in SENSITIVE_NAME_MARKERS)
