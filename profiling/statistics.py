"""Dataset- and column-level statistics for the SmartETL profiling engine.

This module is a pure-pandas library: it takes DataFrames in and returns plain
Python dictionaries out. It never touches databases, files, Streamlit or the
network, and it NEVER mutates the DataFrame it is given.

All definitions are deterministic and documented in the README:

- ``missing``      : cells that are null/NaN/None (``DataFrame.isna()``).
- ``blank``        : strings that are empty or contain only whitespace
                     (reported separately - they are NOT null values).
- ``duplicate row``: a row identical to an earlier row (``duplicated()``).
"""

from __future__ import annotations

from collections import Counter
from typing import Any

import numpy as np
import pandas as pd
from pandas.api.types import (is_bool_dtype, is_datetime64_any_dtype,
                              is_numeric_dtype)

# A text column with at most this many distinct values is treated as
# "categorical-like" and its most frequent values are reported.
CATEGORICAL_MAX_UNIQUE = 20
# How many of the most frequent values to keep, and how long a value may be.
MAX_TOP_VALUES = 5
MAX_VALUE_LENGTH = 40


def _ratio(numerator: int, denominator: int) -> float | None:
    """Percentage ``numerator / denominator * 100`` or None when undefined."""
    if denominator == 0:
        return None
    return round(numerator / denominator * 100, 2)


def _clean_float(value: Any) -> float | None:
    """Convert a numpy/pandas number to a plain float, NaN becomes None."""
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if np.isnan(number) or np.isinf(number):
        return None
    return round(number, 4)


def dataset_statistics(df: pd.DataFrame) -> dict:
    """General statistics of the whole dataset (no column detail)."""
    rows = int(len(df))
    columns = int(df.shape[1])
    missing_cells = int(df.isna().to_numpy().sum())
    return {
        "rows": rows,
        "columns": columns,
        "empty_rows": int(df.isna().all(axis=1).sum()),
        "duplicate_rows": int(df.duplicated().sum()),
        # All records that belong to a duplicated group (keep='false').
        "duplicate_records": int(df.duplicated(keep=False).sum()),
        "columns_with_missing": int((df.isna().sum() > 0).sum()),
        "missing_cells": missing_cells,
        "cell_completeness_pct": _ratio(rows * columns - missing_cells,
                                        rows * columns),
    }


def _text_statistics(values: pd.Series) -> dict:
    """Statistics over the string values of one column (object dtype).

    Values that are not ``str`` instances do not crash the profiler: they are
    reported as suspected mixed types and skipped by the text statistics.
    """
    str_mask = values.map(lambda v: isinstance(v, str))
    strings = values[str_mask].map(lambda v: str(v))
    lengths = strings.map(len) if len(strings) else pd.Series(dtype="int64")

    type_counts = Counter(type(v).__name__ for v in values)
    mixed_types = (sorted(type_counts) if len(type_counts) > 1 else [])

    return {
        "min_length": int(lengths.min()) if len(lengths) else None,
        "max_length": int(lengths.max()) if len(lengths) else None,
        "avg_length": _clean_float(lengths.mean()) if len(lengths) else None,
        "empty_string_count": int((strings == "").sum()),
        # Strings made only of whitespace (excluding the empty string).
        "whitespace_only_count": int(((strings.str.strip() == "")
                                      & (strings != "")).sum()),
        # Strings with leading or trailing whitespace.
        "leading_trailing_whitespace_count": int(
            (strings != strings.str.strip()).sum()),
        "non_string_count": int((~str_mask).sum()),
        "mixed_types": mixed_types,
    }


def _top_values(values: pd.Series) -> list[list]:
    """The most frequent values of a categorical-like column.

    Values are truncated and returned as ``[value, count]`` pairs so reports
    stay readable and never expose whole records.
    """
    counts = values.value_counts().head(MAX_TOP_VALUES)
    return [[str(value)[:MAX_VALUE_LENGTH], int(count)]
            for value, count in counts.items()]


def _column_inconsistencies(values: pd.Series) -> list[dict] | None:
    """Categorical formatting inconsistencies (e.g. Paris / paris / PARIS).

    Deterministic grouping: values that share the same ``strip().lower()``
    normal form but are written differently. Nothing is merged or modified -
    this is a report for human review.
    """
    strings = values[values.map(lambda v: isinstance(v, str))]
    if strings.empty:
        return None
    groups: dict[str, set[str]] = {}
    for raw in strings:
        groups.setdefault(str(raw).strip().lower(), set()).add(str(raw))
    inconsistent = {key: sorted(variants) for key, variants in groups.items()
                    if len(variants) > 1}
    if not inconsistent:
        return None
    affected = sum(len(variants) for variants in inconsistent.values())
    return [{
        "affected_values": affected,
        "groups": [{"normal_form": key, "variants": variants}
                   for key, variants in sorted(inconsistent.items())],
    }]


def column_statistics(df: pd.DataFrame) -> dict[str, dict]:
    """Per-column statistics, keyed by column name (column order kept)."""
    return {str(name): _profile_column(df[name]) for name in df.columns}


def _profile_column(series: pd.Series) -> dict:
    """Statistics of a single column. Handles empty and all-null columns."""
    rows = int(len(series))
    non_null_values = series.dropna()
    non_null = int(len(non_null_values))
    unique = int(series.nunique(dropna=True))

    profile: dict[str, Any] = {
        "name": str(series.name),
        "dtype": str(series.dtype),
        "non_null": non_null,
        "missing": rows - non_null,
        "missing_pct": _ratio(rows - non_null, rows),
        "unique": unique,
        "unique_pct": _ratio(unique, non_null),
        "has_duplicates": unique < non_null,
    }

    if is_bool_dtype(series):
        profile["kind"] = "boolean"
        profile["top_values"] = _top_values(non_null_values)
        return profile

    if is_datetime64_any_dtype(series):
        profile["kind"] = "datetime"
        if non_null:
            profile["min"] = str(series.min())
            profile["max"] = str(series.max())
        return profile

    if is_numeric_dtype(series):
        profile["kind"] = "numeric"
        if non_null:
            profile.update({
                "min": _clean_float(series.min()),
                "max": _clean_float(series.max()),
                "mean": _clean_float(series.mean()),
                "median": _clean_float(series.median()),
                "std": _clean_float(series.std()),
            })
        return profile

    # Everything object-like (plain Python objects, mixed content, strings
    # read from CSV...) is treated as text and profiled safely.
    profile["kind"] = "text"
    profile.update(_text_statistics(non_null_values))
    if non_null and unique <= CATEGORICAL_MAX_UNIQUE:
        profile["categorical_like"] = True
        profile["top_values"] = _top_values(non_null_values)
        profile["inconsistencies"] = _column_inconsistencies(non_null_values)
    else:
        profile["categorical_like"] = False
    return profile


def duplicate_statistics(df: pd.DataFrame,
                         duplicate_keys: list[dict] | None = None) -> dict:
    """Duplicate overview plus the configured key-combination duplicates.

    ``duplicate_keys`` comes from the optional ``quality.duplicate_keys``
    section; each entry is ``{"columns": [...], "name": "..."}``.
    """
    duplicate_rows = int(df.duplicated().sum())
    duplicate_records = int(df.duplicated(keep=False).sum())
    result = {
        "duplicate_rows": duplicate_rows,
        "duplicate_records": duplicate_records,
        "duplicate_row_rate_pct": _ratio(duplicate_rows, len(df)),
        "keys": [],
    }
    for key in duplicate_keys or []:
        columns = list(key.get("columns", []))
        entry: dict[str, Any] = {"name": key.get("name"), "columns": columns}
        missing = [c for c in columns if c not in df.columns]
        if missing:
            entry["error"] = ("column(s) not present in this dataset: "
                              + ", ".join(missing))
        elif columns:
            subset = df[columns]
            entry["duplicate_records"] = int(subset.duplicated(keep=False).sum())
            entry["extra_records"] = int(subset.duplicated().sum())
            entry["rate_pct"] = _ratio(entry["duplicate_records"], len(df))
        result["keys"].append(entry)
    return result
