"""Unit tests of the profiling engine (Phase 2) - pure pandas, no database.

The engine is deterministic and read-only: the tests also verify that the
input DataFrame is never mutated.
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from profiling import (compare_profiles, dataset_statistics, profile_dataframe)  # noqa: E402
from profiling.statistics import duplicate_statistics  # noqa: E402


# --------------------------------------------------------------------------- #
# General profiling
# --------------------------------------------------------------------------- #


def test_empty_dataframe_is_profiled_safely():
    profile = profile_dataframe(pd.DataFrame())
    stats = profile["dataset"]
    assert stats["rows"] == 0
    assert stats["columns"] == 0
    assert stats["missing_cells"] == 0
    assert stats["cell_completeness_pct"] is None
    assert profile["columns"] == {}
    assert profile["issues"] == []


def test_normal_dataframe_dataset_statistics():
    df = pd.DataFrame({
        "a": [1, 2, 3],
        "b": ["x", "y", None],
        "c": [None, None, None],
    })
    stats = dataset_statistics(df)
    assert stats["rows"] == 3
    assert stats["columns"] == 3
    assert stats["missing_cells"] == 4          # b has 1, c has 3
    assert stats["columns_with_missing"] == 2
    assert stats["empty_rows"] == 0
    assert stats["duplicate_rows"] == 0
    assert stats["cell_completeness_pct"] == 55.56


def test_numeric_column_statistics():
    df = pd.DataFrame({"n": [1.0, 2.0, 3.0, 4.0]})
    column = profile_dataframe(df)["columns"]["n"]
    assert column["kind"] == "numeric"
    assert column["min"] == 1.0
    assert column["max"] == 4.0
    assert column["mean"] == 2.5
    assert column["median"] == 2.5
    assert column["std"] == pytest.approx(1.291, abs=0.01)


def test_integer_column_statistics():
    column = profile_dataframe(pd.DataFrame({"n": [5, 7]}))["columns"]["n"]
    assert column["kind"] == "numeric"
    assert column["min"] == 5.0 and column["max"] == 7.0


def test_text_column_statistics():
    df = pd.DataFrame({"t": ["Ali", "  Bob ", "", "   ", None]})
    column = profile_dataframe(df)["columns"]["t"]
    assert column["kind"] == "text"
    assert column["min_length"] == 0            # the empty string is a string
    assert column["max_length"] == 6            # "  Bob " keeps its spaces
    assert column["empty_string_count"] == 1
    assert column["whitespace_only_count"] == 1
    # value != value.strip() is true for the whitespace-only string too.
    assert column["leading_trailing_whitespace_count"] == 2
    assert column["missing"] == 1               # null only, blanks are not null


def test_mixed_type_column_is_reported_not_crashing():
    df = pd.DataFrame({"m": ["text", 42, None, 3.5]})
    column = profile_dataframe(df)["columns"]["m"]
    assert column["kind"] == "text"
    assert column["mixed_types"] == ["float", "int", "str"]
    assert column["non_string_count"] == 2
    assert column["min_length"] == 4            # 'text'


def test_all_null_column_is_handled():
    column = profile_dataframe(pd.DataFrame({"x": [None, None]}))["columns"]["x"]
    assert column["missing"] == 2
    assert column["non_null"] == 0
    assert column["unique"] == 0
    assert column["unique_pct"] is None
    assert column["missing_pct"] == 100.0
    assert column["categorical_like"] is False


def test_datetime_and_boolean_columns():
    df = pd.DataFrame({
        "d": pd.to_datetime(["2026-01-01", "2026-06-15", "2026-03-03"]),
        "flag": [True, False, True],
    })
    columns = profile_dataframe(df)["columns"]
    assert columns["d"]["kind"] == "datetime"
    assert columns["d"]["min"] == "2026-01-01 00:00:00"
    assert columns["flag"]["kind"] == "boolean"
    assert columns["flag"]["top_values"] == [["True", 2], ["False", 1]]


def test_categorical_like_top_values_and_inconsistencies():
    df = pd.DataFrame({"ville": ["Paris", "Paris", "paris", "PARIS",
                                 "Paris ", "Nice"]})
    column = profile_dataframe(df)["columns"]["ville"]
    assert column["categorical_like"] is True
    assert ("Paris", 2) in [(v, c) for v, c in column["top_values"]]
    issues = profile_dataframe(df)["issues"]
    categorical = [i for i in issues
                   if i["category"] == "categorical_inconsistency"]
    assert len(categorical) == 1
    assert categorical[0]["column"] == "ville"
    assert categorical[0]["severity"] == "info"


def test_high_cardinality_column_has_no_top_values():
    df = pd.DataFrame({"email": [f"user{i}@example.com" for i in range(30)]})
    column = profile_dataframe(df)["columns"]["email"]
    assert column["categorical_like"] is False
    assert "top_values" not in column


def test_profile_never_mutates_input():
    df = pd.DataFrame({"a": [" Paris ", "Paris", None]})
    snapshot = df.copy(deep=True)
    profile_dataframe(df)
    pd.testing.assert_frame_equal(df, snapshot)


# --------------------------------------------------------------------------- #
# Duplicates
# --------------------------------------------------------------------------- #


def test_duplicate_rows_detection():
    df = pd.DataFrame({"a": [1, 1, 2], "b": ["x", "x", "y"]})
    stats = dataset_statistics(df)
    assert stats["duplicate_rows"] == 1          # extra copy only
    assert stats["duplicate_records"] == 2       # both rows of the group


def test_duplicate_key_statistics_full_row_and_configured_keys():
    df = pd.DataFrame({"id": [1, 1, 2], "ville": ["Paris", "Lyon", "Nice"]})
    duplicates = duplicate_statistics(df, [
        {"columns": ["id"], "name": "duplicate_client_ids"},
        {"columns": ["id", "ville"], "name": "composite_key"},
        {"columns": ["missing_col"], "name": "broken_key"},
    ])
    assert duplicates["duplicate_rows"] == 0     # rows are not fully equal
    assert duplicates["keys"][0]["duplicate_records"] == 2
    assert duplicates["keys"][0]["extra_records"] == 1
    assert duplicates["keys"][1]["duplicate_records"] == 0
    assert "not present" in duplicates["keys"][2]["error"]


def test_composite_duplicate_keys_on_real_combination():
    df = pd.DataFrame({
        "id": [1, 1, 2],
        "ville": ["Paris", "Paris", "Paris"],
    })
    duplicates = duplicate_statistics(df, [
        {"columns": ["id", "ville"], "name": "id_ville"}])
    assert duplicates["keys"][0]["duplicate_records"] == 2
    assert duplicates["keys"][0]["extra_records"] == 1


# --------------------------------------------------------------------------- #
# Missing-value signals
# --------------------------------------------------------------------------- #


def test_missing_and_blank_are_reported_separately():
    df = pd.DataFrame({"t": [None, "", "   ", "ok"]})
    issues = profile_dataframe(df)["issues"]
    missing = [i for i in issues if i["category"] == "missing_values"]
    # One issue for the null value, one for blank strings (empty + spaces).
    assert len(missing) == 2
    counts = sorted(i["count"] for i in missing)
    assert counts == [1, 2]


# --------------------------------------------------------------------------- #
# Before / after comparison
# --------------------------------------------------------------------------- #


def _raw_frame() -> pd.DataFrame:
    return pd.DataFrame({
        "id": [1, 2, 2],
        "email": [" a@x.com ", "A@X.COM", None],
        "ville": ["Paris", " paris", "PARIS"],
    })


def test_comparison_reports_actual_changes():
    raw = _raw_frame()
    before = profile_dataframe(raw)
    cleaned = raw.copy()
    cleaned["email"] = cleaned["email"].str.strip().str.lower()
    cleaned["ville"] = cleaned["ville"].str.strip().str.lower().str.title()
    cleaned = cleaned.drop_duplicates(subset=["id"])
    after = profile_dataframe(cleaned)

    comparison = compare_profiles(before, after)
    rows = {row["metric"]: row for row in comparison["rows"]}
    assert rows["Records"]["before"] == 3
    assert rows["Records"]["after"] == 2
    assert rows["Records"]["change"] == -1
    # The deduplication dropped the row carrying the null e-mail (id=2,
    # second occurrence): the transformed data has no missing cell left.
    assert rows["Missing cells"]["before"] == 1
    assert rows["Missing cells"]["after"] == 0
    assert rows["Missing cells"]["change"] == -1
    assert rows["Duplicate rows"]["before"] == 0
    assert rows["Duplicate rows"]["after"] == 0


def test_comparison_does_not_assume_improvements():
    # A transformation can also make metrics worse - the comparison reports
    # the actual direction, never a fabricated improvement.
    raw = _raw_frame()
    before = profile_dataframe(raw)
    worse = raw.copy()
    worse.loc[0, "ville"] = None               # a transformation added a hole
    after = profile_dataframe(worse)
    rows = {row["metric"]: row for row in compare_profiles(before, after)["rows"]}
    assert rows["Missing cells"]["change"] == 1


def test_comparison_includes_rule_states():
    rules = [{"name": "r", "type": "no_whitespace", "column": "email",
              "severity": "warning"}]
    raw = _raw_frame()
    before = profile_dataframe(raw, quality_rules=rules)
    cleaned = raw.copy()
    cleaned["email"] = cleaned["email"].str.strip()
    after = profile_dataframe(cleaned, quality_rules=rules)
    comparison = compare_profiles(before, after)
    rule_row = comparison["rules"][0]
    assert rule_row["rule"] == "r"
    assert "failed" in rule_row["before"]
    assert rule_row["after"] == "passed"


# --------------------------------------------------------------------------- #
# Robustness
# --------------------------------------------------------------------------- #


def test_profile_survives_numpy_and_pandas_types():
    df = pd.DataFrame({
        "t": pd.to_datetime(["2026-01-01 10:00:00"]),
        "n": np.array([np.nan]),
        "i": pd.array([5], dtype="Int64"),
    })
    profile = profile_dataframe(df)   # must not raise
    assert profile["dataset"]["rows"] == 1


# --------------------------------------------------------------------------- #
# Stage-aware quality rules and the comparison
# --------------------------------------------------------------------------- #


def test_comparison_marks_a_skipped_rule_as_skipped():
    """A rule whose column exists only in one stage is 'skipped' in the
    before/after comparison - never reported as a data failure."""
    rule = {"name": "clean", "type": "no_whitespace", "column": "nom_complet",
            "severity": "warning"}
    before = profile_dataframe(pd.DataFrame({"nom": [" Ali "]}), [rule])
    after = profile_dataframe(pd.DataFrame({"nom_complet": ["Ali"]}), [rule])

    assert before["quality"]["results"][0]["skipped"] is True
    assert after["quality"]["results"][0]["passed"] is True

    rules_rows = {row["rule"]: row
                  for row in compare_profiles(before, after)["rules"]}
    assert rules_rows["clean"]["before"] == "skipped (column not available)"
    assert rules_rows["clean"]["after"] == "passed"
