"""Deterministic data-quality checks and transparent quality metrics.

Every check takes a DataFrame and one normalized rule (see ``profiling.rules``)
and returns a structured, JSON-safe result. Checks NEVER modify the data -
they only count and explain. All results are deterministic: the same DataFrame
and the same rules always produce the same results.

Missing-value definitions used everywhere (documented in the README):

- null / NaN / None           -> ``Series.isna()``
- empty string ``""``         -> counted as missing by ``not_null``
- whitespace-only ``"   "``   -> counted as missing by ``not_null``

Stage handling: rules arrive already remapped for the pipeline stage being
checked (see ``profiling.rules.stage_rules``) - their ``column`` is the
column to check on the DataFrame at hand. When that column does not exist
in the dataset, the rule is reported as **skipped** (``passed=None``,
``skipped=True``): a missing column is a mapping problem, never a real
data-quality failure.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

import pandas as pd

# Basic syntactic e-mail validation: one '@', no whitespace, a dot in the
# domain. Deliberately permissive (no TLD list, no length limits beyond the
# obvious structure): this check only detects clearly malformed values.
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


# --------------------------------------------------------------------------- #
# Rule-type registry (extensible, deterministic)
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class RuleSpec:
    """Configuration contract of one rule type.

    ``required`` lists the configuration keys a rule of this type must
    provide; ``numeric_params`` keys must be numbers (bool excluded);
    ``choice_params`` keys must be one of the given values (for example the
    ``expected`` families of the ``data_type`` rule); ``string_list_params``
    keys must be non-empty lists of strings. The spec drives the local
    validation in :mod:`profiling.rules` - unknown types and missing or
    malformed parameters are rejected before any data is touched.
    """

    name: str
    required: tuple[str, ...] = ()
    numeric_params: tuple[str, ...] = ()
    choice_params: dict[str, tuple[str, ...]] = field(default_factory=dict)
    string_list_params: tuple[str, ...] = ()
    description: str = ""


#: Configuration contracts of every registered rule type, keyed by type name.
RULE_SPECS: dict[str, RuleSpec] = {}

#: Check implementations, keyed by rule type name (populated together with
#: the specs by :func:`register_rule_type`).
CHECK_FUNCTIONS: dict[str, Callable[[pd.DataFrame, dict], dict]] = {}


def register_rule_type(name: str, check: Callable[[pd.DataFrame, dict], dict],
                       *, required: tuple[str, ...] = (),
                       numeric_params: tuple[str, ...] = (),
                       choice_params: dict[str, tuple[str, ...]] | None = None,
                       string_list_params: tuple[str, ...] = (),
                       description: str = "") -> None:
    """Register one rule type: its configuration contract and its check.

    This is the extension point of the quality engine: a project (or test)
    can add a deterministic check without touching the engine. Registering
    the same name twice is a programming error and raises immediately.
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError("A rule type name must be a non-empty string.")
    if name in RULE_SPECS:
        raise ValueError(f"Rule type {name!r} is already registered.")
    if not callable(check):
        raise ValueError("The check of a rule type must be callable.")
    RULE_SPECS[name] = RuleSpec(
        name=name, required=tuple(required),
        numeric_params=tuple(numeric_params),
        choice_params=dict(choice_params or {}),
        string_list_params=tuple(string_list_params),
        description=description)
    CHECK_FUNCTIONS[name] = check


def rule_types() -> tuple[str, ...]:
    """All registered rule type names, sorted alphabetically."""
    return tuple(sorted(RULE_SPECS))


def rule_spec(name: str) -> RuleSpec | None:
    """The configuration contract of one rule type (None when unknown)."""
    return RULE_SPECS.get(name)


def _is_number(value: Any) -> bool:
    """True for int/float values; booleans are NEVER numbers here."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _missing_mask(series: pd.Series) -> pd.Series:
    """True for null/NaN, empty strings and whitespace-only strings.

    Non-string values (numbers, dates...) are only missing when they are
    actually null; they are never treated as blank.
    """
    is_blank = series.map(
        lambda value: isinstance(value, str) and not value.strip())
    return series.isna() | is_blank


def _result(rule: dict, affected: int, checked: int, passed: bool,
            explanation: str, **extra: Any) -> dict:
    """Build one structured check result (JSON-safe, no data values)."""
    return {
        "name": rule.get("name"),
        "type": rule.get("type"),
        "column": rule.get("column"),
        "severity": rule.get("severity", "error"),
        "affected": int(affected),
        "checked": int(checked),
        "passed": bool(passed),
        "explanation": explanation,
        **extra,
    }


def _error_result(rule: dict, explanation: str) -> dict:
    """A rule that could not be executed because of a rule defect.

    Used for example for an unknown rule type. The result keeps the
    configured severity and is marked as failed, so a caller can never
    mistake 'could not check' for 'checked and fine'.
    """
    return {
        "name": rule.get("name"),
        "type": rule.get("type"),
        "column": rule.get("column"),
        "severity": rule.get("severity", "error"),
        "affected": None,
        "checked": None,
        "passed": False,
        "explanation": explanation,
        "error": True,
    }


def _skipped_result(rule: dict, explanation: str) -> dict:
    """A rule that is not executable on THIS dataset - never a quality fail.

    Typical case: the rule's stage-mapped column does not exist in the
    dataset being checked (for example a source column that a rename
    transformation replaced). The result is reported transparently (with an
    explanation) but carries ``passed=None`` and ``skipped=True`` so callers
    can never mistake it for a real data-quality failure: it neither counts
    as failed nor makes ``quality-check`` exit non-zero.
    """
    return {
        "name": rule.get("name"),
        "type": rule.get("type"),
        "column": rule.get("column"),
        "severity": rule.get("severity", "error"),
        "affected": None,
        "checked": None,
        "passed": None,
        "explanation": explanation,
        "error": False,
        "skipped": True,
    }


def _column_missing_result(df: pd.DataFrame, rule: dict) -> dict:
    return _skipped_result(
        rule,
        f"Column '{rule.get('column')}' is not present in this dataset "
        f"(available columns: {', '.join(str(c) for c in df.columns) or 'none'}); "
        "the rule was NOT executed here and is not a data-quality failure. "
        "If a transformation renames or drops the column, map the stage "
        "explicitly: 'column' for the raw data, 'transformed_column' for "
        "the transformed output.")


def check_not_null(df: pd.DataFrame, rule: dict) -> dict:
    """Count null / NaN / empty-string / whitespace-only values."""
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    mask = _missing_mask(df[column])
    affected = int(mask.sum())
    checked = int(len(df))
    pct = round(affected / checked * 100, 2) if checked else None
    return _result(
        rule, affected, checked, affected == 0,
        f"{affected} of {checked} record(s) have a missing, empty or "
        f"whitespace-only value in '{column}'"
        + (f" ({pct}% of the dataset)." if pct is not None else "."),
        missing_pct=pct)


def check_unique(df: pd.DataFrame, rule: dict) -> dict:
    """Count duplicate values in one column (nulls are not duplicates)."""
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    values = df[column].dropna()
    checked = int(len(values))
    affected = int(values.duplicated(keep=False).sum())
    extra = int(values.duplicated().sum())
    groups = int(values.value_counts().gt(1).sum()) if checked else 0
    return _result(
        rule, affected, checked, affected == 0,
        f"'{column}': {affected} record(s) share a value that appears more "
        f"than once ({extra} extra record(s) in {groups} duplicated group(s)).",
        extra_records=extra, duplicate_groups=groups)


def check_email_format(df: pd.DataFrame, rule: dict) -> dict:
    """Basic syntactic e-mail validation (no mail server is ever contacted)."""
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    values = df[column].dropna()
    checked = int(len(values))
    strings = values[values.map(lambda v: isinstance(v, str))]
    missing_like = int(len(values) - len(strings))
    invalid_mask = ~strings.map(
        lambda v: bool(EMAIL_RE.match(str(v))))
    affected = int(invalid_mask.sum())
    return _result(
        rule, affected, checked, affected == 0,
        f"'{column}': {affected} of {checked} present value(s) do not look "
        f"like a valid e-mail address"
        + (f"; {missing_like} additional value(s) are non-text and were "
           "counted as invalid." if missing_like else
           ". Missing values are reported by the not_null check, not here."),
        non_string_values=missing_like)


def check_no_whitespace(df: pd.DataFrame, rule: dict) -> dict:
    """Count values with leading/trailing spaces or whitespace-only strings."""
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    values = df[column].dropna()
    strings = values[values.map(lambda v: isinstance(v, str))]
    affected = int((strings != strings.str.strip()).sum())
    whitespace_only = int((strings.str.strip() == "").sum())
    return _result(
        rule, affected, len(strings), affected == 0,
        f"'{column}': {affected} value(s) have leading/trailing whitespace or "
        f"contain only whitespace ({whitespace_only} whitespace-only).",
        whitespace_only=whitespace_only)


def check_allowed_values(df: pd.DataFrame, rule: dict) -> dict:
    """Count values outside the configured allowed set (exact comparison)."""
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    allowed = {str(v) for v in rule.get("values", [])}
    values = df[column].dropna()
    affected = int((~values.map(lambda v: str(v) in allowed)).sum())
    return _result(
        rule, affected, int(len(values)), affected == 0,
        f"'{column}': {affected} value(s) are outside the allowed set "
        f"({', '.join(sorted(allowed)) or 'empty'}). Values are compared "
        "exactly, without normalization.",
        values=sorted(allowed))


def check_minimum_value(df: pd.DataFrame, rule: dict) -> dict:
    """Count values below the configured numeric minimum.

    Present values that are NOT numeric cannot satisfy a numeric minimum:
    they are counted as affected too and reported separately (no silent
    casting, no attempt to interpret them). Missing values are the job of
    the ``not_null`` check and are excluded here.
    """
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    minimum = rule["minimum"]
    values = df[column].dropna()
    checked = int(len(values))
    numeric_mask = values.map(_is_number)
    numeric = values[numeric_mask]
    below = int((numeric < minimum).sum())
    non_numeric = int(checked - len(numeric))
    affected = below + non_numeric
    explanation = (
        f"'{column}': {below} value(s) are below the configured minimum "
        f"{minimum}"
        + (f"; {non_numeric} additional value(s) are not numeric and cannot "
           "satisfy a numeric minimum." if non_numeric else "."))
    return _result(rule, affected, checked, affected == 0, explanation,
                   below=below, non_numeric=non_numeric, minimum=minimum)


def check_maximum_value(df: pd.DataFrame, rule: dict) -> dict:
    """Count values above the configured numeric maximum (see minimum_value)."""
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    maximum = rule["maximum"]
    values = df[column].dropna()
    checked = int(len(values))
    numeric_mask = values.map(_is_number)
    numeric = values[numeric_mask]
    above = int((numeric > maximum).sum())
    non_numeric = int(checked - len(numeric))
    affected = above + non_numeric
    explanation = (
        f"'{column}': {above} value(s) are above the configured maximum "
        f"{maximum}"
        + (f"; {non_numeric} additional value(s) are not numeric and cannot "
           "satisfy a numeric maximum." if non_numeric else "."))
    return _result(rule, affected, checked, affected == 0, explanation,
                   above=above, non_numeric=non_numeric, maximum=maximum)


# Generic data-type families of the ``data_type`` rule. The families are
# deliberately coarse and language-level (Python/pandas value types): every
# destination has its OWN type system, and this check never assumes that a
# family maps 1:1 to a destination column type.
DATA_TYPE_FAMILIES = ("text", "numeric", "integer", "boolean", "datetime")

_TYPE_MATCHERS = {
    "text": lambda v: isinstance(v, str),
    "numeric": _is_number,
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "boolean": lambda v: isinstance(v, bool),
    "datetime": lambda v: isinstance(v, (datetime, pd.Timestamp)),
}


def check_data_type(df: pd.DataFrame, rule: dict) -> dict:
    """Count present values whose value type is incompatible with a family.

    The check inspects the PYTHON value type of every present (non-null)
    value - it never casts and never interprets string content: a column of
    strings that LOOK numeric is a text column here (CSV extraction behaves
    the same way). Mixed columns report the observed value types.
    """
    column = rule["column"]
    if column not in df.columns:
        return _column_missing_result(df, rule)
    expected = rule["expected"]
    matcher = _TYPE_MATCHERS[expected]
    values = df[column].dropna()
    checked = int(len(values))
    bad = values[~values.map(matcher)]
    affected = int(len(bad))
    observed = dict(sorted(Counter(type(v).__name__ for v in bad).items()))
    explanation = (
        f"'{column}': {affected} of {checked} present value(s) are not "
        f"{expected} value(s)"
        + (f" (observed value types: {', '.join(f'{k}: {n}' for k, n in observed.items())})."
           if observed else "."))
    return _result(rule, affected, checked, affected == 0, explanation,
                   expected=expected, observed_types=observed)


def check_duplicate_rows(df: pd.DataFrame, rule: dict) -> dict:
    """Count records that belong to a group of fully duplicated rows.

    Counting convention (documented in the README): 'affected' counts EVERY
    record of a duplicated group, INCLUDING the first occurrence of each
    group; 'extra_records' counts the records beyond the first occurrence.
    Nothing is ever removed by this check.
    """
    checked = int(len(df))
    affected = int(df.duplicated(keep=False).sum()) if checked else 0
    extra = int(df.duplicated().sum()) if checked else 0
    explanation = (
        f"{affected} record(s) belong to a group of fully duplicated rows "
        f"({extra} record(s) beyond the first occurrence of each group; the "
        "first occurrence IS included in the affected count). "
        "Nothing was removed.")
    return _result(rule, affected, checked, affected == 0, explanation,
                   extra_records=extra)


# Built-in rule registry. The registration order is irrelevant: validation
# and reporting sort names alphabetically; execution follows config order.
register_rule_type(
    "not_null", check_not_null, required=("column",),
    description="Counts null/NaN, empty-string and whitespace-only values.")
register_rule_type(
    "unique", check_unique, required=("column",),
    description="Counts duplicate values within one column (nulls excluded).")
register_rule_type(
    "email_format", check_email_format, required=("column",),
    description="Deterministic syntactic e-mail validation (no SMTP, no DNS).")
register_rule_type(
    "no_whitespace", check_no_whitespace, required=("column",),
    description="Counts leading/trailing whitespace and whitespace-only "
                "values.")
register_rule_type(
    "allowed_values", check_allowed_values, required=("column", "values"),
    string_list_params=("values",),
    description="Counts values outside a configured set (exact comparison).")
register_rule_type(
    "minimum_value", check_minimum_value, required=("column", "minimum"),
    numeric_params=("minimum",),
    description="Counts values below a configured numeric minimum.")
register_rule_type(
    "maximum_value", check_maximum_value, required=("column", "maximum"),
    numeric_params=("maximum",),
    description="Counts values above a configured numeric maximum.")
register_rule_type(
    "data_type", check_data_type, required=("column", "expected"),
    choice_params={"expected": DATA_TYPE_FAMILIES},
    description="Counts values whose value type is incompatible with a "
                "generic family (text, numeric, integer, boolean, datetime).")
register_rule_type(
    "duplicate_rows", check_duplicate_rows,
    description="Counts records belonging to a group of fully duplicated "
                "rows (whole-dataset check, no column needed).")


def run_quality_checks(df: pd.DataFrame, rules: list[dict]) -> list[dict]:
    """Execute every configured rule against the DataFrame, in config order."""
    results = []
    for rule in rules:
        function = CHECK_FUNCTIONS.get(rule.get("type"))
        if function is None:  # guarded by validate_config, kept for safety
            results.append(_error_result(
                rule, f"Unknown rule type {rule.get('type')!r}."))
            continue
        results.append(function(df, rule))
    return results


def _bound_violation_mask(series: pd.Series, bound: float,
                          compare: Callable[[Any, float], bool]) -> pd.Series:
    """Violation mask of a numeric bound: non-numeric present values violate.

    Missing values (null/NaN) never violate here - the ``not_null`` check
    owns missing-value reporting; this keeps the per-record masks consistent
    with the aggregate checks.
    """

    def violates(value: Any) -> bool:
        if value is None:
            return False
        if isinstance(value, float) and math.isnan(value):
            return False
        return (not _is_number(value)) or bool(compare(value, bound))

    return series.map(violates)


def _violation_mask(df: pd.DataFrame, rule: dict) -> pd.Series | None:
    """Per-record violation mask of one rule (None when not executable)."""
    rule_type = rule.get("type")
    if rule_type == "duplicate_rows":
        return pd.Series(df.duplicated(keep=False), index=df.index)
    column = rule.get("column")
    if column not in df.columns:
        return None
    if rule_type == "not_null":
        return _missing_mask(df[column])
    if rule_type == "unique":
        values = df[column]
        return values.duplicated(keep=False) & values.notna()
    if rule_type == "email_format":
        strings = df[column].dropna()
        invalid = ~strings.map(lambda v: isinstance(v, str)
                               and bool(EMAIL_RE.match(str(v))))
        return pd.Series(invalid, index=strings.index).reindex(df.index,
                                                               fill_value=False)
    if rule_type == "no_whitespace":
        strings = df[column].dropna()
        bad = strings[strings.map(lambda v: isinstance(v, str))]
        mask = bad.map(lambda v: str(v) != str(v).strip())
        return pd.Series(mask, index=bad.index).reindex(df.index,
                                                        fill_value=False)
    if rule_type == "allowed_values":
        allowed = {str(v) for v in rule.get("values", [])}
        values = df[column].dropna()
        bad = ~values.map(lambda v: str(v) in allowed)
        return pd.Series(bad, index=values.index).reindex(df.index,
                                                          fill_value=False)
    if rule_type == "minimum_value":
        return _bound_violation_mask(df[column], rule["minimum"],
                                     lambda v, bound: v < bound)
    if rule_type == "maximum_value":
        return _bound_violation_mask(df[column], rule["maximum"],
                                     lambda v, bound: v > bound)
    if rule_type == "data_type":
        matcher = _TYPE_MATCHERS.get(rule.get("expected"))
        if matcher is None:
            return None
        values = df[column]
        return values.notna() & ~values.map(matcher)
    return None


def compute_quality_metrics(df: pd.DataFrame, results: list[dict],
                            rules: list[dict] | None = None,
                            duplicate_keys: list[dict] | None = None) -> dict:
    """Transparent quality metrics - reported separately, never merged.

    - completeness    : non-missing cells / total cells * 100 (None for an
                        empty dataset).
    - duplicate_rate  : fully duplicated rows / total rows * 100. The applied
                        definition is stated in the result.
    - validation_rate : records violating no configured rule / total records
                        * 100 (rules that could not run are excluded; rules
                        of every severity count, since all of them describe
                        data problems).
    """
    rows = int(len(df))
    total_cells = rows * int(df.shape[1])
    missing_cells = int(df.isna().to_numpy().sum())
    duplicate_rows = int(df.duplicated().sum()) if rows else 0

    key_rates = []
    for key in duplicate_keys or []:
        columns = list(key.get("columns", []))
        if not columns or any(c not in df.columns for c in columns):
            continue
        subset = df[columns]
        involved = int(subset.duplicated(keep=False).sum())
        key_rates.append({
            "name": key.get("name"),
            "columns": columns,
            "duplicate_records": involved,
            "rate_pct": (round(involved / rows * 100, 2) if rows else None),
        })

    violated = pd.Series(False, index=df.index)
    executable = 0
    for rule in (rules if rules is not None else _rules_of(results)):
        mask = _violation_mask(df, rule)
        if mask is None:
            continue
        executable += 1
        violated = violated | mask
    passing = int((~violated).sum()) if rows else 0

    failed = [r for r in results
              if not r.get("error") and r.get("passed") is False]
    errored = [r for r in results if r.get("error")]
    skipped = [r for r in results if r.get("skipped")]
    return {
        "completeness_pct": (round((total_cells - missing_cells)
                                   / total_cells * 100, 2)
                             if total_cells else None),
        "duplicate_rate_pct": (round(duplicate_rows / rows * 100, 2)
                               if rows else None),
        "duplicate_rate_definition": ("fully duplicated rows / total rows"
                                      if rows else "empty dataset"),
        "key_duplicate_rates": key_rates,
        "validation_rate_pct": (round(passing / rows * 100, 2)
                                if rows and executable else None),
        "validation_rate_definition": (
            "records violating no configured rule / total records"
            if executable else "no executable rule configured"),
        "rules_total": len(results),
        "rules_passed": len(results) - len(failed) - len(errored)
        - len(skipped),
        "rules_failed": len(failed),
        "rules_error": len(errored),
        "rules_skipped": len(skipped),
        "rules_failed_error_severity": len(
            [r for r in failed if r.get("severity") == "error"]),
    }


def _rules_of(results: list[dict]) -> list[dict]:
    """Rebuild minimal rule dicts from results (metrics fallback only)."""
    return [{"name": r.get("name"), "type": r.get("type"),
             "column": r.get("column"), "severity": r.get("severity"),
             **({"values": r.get("values")} if r.get("values") else {})}
            for r in results]


def failed_error_rules(results: list[dict]) -> list[dict]:
    """Error-severity results that really failed (never skipped rules).

    A rule whose column is not available in the checked dataset is skipped,
    not failed: it does not make ``quality-check`` exit non-zero.
    """
    failed = []
    for result in results:
        if result.get("severity") != "error":
            continue
        if result.get("error") or result.get("passed") is False:
            failed.append(result)
    return failed
