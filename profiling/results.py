"""Structured quality results: lightweight dataclasses over the check dicts.

The check engine (:func:`profiling.quality.run_quality_checks`) returns plain
JSON-safe dictionaries - the format every existing consumer (CLI, Streamlit,
profile reports) relies on. This module ADDS a structured, serializable model
layer on top of those dictionaries, so programmatic consumers (and the future
AI Data Quality Assistant) get typed results without any second quality
calculation:

- :class:`RuleResult` - the structured result of ONE evaluated rule, with an
  optional list of safe record references (positional row indexes, capped -
  never the record values themselves);
- :class:`DatasetQuality` - the results and metrics of ONE checked dataset;
- :class:`QualityReport` - the quality results of a whole pipeline run.

Every model converts back to plain dictionaries with ``to_dict()`` and can be
rebuilt from dictionaries with ``from_dict()``, so results stay serializable
end to end. Nothing here evaluates rules itself - it only structures what the
deterministic engine already produced.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from profiling.quality import _violation_mask  # engine-internal, shared

# Maximum number of affected record references kept in one result. References
# are POSITION indexes into the checked dataset - no values, no personal data.
MAX_RECORD_REFERENCES = 20


@dataclass
class RuleResult:
    """Structured result of one evaluated quality rule."""

    name: str | None
    type: str | None
    column: str | None
    severity: str
    affected: int | None
    checked: int | None
    passed: bool | None
    explanation: str
    dataset: str | None = None
    stage: str | None = None
    error: bool = False
    skipped: bool = False
    record_references: list[int] | None = None
    references_truncated: bool = False
    details: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, result: dict, *, dataset: str | None = None,
                  stage: str | None = None) -> "RuleResult":
        """Build a model from one engine result dictionary.

        Known keys become fields; every other key (the type-specific extras
        such as ``missing_pct`` or ``extra_records``) is kept in ``details``
        so no information is lost.
        """
        known = {"name", "type", "column", "severity", "affected", "checked",
                 "passed", "explanation", "dataset", "stage", "error",
                 "skipped", "record_references", "references_truncated"}
        details = {key: value for key, value in result.items()
                   if key not in known}
        return cls(
            name=result.get("name"), type=result.get("type"),
            column=result.get("column"), severity=result.get("severity",
                                                             "error"),
            affected=result.get("affected"), checked=result.get("checked"),
            passed=result.get("passed"),
            explanation=str(result.get("explanation", "")),
            dataset=result.get("dataset") or dataset,
            stage=result.get("stage") or stage,
            error=bool(result.get("error")), skipped=bool(result.get("skipped")),
            record_references=result.get("record_references"),
            references_truncated=bool(result.get("references_truncated")),
            details=details)

    def to_dict(self) -> dict:
        """The engine-compatible dictionary (extras flattened, JSON-safe)."""
        result: dict[str, Any] = {
            "name": self.name, "type": self.type, "column": self.column,
            "severity": self.severity, "affected": self.affected,
            "checked": self.checked, "passed": self.passed,
            "explanation": self.explanation}
        result.update(self.details)
        if self.error:
            result["error"] = True
        if self.skipped:
            result["skipped"] = True
        if self.dataset is not None:
            result["dataset"] = self.dataset
        if self.stage is not None:
            result["stage"] = self.stage
        if self.record_references is not None:
            result["record_references"] = list(self.record_references)
            if self.references_truncated:
                result["references_truncated"] = True
        return result


def build_rule_results(results: list[dict], data: pd.DataFrame | None = None,
                       rules: list[dict] | None = None, *,
                       dataset: str | None = None,
                       stage: str | None = None,
                       reference_limit: int = MAX_RECORD_REFERENCES,
                       include_references: bool = True) -> list[RuleResult]:
    """Convert engine result dictionaries into :class:`RuleResult` models.

    When ``data`` and ``rules`` are given, every executable rule also gets
    SAFE record references: the positional indexes of its affected records,
    capped at ``reference_limit`` (and flagged when capped). References point
    into the dataset that was checked; no record VALUES are copied, so the
    structured results never expose personal data.
    """
    rule_by_name = {(rule.get("name") or ""): rule for rule in rules or []}
    models: list[RuleResult] = []
    for result in results:
        model = RuleResult.from_dict(result, dataset=dataset, stage=stage)
        if include_references and data is not None and not model.error \
                and not model.skipped and model.passed is not None:
            rule = rule_by_name.get(model.name or "")
            if rule is not None:
                mask = _violation_mask(data, rule)
                if mask is not None:
                    flags = mask.to_numpy(dtype=bool, na_value=False)
                    positions = [int(position) for position in
                                 np.nonzero(flags)[0]]
                    model.record_references = positions[:reference_limit]
                    model.references_truncated = \
                        len(positions) > reference_limit
        models.append(model)
    return models


@dataclass
class DatasetQuality:
    """Quality results and metrics of ONE checked dataset."""

    dataset: str
    stage: str
    rows: int
    columns: int
    results: list[RuleResult] = field(default_factory=list)
    metrics: dict[str, Any] | None = None
    duration_s: float | None = None

    def to_dict(self) -> dict:
        result: dict[str, Any] = {
            "dataset": self.dataset, "stage": self.stage,
            "rows": self.rows, "columns": self.columns,
            "results": [item.to_dict() for item in self.results]}
        if self.metrics is not None:
            result["metrics"] = self.metrics
        if self.duration_s is not None:
            result["duration_s"] = self.duration_s
        return result

    @classmethod
    def from_dict(cls, payload: dict) -> "DatasetQuality":
        return cls(
            dataset=payload.get("dataset", ""), stage=payload.get("stage", ""),
            rows=int(payload.get("rows") or 0),
            columns=int(payload.get("columns") or 0),
            results=[RuleResult.from_dict(item) for item in
                     payload.get("results", [])],
            metrics=payload.get("metrics"),
            duration_s=payload.get("duration_s"))


@dataclass
class QualityReport:
    """Quality results of a whole pipeline (one or more checked datasets)."""

    pipeline: str
    generated_at: str
    execution_mode: str
    datasets: list[DatasetQuality] = field(default_factory=list)
    duration_s: float | None = None

    def to_dict(self) -> dict:
        result: dict[str, Any] = {
            "pipeline": self.pipeline, "generated_at": self.generated_at,
            "execution_mode": self.execution_mode,
            "datasets": [item.to_dict() for item in self.datasets]}
        if self.duration_s is not None:
            result["duration_s"] = self.duration_s
        return result

    @classmethod
    def from_dict(cls, payload: dict) -> "QualityReport":
        return cls(
            pipeline=payload.get("pipeline", ""),
            generated_at=payload.get("generated_at", ""),
            execution_mode=payload.get("execution_mode", "report_only"),
            datasets=[DatasetQuality.from_dict(item) for item in
                      payload.get("datasets", [])],
            duration_s=payload.get("duration_s"))


def build_dataset_quality(dataset: str, stage: str, data: pd.DataFrame,
                          results: list[dict], metrics: dict | None,
                          *, duration_s: float | None = None,
                          rules: list[dict] | None = None,
                          include_references: bool = True) -> DatasetQuality:
    """One checked dataset's structured quality (results + metrics)."""
    return DatasetQuality(
        dataset=dataset, stage=stage, rows=int(len(data)),
        columns=int(data.shape[1]),
        results=build_rule_results(
            results, data, rules, dataset=dataset, stage=stage,
            include_references=include_references),
        metrics=metrics, duration_s=duration_s)
