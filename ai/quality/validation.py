"""Deterministic validation of AI quality analyses (Phase 4.3).

After the model answers, SmartETL re-checks EVERYTHING locally. The AI
never overrides deterministic validation and never supplies the facts:

- every finding must reference a rule of the REAL deterministic report
  (matched by rule name; a mismatching column is rejected) - a fabricated
  finding is rejected with an error and never displayed;
- the deterministic counts (affected, checked, affected percentage,
  severity) are attached FROM THE REPORT - the model contract has no
  count fields at all, and ``extra="forbid"`` rejects any fabricated
  metric field before this validator even runs;
- causes arrive pre-labeled ``"hypothesis"`` (schema-enforced) and are
  displayed as hypotheses, never as facts;
- ``transformation`` actions are checked against the REAL transformation
  registry (an invented name is an error) and their parameters with the
  engine's own ``validate_step``; the column-availability check across
  the step order happens later in the Phase 4.2 preview workflow, which
  owns it;
- ``quality_rule`` actions are checked against the REAL quality rule
  registry with the engine's own ``validate_quality_section`` contract;
  the normalized rule dict is what the approval flow would save;
- priorities and confidences are schema-validated recommendations - they
  never replace the deterministic severity.

Issues are split into ``errors`` (the affected finding/action cannot be
approved, queued or saved) and ``warnings`` (displayed).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ai.quality.schemas import QualityAnalysis

# Issue codes produced by this validator (machine-readable tags).
CODE_FABRICATED_FINDING = "fabricated_finding"
CODE_COLUMN_MISMATCH = "column_mismatch"
CODE_UNKNOWN_TRANSFORMATION = "unknown_transformation"
CODE_INVALID_PARAMETERS = "invalid_parameters"
CODE_MISSING_TRANSFORMATION = "missing_transformation"
CODE_UNKNOWN_RULE_TYPE = "unknown_rule_type"
CODE_INVALID_RULE_CONFIG = "invalid_rule_config"
CODE_COLUMN_NOT_OBSERVED = "column_not_observed"
CODE_UNSUPPORTED_WITHOUT_REASON = "unsupported_without_reason"
CODE_STAGE_MISMATCH = "stage_mismatch"
CODE_DUPLICATE_RULE_NAME = "duplicate_rule_name"


@dataclass
class QualityIssue:
    """One deterministic validation issue (safe to display)."""

    level: str          # "error" | "warning"
    code: str
    message: str
    finding_index: int | None = None   # 1-based position in the analysis
    action_index: int | None = None    # 1-based position in the finding
    column: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"level": self.level, "code": self.code,
                "message": self.message,
                "finding_index": self.finding_index,
                "action_index": self.action_index, "column": self.column}


@dataclass
class ValidatedAction:
    """One recommended action with the deterministic verdicts attached."""

    finding_index: int                  # 1-based finding position
    action_index: int                   # 1-based action position
    action_type: str
    description: str
    transformation: str | None = None
    parameters: dict[str, Any] = field(default_factory=dict)
    rule: dict[str, Any] | None = None  # normalized proposed quality rule
    step: dict[str, Any] | None = None  # engine step dict (transformations)
    supported: bool = True
    unsupported_reason: str | None = None
    issues: list[QualityIssue] = field(default_factory=list)

    @property
    def valid(self) -> bool:
        """True when no ERROR-level issue was found for THIS action."""
        return not any(issue.level == "error" for issue in self.issues)

    @property
    def configurable(self) -> bool:
        """True when this action can be queued / saved by the tool."""
        return self.valid and self.action_type in ("transformation",
                                                   "quality_rule")

    def key(self) -> str:
        """The stable decision key used by the interface and history."""
        return f"f{self.finding_index}:a{self.action_index}"


@dataclass
class ValidatedFinding:
    """One AI finding joined with its REAL deterministic evidence."""

    index: int                          # 1-based position in the analysis
    rule_name: str
    column: str | None
    stage: str | None
    dataset: str | None
    deterministic: dict[str, Any]       # the REAL rule result (the facts)
    affected: int | None
    checked: int | None
    affected_pct: float | None
    severity: str
    passed: bool | None
    deterministic_explanation: str
    summary: str
    explanation: str
    causes: list[str]
    consequences: list[str]
    priority: str
    priority_reason: str
    confidence: float
    actions: list[ValidatedAction] = field(default_factory=list)
    issues: list[QualityIssue] = field(default_factory=list)

    @property
    def valid(self) -> bool:
        return not any(issue.level == "error" for issue in self.issues)

    @property
    def finding_id(self) -> str:
        """A stable, value-free identifier of the finding (for history)."""
        return "|".join(str(part) for part in
                        (self.rule_name, self.column, self.stage,
                         self.dataset) if part is not None)


@dataclass
class QualityValidation:
    """The complete deterministic validation of one AI analysis."""

    findings: list[ValidatedFinding] = field(default_factory=list)
    issues: list[QualityIssue] = field(default_factory=list)
    deterministic_results: list[dict[str, Any]] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    dataset_label: str = ""
    stage: str | None = None

    @property
    def valid(self) -> bool:
        return not any(issue.level == "error" for issue in self.issues)

    def errors(self) -> list[QualityIssue]:
        return [issue for issue in self.issues if issue.level == "error"]

    def warnings(self) -> list[QualityIssue]:
        return [issue for issue in self.issues if issue.level == "warning"]


def _affected_pct(affected: Any, checked: Any) -> float | None:
    """The deterministic affected percentage (None when not computable)."""
    if isinstance(affected, int) and not isinstance(affected, bool) \
            and isinstance(checked, int) and not isinstance(checked, bool) \
            and checked > 0 and affected >= 0:
        return round(affected / checked * 100, 2)
    return None


def validate_analysis(analysis: QualityAnalysis,
                      deterministic_results: list[dict],
                      dataset_columns: list[str] | None = None,
                      dataset_label: str = "",
                      stage: str | None = None,
                      metrics: dict | None = None,
                      existing_check_names: list[str] | None = None,
                      ) -> QualityValidation:
    """Validate an AI analysis against the REAL report and registries.

    ``deterministic_results`` - the ``quality.results`` of the checked
    dataset (the facts); ``dataset_columns`` - the columns of the analyzed
    dataset (for the column-reference warnings); ``existing_check_names``
    - the names of the configured quality checks (duplicate-name warning).
    """
    from profiling.rules import rule_column_for_stage  # local: no cycle
    from ai.transformation import registry as registry_module  # no cycle

    validation = QualityValidation(
        deterministic_results=[dict(result) for result in deterministic_results],
        metrics=dict(metrics or {}), dataset_label=dataset_label, stage=stage)

    result_by_name: dict[str, dict] = {}
    for result in deterministic_results:
        name = result.get("name")
        if isinstance(name, str) and name:
            result_by_name.setdefault(name, result)

    existing_names = {str(name) for name in existing_check_names or []}

    for index, finding in enumerate(analysis.findings, start=1):
        issues: list[QualityIssue] = []
        result = result_by_name.get(finding.rule_name)

        if result is None:
            issues.append(QualityIssue(
                "error", CODE_FABRICATED_FINDING,
                f"The finding references rule '{finding.rule_name}', which "
                f"is not part of the deterministic quality report of this "
                f"dataset (configured rules: "
                f"{', '.join(sorted(result_by_name)) or 'none'}). The "
                "finding is rejected.", finding_index=index))
            validation.findings.append(ValidatedFinding(
                index=index, rule_name=finding.rule_name,
                column=finding.column, stage=finding.stage,
                dataset=finding.dataset, deterministic={},
                affected=None, checked=None, affected_pct=None,
                severity="error", passed=None,
                deterministic_explanation="",
                summary=finding.summary, explanation=finding.explanation,
                causes=[cause.description
                        for cause in finding.possible_causes],
                consequences=[str(item) for item in finding.consequences],
                priority=finding.priority,
                priority_reason=finding.priority_reason,
                confidence=float(finding.confidence),
                issues=issues))
            validation.issues.extend(issues)
            continue

        result_column = result.get("column")
        if finding.column is not None and result_column is not None \
                and str(finding.column) != str(result_column):
            issues.append(QualityIssue(
                "error", CODE_COLUMN_MISMATCH,
                f"The finding places rule '{finding.rule_name}' on column "
                f"'{finding.column}', but the deterministic report checked "
                f"column '{result_column}'. The finding is rejected.",
                finding_index=index, column=result_column))
            validation.findings.append(ValidatedFinding(
                index=index, rule_name=finding.rule_name,
                column=finding.column, stage=finding.stage,
                dataset=finding.dataset, deterministic=dict(result),
                affected=result.get("affected"), checked=result.get("checked"),
                affected_pct=_affected_pct(result.get("affected"),
                                           result.get("checked")),
                severity=str(result.get("severity", "error")),
                passed=result.get("passed"),
                deterministic_explanation=str(result.get("explanation", "")),
                summary=finding.summary, explanation=finding.explanation,
                causes=[cause.description
                        for cause in finding.possible_causes],
                consequences=[str(item) for item in finding.consequences],
                priority=finding.priority,
                priority_reason=finding.priority_reason,
                confidence=float(finding.confidence),
                issues=issues))
            validation.issues.extend(issues)
            continue

        if finding.stage is not None and stage is not None \
                and str(finding.stage) != str(stage):
            issues.append(QualityIssue(
                "warning", CODE_STAGE_MISMATCH,
                f"The finding names stage '{finding.stage}', but the "
                f"analysis ran on the '{stage}' dataset.", finding_index=index))

        actions: list[ValidatedAction] = []
        for action_index, action in enumerate(finding.recommended_actions,
                                              start=1):
            action_issues: list[QualityIssue] = []
            step: dict[str, Any] | None = None
            rule: dict[str, Any] | None = None

            if action.action_type == "transformation":
                name = (str(action.transformation).strip()
                        if action.transformation else "")
                if not name:
                    action_issues.append(QualityIssue(
                        "error", CODE_MISSING_TRANSFORMATION,
                        "The transformation action names no transformation.",
                        finding_index=index, action_index=action_index))
                elif not registry_module.has_transformation(name):
                    action_issues.append(QualityIssue(
                        "error", CODE_UNKNOWN_TRANSFORMATION,
                        f"The action recommends transformation '{name}', "
                        "which is NOT in the transformation registry of "
                        "this tool (registered: "
                        + ", ".join(entry["name"] for entry in
                                    registry_module.transformation_catalog())
                        + "). It cannot be approved or queued.",
                        finding_index=index, action_index=action_index))
                else:
                    step = {"step": name, **dict(action.parameters or {})}
                    for message in registry_module.validate_step(step):
                        action_issues.append(QualityIssue(
                            "error", CODE_INVALID_PARAMETERS, message,
                            finding_index=index, action_index=action_index))
            elif action.action_type == "quality_rule":
                proposed = action.rule
                if not isinstance(proposed, dict) or not proposed:
                    action_issues.append(QualityIssue(
                        "error", CODE_INVALID_RULE_CONFIG,
                        "The quality-rule action carries no rule "
                        "configuration object.", finding_index=index,
                        action_index=action_index))
                else:
                    rule_errors, normalized = _validate_rule_config(proposed)
                    if normalized.get("type") is None \
                            or normalized["type"] not in _known_rule_types():
                        action_issues.append(QualityIssue(
                            "error", CODE_UNKNOWN_RULE_TYPE,
                            f"The action proposes quality rule type "
                            f"{proposed.get('type')!r}, which is not in the "
                            "quality rule registry of this tool.",
                            finding_index=index, action_index=action_index))
                    for message in rule_errors:
                        action_issues.append(QualityIssue(
                            "error", CODE_INVALID_RULE_CONFIG, message,
                            finding_index=index, action_index=action_index))
                    if normalized.get("name") and \
                            normalized["name"] in existing_names:
                        action_issues.append(QualityIssue(
                            "warning", CODE_DUPLICATE_RULE_NAME,
                            f"A quality check named "
                            f"'{normalized['name']}' is already configured "
                            "- approving this action again would add a "
                            "second rule with the same name.",
                            finding_index=index, action_index=action_index))
                    rule = dict(normalized) if rule_errors == [] and \
                        normalized.get("type") in _known_rule_types() else None
                    if rule is not None and dataset_columns:
                        effective = rule_column_for_stage(
                            rule, stage or "combined")
                        if effective and effective not in dataset_columns:
                            action_issues.append(QualityIssue(
                                "warning", CODE_COLUMN_NOT_OBSERVED,
                                f"The proposed rule checks column "
                                f"'{effective}', which was not observed in "
                                f"the analyzed dataset (available: "
                                f"{', '.join(dataset_columns)}). The rule "
                                "would be skipped at stages where the "
                                "column is absent - verify the column "
                                "name and stage.",
                                finding_index=index,
                                action_index=action_index,
                                column=effective))
            # An unsupported action without an explanation is a defect of
            # the answer - reported, not silently accepted.
            if not action.supported and not action.unsupported_reason:
                action_issues.append(QualityIssue(
                    "warning", CODE_UNSUPPORTED_WITHOUT_REASON,
                    "The action is marked unsupported but gives no reason "
                    "- the limitation must be explained.",
                    finding_index=index, action_index=action_index))

            actions.append(ValidatedAction(
                finding_index=index, action_index=action_index,
                action_type=str(action.action_type),
                description=str(action.description),
                transformation=(str(action.transformation)
                                if action.transformation else None),
                parameters=dict(action.parameters or {}),
                rule=rule, step=step, supported=bool(action.supported),
                unsupported_reason=action.unsupported_reason,
                issues=action_issues))
            validation.issues.extend(action_issues)

        validation.findings.append(ValidatedFinding(
            index=index, rule_name=finding.rule_name,
            column=result_column, stage=finding.stage or stage,
            dataset=finding.dataset or dataset_label or None,
            deterministic=dict(result), affected=result.get("affected"),
            checked=result.get("checked"),
            affected_pct=_affected_pct(result.get("affected"),
                                       result.get("checked")),
            severity=str(result.get("severity", "error")),
            passed=result.get("passed"),
            deterministic_explanation=str(result.get("explanation", "")),
            summary=finding.summary, explanation=finding.explanation,
            causes=[cause.description for cause in finding.possible_causes],
            consequences=[str(item) for item in finding.consequences],
            priority=finding.priority,
            priority_reason=finding.priority_reason,
            confidence=float(finding.confidence),
            actions=actions, issues=issues))
        validation.issues.extend(issues)

    # Model warnings as context (never a verdict).
    for message in analysis.warnings:
        validation.issues.append(QualityIssue(
            "warning", "model_warning", str(message)))

    return validation


def _known_rule_types() -> tuple[str, ...]:
    """The REAL quality rule types (lazy import keeps the AI layer
    independent of the engine until validation runs)."""
    from profiling.quality import rule_types

    return rule_types()


def _validate_rule_config(proposed: dict) -> tuple[list[str], dict]:
    """Validate ONE proposed quality rule with the engine's own contract.

    Reuses ``profiling.rules.validate_quality_section`` (the exact checks
    ``etl validate-config`` runs) on a single-check section, so the
    proposed rule is judged by the same rules as a hand-written one.
    Returns ``(errors, normalized_check)`` - ``normalized_check`` is empty
    when the proposal could not be normalized.
    """
    from profiling.rules import validate_quality_section

    errors, normalized = validate_quality_section({"checks": [proposed]})
    normalized_checks = normalized.get("checks") or []
    return errors, (dict(normalized_checks[0]) if normalized_checks else {})


# ---- approved decisions ----------------------------------------------------- #

_DECISION_APPROVED = "approved"


def _is_approved(decision: dict | None) -> bool:
    return isinstance(decision, dict) \
        and decision.get("decision") == _DECISION_APPROVED


def approved_transformation_steps(validation: QualityValidation,
                                  decisions: dict[str, dict]) -> list[dict]:
    """The approved, registry-valid transformation steps, in finding order.

    The returned steps are plain engine step dicts - the caller queues
    them into the EXISTING Phase 4.2 proposal/preview workflow (dry run,
    full-list validation, save). Nothing is executed here.
    """
    steps: list[dict] = []
    for finding in validation.findings:
        for action in finding.actions:
            if action.action_type != "transformation":
                continue
            if not _is_approved(decisions.get(action.key())):
                continue
            if not action.valid or action.step is None:
                continue
            steps.append(dict(action.step))
    return steps


def approved_quality_rules(validation: QualityValidation,
                           decisions: dict[str, dict]) -> list[dict]:
    """The approved, normalized quality-rule configurations, in order.

    Each entry passed the engine's own rule contract
    (``validate_quality_section``); the caller previews them and saves
    them through the existing configuration-management service.
    """
    rules: list[dict] = []
    for finding in validation.findings:
        for action in finding.actions:
            if action.action_type != "quality_rule":
                continue
            if not _is_approved(decisions.get(action.key())):
                continue
            if not action.valid or action.rule is None:
                continue
            rules.append(dict(action.rule))
    return rules


__all__ = ["QualityIssue", "ValidatedAction", "ValidatedFinding",
           "QualityValidation", "validate_analysis",
           "approved_transformation_steps", "approved_quality_rules",
           "CODE_FABRICATED_FINDING", "CODE_COLUMN_MISMATCH",
           "CODE_UNKNOWN_TRANSFORMATION", "CODE_INVALID_PARAMETERS",
           "CODE_MISSING_TRANSFORMATION", "CODE_UNKNOWN_RULE_TYPE",
           "CODE_INVALID_RULE_CONFIG", "CODE_COLUMN_NOT_OBSERVED",
           "CODE_UNSUPPORTED_WITHOUT_REASON", "CODE_STAGE_MISMATCH",
           "CODE_DUPLICATE_RULE_NAME"]
