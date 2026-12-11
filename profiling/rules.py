"""Validation of the optional ``quality`` configuration section.

The section lives under ``pipeline:`` in ``config.yaml`` and is entirely
optional: configuration files without it keep working exactly as before.

Example::

    pipeline:
      sources: ...
      transforms: ...
      target: ...
      quality:
        enabled: true                # default: true
        execution_mode: report_only  # default: report_only (never blocks)
        duplicate_keys:
          - columns: ["id"]
            name: "duplicate_client_ids"
        checks:
          - name: "email_required"
            type: "not_null"
            column: "email"
            severity: "error"
            stage: raw               # optional: raw | combined | transformed | all
          - name: "clean_client_name"
            type: "no_whitespace"
            column: "nom"            # evaluated on the raw data
            transformed_column: "nom_complet"   # evaluated after transforms
            severity: "warning"

The rule TYPES and their parameter contracts come from the registry in
:mod:`profiling.quality` (``rule_spec`` / ``rule_types``): registering a rule
type there automatically teaches this validation module its required
parameters. This module validates names, rule types, severities, required
parameters, per-rule stages and the execution policy, and returns normalized
rules. It is deterministic and raises nothing: errors are collected in a list
so ``etl.validate_config`` can report them together with the other
configuration problems.
"""

from __future__ import annotations

from typing import Any

from profiling.quality import rule_spec, rule_types

# Execution policy. 'report_only' never blocks the pipeline; 'fail_on_error'
# prevents the destination load when one or more error-severity rules fail
# (warnings and info findings NEVER block, whatever the mode).
EXECUTION_MODES = ("report_only", "fail_on_error")
DEFAULT_EXECUTION_MODE = "report_only"

# Severities: 'error' failures can block under fail_on_error (and make
# `quality-check` exit non-zero); 'warning' and 'info' are reported without
# ever failing anything.
SEVERITIES = ("error", "warning", "info")

# Pipeline stages a RULE can be declared for:
# - raw         : data immediately after source extraction;
# - combined    : data after combining the configured sources;
# - transformed : data after the configured transformations;
# - all         : everywhere (default - backward compatible with
#   configurations written before stages existed).
RAW_STAGE = "raw"
COMBINED_STAGE = "combined"
TRANSFORMED_STAGE = "transformed"
ALL_STAGES = "all"
RULE_STAGES = (RAW_STAGE, COMBINED_STAGE, TRANSFORMED_STAGE, ALL_STAGES)

# Dataset positions where rules are EVALUATED. A rule declared for the
# 'raw' stage also runs on the combined data (the raw columns are still
# present there); a rule declared for 'combined' runs ONLY on the combined
# data. 'source' is a single source dataset - rules declared for the
# 'combined' stage do not apply to it.
DATASET_STAGES = ("source", "combined", "transformed")

_CHECK_KEYS = {"name", "type", "column", "transformed_column", "severity",
               "values", "minimum", "maximum", "expected", "stage"}
_SECTION_KEYS = {"duplicate_keys", "checks", "enabled", "execution_mode"}
_KEY_KEYS = {"columns", "name"}


def _is_non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def rule_column_for_stage(rule: dict, stage: str) -> str | None:
    """Effective column name of one rule at one pipeline stage.

    - ``raw``/``combined`` stages -> always ``rule['column']``;
    - ``transformed`` stage -> ``rule['transformed_column']`` when configured,
      otherwise ``rule['column']`` (backward compatible with configurations
      that have no stage mapping).
    """
    if stage == TRANSFORMED_STAGE:
        mapped = rule.get("transformed_column")
        if _is_non_empty_str(mapped):
            return str(mapped)
    column = rule.get("column")
    return str(column) if _is_non_empty_str(column) else None


def rules_apply_at(rule: dict, dataset_stage: str) -> bool:
    """Whether one rule applies to one dataset position.

    ``dataset_stage`` is one of :data:`DATASET_STAGES`. A rule whose
    ``stage`` is unknown (a malformed configuration that slipped through) is
    applied everywhere rather than silently dropped: the engine never hides a
    configured rule.
    """
    if dataset_stage not in DATASET_STAGES:
        raise ValueError(
            f"Unknown dataset stage {dataset_stage!r}. Supported dataset "
            "stages: " + ", ".join(DATASET_STAGES) + ".")
    rule_stage = rule.get("stage") or ALL_STAGES
    if rule_stage not in RULE_STAGES:
        return True
    if dataset_stage == "source":
        return rule_stage in (RAW_STAGE, ALL_STAGES)
    if dataset_stage == "combined":
        return rule_stage in (RAW_STAGE, COMBINED_STAGE, ALL_STAGES)
    return rule_stage in (TRANSFORMED_STAGE, ALL_STAGES)


def stage_rules(rules: list[dict], stage: str) -> list[dict]:
    """Rules that apply at one dataset position, remapped for that dataset.

    Every returned rule is a copy whose ``column`` holds the effective column
    of the requested stage, so the check engine stays stage-agnostic while
    results carry the column that was actually checked. The input list is
    never mutated. ``stage`` accepts the three dataset stages
    (:data:`DATASET_STAGES`) plus the legacy name ``raw``, which is mapped to
    the combined raw dataset (the historical meaning of the ``raw`` stage).
    """
    if stage == RAW_STAGE:  # legacy alias: the combined raw dataset
        stage = COMBINED_STAGE
    if stage not in DATASET_STAGES:
        raise ValueError(
            f"Unknown dataset stage {stage!r}. Supported dataset stages: "
            + ", ".join(DATASET_STAGES) + ".")
    column_stage = (TRANSFORMED_STAGE if stage == TRANSFORMED_STAGE
                    else RAW_STAGE)
    selected: list[dict] = []
    for rule in rules:
        if not rules_apply_at(rule, stage):
            continue
        column = rule_column_for_stage(rule, column_stage)
        selected.append({**rule,
                         **({"column": column}
                            if column is not None else {})})
    return selected


def validate_quality_section(quality: Any) -> tuple[list[str], dict]:
    """Validate the ``quality`` section and return ``(errors, normalized)``.

    ``normalized`` is always a dictionary with ``enabled`` (bool, default
    True), ``execution_mode`` (default ``report_only``), ``duplicate_keys``
    and ``checks`` lists; when the section is absent or empty both lists are
    empty and no error is produced (backward compatibility).
    """
    errors: list[str] = []
    normalized: dict[str, Any] = {"enabled": True,
                                  "execution_mode": DEFAULT_EXECUTION_MODE,
                                  "duplicate_keys": [], "checks": []}

    if quality is None:
        return errors, normalized
    if not isinstance(quality, dict):
        errors.append("'pipeline.quality' must be a mapping "
                      f"(got {type(quality).__name__}).")
        return errors, normalized

    unknown_sections = sorted(set(quality) - _SECTION_KEYS)
    if unknown_sections:
        errors.append("'pipeline.quality': unknown section(s) "
                      f"{', '.join(unknown_sections)}. Supported sections: "
                      "enabled, execution_mode, duplicate_keys, checks.")

    # ---- execution policy --------------------------------------------------- #
    enabled = quality.get("enabled")
    if enabled is not None:
        if not isinstance(enabled, bool):
            errors.append("'pipeline.quality.enabled' must be a boolean "
                          f"(true or false), got {enabled!r}.")
        else:
            normalized["enabled"] = enabled

    execution_mode = quality.get("execution_mode")
    if execution_mode is not None:
        if execution_mode not in EXECUTION_MODES:
            errors.append("'pipeline.quality.execution_mode' must be one of "
                          + ", ".join(EXECUTION_MODES)
                          + f" (got {execution_mode!r}).")
        else:
            normalized["execution_mode"] = str(execution_mode)

    # ---- duplicate_keys ---------------------------------------------------- #
    raw_keys = quality.get("duplicate_keys")
    if raw_keys is not None:
        if not isinstance(raw_keys, list):
            errors.append("'pipeline.quality.duplicate_keys' must be a list.")
        else:
            names_seen: set[str] = set()
            for index, key in enumerate(raw_keys, start=1):
                if not isinstance(key, dict):
                    errors.append("Quality duplicate_keys entry "
                                  f"{index} must be a mapping, got "
                                  f"{type(key).__name__}.")
                    continue
                unknown = sorted(set(key) - _KEY_KEYS)
                if unknown:
                    errors.append(f"Quality duplicate_keys entry {index}: "
                                  "unknown option(s) "
                                  f"{', '.join(unknown)}. Supported options: "
                                  "columns, name.")
                columns = key.get("columns")
                if not isinstance(columns, list) or not columns or not all(
                        _is_non_empty_str(c) for c in columns):
                    errors.append(f"Quality duplicate_keys entry {index}: "
                                  "'columns' must be a non-empty list of "
                                  "column names.")
                    continue
                name = key.get("name")
                if name is None:
                    name = "duplicate_" + "_".join(str(c) for c in columns)
                elif not _is_non_empty_str(name):
                    errors.append(f"Quality duplicate_keys entry {index}: "
                                  "'name' must be a non-empty string when "
                                  "given.")
                    continue
                if name in names_seen:
                    errors.append(f"Quality duplicate_keys entry {index}: "
                                  f"duplicate name '{name}'.")
                names_seen.add(str(name))
                normalized["duplicate_keys"].append(
                    {"columns": [str(c) for c in columns], "name": str(name)})

    # ---- checks ------------------------------------------------------------ #
    raw_checks = quality.get("checks")
    if raw_checks is not None:
        if not isinstance(raw_checks, list):
            errors.append("'pipeline.quality.checks' must be a list.")
        else:
            names_seen = set()
            supported_types = rule_types()
            for index, check in enumerate(raw_checks, start=1):
                label = f"Quality check {index}"
                if not isinstance(check, dict):
                    errors.append(f"{label} must be a mapping, got "
                                  f"{type(check).__name__}.")
                    continue
                unknown = sorted(set(check) - _CHECK_KEYS)
                if unknown:
                    errors.append(f"{label}: unknown option(s) "
                                  f"{', '.join(unknown)}. Supported options: "
                                  + ", ".join(sorted(_CHECK_KEYS)) + ".")
                name = check.get("name")
                if not _is_non_empty_str(name):
                    errors.append(f"{label}: 'name' is required and must be a "
                                  "non-empty string.")
                elif name in names_seen:
                    errors.append(f"{label}: the rule name '{name}' is used "
                                  "more than once; rule names must be unique.")
                else:
                    names_seen.add(str(name))

                rule_type = check.get("type")
                known_type = rule_type in supported_types
                if not known_type:
                    errors.append(f"{label}: unknown rule type {rule_type!r}. "
                                  "Supported types: "
                                  + ", ".join(supported_types) + ".")

                column = check.get("column")
                spec_for_column = rule_spec(rule_type) if rule_type in \
                    supported_types else None
                if (spec_for_column is None
                        or "column" in spec_for_column.required) \
                        and not _is_non_empty_str(column):
                    errors.append(f"{label}: 'column' is required and must be "
                                  "a non-empty string.")
                transformed_column = check.get("transformed_column")
                transformed_ok = True
                if transformed_column is not None \
                        and not _is_non_empty_str(transformed_column):
                    errors.append(f"{label}: 'transformed_column' must be a "
                                  "non-empty string when given; the rule then "
                                  "checks 'column' at the transformed stage.")
                    transformed_ok = False

                severity = check.get("severity", "error")
                if severity not in SEVERITIES:
                    errors.append(f"{label}: unsupported severity "
                                  f"{severity!r}. Supported severities: "
                                  + ", ".join(SEVERITIES) + ".")

                stage = check.get("stage")
                stage_ok = True
                if stage is not None and stage not in RULE_STAGES:
                    errors.append(f"{label}: unsupported stage {stage!r}. "
                                  "Supported stages: "
                                  + ", ".join(RULE_STAGES) + ".")
                    stage_ok = False

                # Parameter validation driven by the rule-type registry:
                # every registered type declares its own contract.
                spec = rule_spec(rule_type) if known_type else None
                params_ok = True
                if spec is not None:
                    for parameter in spec.required:
                        value = check.get(parameter)
                        if parameter == "column":
                            if not _is_non_empty_str(column):
                                # 'column' is required by this type and was
                                # already reported above with its own message.
                                params_ok = False
                            continue
                        if parameter in spec.string_list_params:
                            if (not isinstance(value, list) or not value
                                    or not all(_is_non_empty_str(v)
                                               for v in value)):
                                errors.append(
                                    f"{label}: {rule_type!r} rules require a "
                                    f"non-empty '{parameter}' list of "
                                    "strings.")
                                params_ok = False
                        elif parameter in spec.numeric_params:
                            if not isinstance(value, (int, float)) \
                                    or isinstance(value, bool):
                                errors.append(
                                    f"{label}: {rule_type!r} rules require "
                                    f"'{parameter}' to be a number, got "
                                    f"{value!r}.")
                                params_ok = False
                        elif parameter in spec.choice_params:
                            if value not in spec.choice_params[parameter]:
                                errors.append(
                                    f"{label}: '{parameter}' must be one of "
                                    + ", ".join(spec.choice_params[parameter])
                                    + f" (got {value!r}).")
                                params_ok = False
                        elif not _is_non_empty_str(value):
                            errors.append(
                                f"{label}: {rule_type!r} rules require "
                                f"'{parameter}' to be a non-empty string.")
                            params_ok = False

                    # Parameters this type does not use must not be configured.
                    declared = (set(spec.required)
                                | set(spec.numeric_params)
                                | set(spec.choice_params)
                                | set(spec.string_list_params))
                    for parameter in ("values", "minimum", "maximum",
                                      "expected"):
                        if parameter in declared:
                            continue
                        if check.get(parameter) is not None:
                            if parameter == "values":
                                errors.append(
                                    f"{label}: 'values' is only used by the "
                                    "'allowed_values' rule type.")
                            else:
                                errors.append(
                                    f"{label}: '{parameter}' is not used by "
                                    f"the {rule_type!r} rule type.")
                            params_ok = False

                # Only normalize checks whose required fields are valid, so a
                # broken rule never reaches the execution stage silently.
                required_ok = (_is_non_empty_str(name)
                               and known_type and severity in SEVERITIES
                               and stage_ok
                               and (spec is None
                                    or "column" not in spec.required
                                    or _is_non_empty_str(column)))
                if required_ok and params_ok:
                    normalized_check: dict[str, Any] = {
                        "name": str(name), "type": str(rule_type)}
                    if _is_non_empty_str(column):
                        normalized_check["column"] = str(column)
                    normalized_check["severity"] = str(severity)
                    if transformed_ok and _is_non_empty_str(transformed_column):
                        normalized_check["transformed_column"] = \
                            str(transformed_column)
                    for parameter in ("values", "minimum", "maximum",
                                      "expected"):
                        value = check.get(parameter)
                        if value is None:
                            continue
                        normalized_check[parameter] = (
                            [str(v) for v in value]
                            if parameter == "values"
                            else str(value) if parameter == "expected"
                            else value)
                    if stage is not None:
                        normalized_check["stage"] = str(stage)
                    normalized["checks"].append(normalized_check)

    return errors, normalized
