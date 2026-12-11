"""Quality-analysis request payload construction (Phase 4.3).

Builds the JSON payload the model receives - from REAL metadata only:

- the deterministic quality results of the checked dataset (exactly what
  ``run_quality_checks`` produced: rule names, types, columns, severities,
  affected/checked counts, explanations, the transparent metrics);
- the dataset schema with its aggregate statistics (the profiler output,
  via the shared ``ai.mapping.source.build_source_schema``);
- the description of every registered quality rule type (read from the
  REAL ``profiling`` registry at request time);
- the action registry of the tool (the REAL transformation registry plus
  the supported workflow actions);
- the (optional) safe destination metadata read from config.yaml - used
  ONLY as prioritization evidence (is the column a destination key?),
  never inspected live and never changed.

Privacy rules (the same discipline as ``ai.mapping.request`` and
``ai.transformation.request``):

- the payload is METADATA by default; representative sample values are
  added ONLY when the caller passes them (the interface makes this an
  explicit, confirmed opt-in) and reuse the shared redaction pass;
- known-sensitive keys (dsn, password, api_key, token, ...) are stripped
  from the payload whatever the caller passed in;
- the payload never contains a full dataset, raw records, a database
  credential or an identifier of the local machine.
"""

from __future__ import annotations

from typing import Any

from ai.mapping import request as mapping_request
from ai.mapping import source as source_module
from ai.transformation import request as transform_request

# Re-exported so the interface and the tests have ONE vocabulary.
REDACTED = mapping_request.REDACTED
MASKED = mapping_request.MASKED
SENSITIVE_KEYS = mapping_request.SENSITIVE_KEYS

# Safe fields of a configured destination copied into the prioritization
# context. The DSN (and every other credential) is never copied - the
# strip_sensitive_keys pass would remove it anyway.
_DESTINATION_SAFE_FIELDS = ("name", "type", "table", "schema", "file",
                            "mode", "column_mapping", "primary_key",
                            "unique_keys", "key_columns")

# The non-configuration actions the tool really supports (workflow
# capabilities of the existing interface - no tool invocation invented).
WORKFLOW_ACTIONS = [
    {"action": "inspect_records",
     "description": "The Data Quality page shows the deterministic rule "
                    "results with affected counts and the positional "
                    "indexes of affected records; the user inspects them "
                    "manually in the source system."},
    {"action": "investigate_source",
     "description": "Recommend a manual investigation in the source "
                    "system (no tool invocation - purely human work)."},
    {"action": "process_change",
     "description": "Recommend a process-level change, for example an "
                    "approved missing-value policy - decided by humans, "
                    "never executed automatically."},
]


def strip_sensitive_keys(node: Any) -> Any:
    """Recursively drop known-sensitive keys from dicts in the payload."""
    return transform_request.strip_sensitive_keys(node)


def redact_sample(value: str, column_name: str = "") -> str:
    """The shared conservative redaction of one representative value."""
    return mapping_request.redact_sample(value, column_name)


def build_samples(profile: dict | None, source_columns: list[str],
                  enabled: bool) -> dict[str, list[str]] | None:
    """Representative sample values per column (opt-in, redacted).

    Same discipline as the other assistants: the profiler's aggregated
    ``top_values`` only, truncated, redacted, and ONLY when the user
    explicitly opted in. Returns ``None`` when sampling is disabled.
    """
    return transform_request.build_samples(profile, source_columns, enabled)


def payload_as_text(payload: dict) -> str:
    """Compact JSON text of one payload block (what the prompt renders)."""
    return mapping_request.payload_as_text(payload)


def build_findings_payload(profile: dict | None, dataset_label: str,
                           stage: str | None = None) -> dict[str, Any]:
    """The deterministic quality block of the payload (facts only).

    ``profile`` is one ``profile_dataframe`` result; its ``quality``
    section holds the real rule results and the transparent metrics and
    its ``issues`` the profiler's own deterministic findings. Everything
    here is aggregate metadata: counts, percentages, explanations - no
    raw record ever appears.
    """
    quality = (profile or {}).get("quality") or {}
    results: list[dict[str, Any]] = []
    for result in quality.get("results") or []:
        if not isinstance(result, dict):
            continue
        entry = {key: value for key, value in result.items()}
        entry["dataset"] = dataset_label
        if stage:
            entry.setdefault("stage", stage)
        results.append(entry)
    payload: dict[str, Any] = {
        "dataset": dataset_label,
        "stage": stage,
        "rules_total": len(results),
        "rule_results": results,
        "metrics": quality.get("metrics") or {},
    }
    issues = (profile or {}).get("issues") or []
    if issues:
        payload["profiler_issues"] = [
            {"category": str(issue.get("category", "")),
             "column": issue.get("column"),
             "count": issue.get("count"),
             "total": issue.get("total"),
             "severity": str(issue.get("severity", "info")),
             "detail": str(issue.get("detail", ""))}
            for issue in issues if isinstance(issue, dict)]
    return payload


def build_rule_descriptions() -> list[dict[str, Any]]:
    """The REAL quality rule registry (read from ``profiling`` at request
    time) - the only rule types a ``quality_rule`` action may propose."""
    from profiling.quality import RULE_SPECS  # local import: real registry

    descriptions: list[dict[str, Any]] = []
    for name in sorted(RULE_SPECS):
        spec = RULE_SPECS[name]
        descriptions.append({
            "type": name,
            "description": spec.description,
            "required_params": list(spec.required),
            "numeric_params": list(spec.numeric_params),
            "choice_params": {key: list(values) for key, values
                              in spec.choice_params.items()},
            "string_list_params": list(spec.string_list_params),
        })
    return descriptions


def build_action_registry(transformation_catalog: list[dict] | None = None,
                          ) -> dict[str, Any]:
    """The action registry of the tool (what the AI may recommend).

    ``transformation_catalog`` is the output of
    ``ai.transformation.registry.transformation_catalog()`` (the REAL
    engine registry, read dynamically). A ``transformation`` action must
    use one of these names; a ``quality_rule`` action must use one of the
    rule types described by :func:`build_rule_descriptions`.
    """
    return {
        "workflow_actions": WORKFLOW_ACTIONS,
        "transformations": list(transformation_catalog or []),
        "quality_rule_types": "see rule_descriptions - only those rule "
                              "types can be proposed",
    }


def build_destination_config(targets: list[dict] | None) -> list[dict]:
    """Safe prioritization metadata of the configured destinations.

    Read from config.yaml (no live inspection, no connection): name,
    type, table/file, load mode, column mapping and declared key columns.
    The assistant uses it to judge whether an affected column feeds a
    destination key or a required field. Credentials are never copied.
    """
    contexts: list[dict[str, Any]] = []
    for target in targets or []:
        if not isinstance(target, dict):
            continue
        context = {field: target[field] for field in _DESTINATION_SAFE_FIELDS
                   if target.get(field) is not None}
        if context:
            contexts.append(context)
    return contexts


def build_payload(profile: dict | None,
                  dataset_label: str,
                  stage: str | None,
                  transformation_catalog: list[dict],
                  destinations: list[dict] | None = None,
                  samples: dict[str, list[str]] | None = None) -> dict:
    """The complete quality-analysis payload (sensitive keys stripped).

    ``profile`` - the profiling-engine report of the selected dataset;
    ``transformation_catalog`` - the REAL registry (read dynamically);
    ``destinations`` - :func:`build_destination_config` output (may be
    empty when no destination is configured);
    ``samples`` - ``None`` (metadata only) or the output of
    :func:`build_samples`.
    """
    source_columns = transform_request.column_names_of(profile)
    payload: dict[str, Any] = {
        "task": "Explain the deterministic quality findings, prioritize "
                "them and recommend corrective actions using ONLY the "
                "provided action registry.",
        "dataset": source_module.build_source_schema(profile, dataset_label),
        "quality_report": build_findings_payload(profile, dataset_label,
                                                 stage=stage),
        "rule_descriptions": build_rule_descriptions(),
        "action_registry": build_action_registry(transformation_catalog),
        "destinations": list(destinations or []),
        "include_sample_values": bool(samples),
    }
    if samples is not None:
        payload["sample_values"] = samples
    return strip_sensitive_keys(payload)


def column_names_of(profile: dict | None) -> list[str]:
    """The column names of a profiled dataset (from the profiling engine)."""
    return transform_request.column_names_of(profile)


__all__ = ["REDACTED", "MASKED", "SENSITIVE_KEYS", "WORKFLOW_ACTIONS",
           "strip_sensitive_keys", "redact_sample", "build_samples",
           "payload_as_text", "build_findings_payload",
           "build_rule_descriptions", "build_action_registry",
           "build_destination_config", "build_payload", "column_names_of"]
