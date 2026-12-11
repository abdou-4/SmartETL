"""Recommendation request payload construction (Phase 4.2).

Builds the JSON payload the model receives - from REAL metadata only:
the profiling-engine report of the selected dataset, the deterministic
quality findings, the actual transformation registry (read dynamically
from ``etl.TRANSFORMS``), the existing transformation configuration and
(optionally) the inspected destination schema with its approved
``column_mapping`` from Phase 4.1.

Privacy rules (the same discipline as ``ai.mapping.request``):

- the payload is METADATA by default; representative sample values are
  added ONLY when the caller passes them (the interface makes this an
  explicit, confirmed opt-in);
- sample values reuse the mapping assistant's redaction pass
  (:func:`ai.mapping.request.redact_sample`): emails keep only their
  domain, URL/DSN-like values and long digit runs are masked, values of
  columns whose NAME suggests sensitive content are replaced entirely;
- known-sensitive keys (dsn, password, api_key, token, ...) are stripped
  from the payload whatever the caller passed in;
- the payload never contains a full dataset, a database credential or an
  identifier of the local machine.

The redaction is deliberately simple and conservative - it is a safety
net, not a guarantee. The interface text says exactly that.
"""

from __future__ import annotations

from typing import Any

from ai.mapping import request as mapping_request
from ai.mapping import source as source_module

# Re-exported so the interface and the tests have ONE vocabulary.
REDACTED = mapping_request.REDACTED
MASKED = mapping_request.MASKED
SENSITIVE_KEYS = mapping_request.SENSITIVE_KEYS


def strip_sensitive_keys(node: Any) -> Any:
    """Recursively drop known-sensitive keys from dicts in the payload.

    Defense in depth: the builders below never add such keys, this
    filter removes them anyway (same key list as the mapping payload).
    """
    if isinstance(node, dict):
        return {key: strip_sensitive_keys(value)
                for key, value in node.items()
                if str(key).lower() not in SENSITIVE_KEYS}
    if isinstance(node, list):
        return [strip_sensitive_keys(item) for item in node]
    return node


def redact_sample(value: str, column_name: str = "") -> str:
    """The shared conservative redaction of one representative value
    (see :mod:`ai.mapping.request` for the exact rules)."""
    return mapping_request.redact_sample(value, column_name)


def build_samples(profile: dict | None, source_columns: list[str],
                  enabled: bool) -> dict[str, list[str]] | None:
    """Representative sample values per column (opt-in, redacted).

    Same discipline as the mapping assistant: the profiler's aggregated
    ``top_values`` only, truncated, redacted, and ONLY when the user
    explicitly opted in. Returns ``None`` when sampling is disabled.
    """
    return mapping_request.build_samples(profile, source_columns, enabled)


def build_quality_findings(profile: dict | None) -> list[dict[str, Any]]:
    """The deterministic quality findings of the profiled dataset.

    These are the aggregates the profiling engine already detected
    (missing values, whitespace, duplicates, categorical
    inconsistencies, ...) - the facts the recommendations must be based
    on. Only aggregate fields are copied; no raw record ever appears.
    """
    if not profile:
        return []
    findings: list[dict[str, Any]] = []
    for issue in profile.get("issues") or []:
        if not isinstance(issue, dict):
            continue
        findings.append({
            "category": str(issue.get("category", "")),
            "column": issue.get("column"),
            "count": issue.get("count"),
            "total": issue.get("total"),
            "severity": str(issue.get("severity", "info")),
            "detail": str(issue.get("detail", "")),
        })
    duplicates = profile.get("duplicates") or {}
    if isinstance(duplicates, dict) and duplicates.get("duplicate_rows"):
        findings.append({
            "category": "duplicates", "column": None,
            "count": duplicates.get("duplicate_rows"),
            "total": (profile.get("dataset") or {}).get("rows"),
            "severity": "warning",
            "detail": f"{duplicates.get('duplicate_rows')} fully "
                      "duplicated row(s) (profiler duplicate analysis).",
        })
    return findings


def build_destination_context(destination_schema: dict | None,
                              approved_mapping: dict | None) -> dict | None:
    """The destination block of the payload (``None`` = no destination).

    ``destination_schema`` is the connector-inspected schema
    (``ai.mapping.destination.extract_destination_schema``); only its
    safe fields are copied. ``approved_mapping`` is the destination's
    configured ``column_mapping`` (DataFrame column -> destination
    column) approved in Phase 4.1 - the assistant uses it to reason
    about destination compatibility. Unavailable destinations are sent
    as ``{"available": false, "error": ...}`` - the prompt then asks for
    data-cleaning recommendations only; columns are NEVER invented.
    """
    if not destination_schema:
        return None
    context = {
        "type": destination_schema.get("type"),
        "display_name": destination_schema.get("display_name"),
        "kind": destination_schema.get("kind"),
        "schema": destination_schema.get("schema"),
        "table": destination_schema.get("table"),
        "file": destination_schema.get("file"),
        "available": bool(destination_schema.get("available")),
        "error": destination_schema.get("error"),
        "columns": destination_schema.get("columns") or [],
        "primary_key": destination_schema.get("primary_key") or [],
        "approved_column_mapping": dict(approved_mapping or {}),
    }
    return context


def build_payload(source_schema: dict | None,
                  quality_findings: list[dict],
                  transformation_registry: list[dict],
                  existing_transforms: list[dict] | None = None,
                  destination_context: dict | None = None,
                  samples: dict[str, list[str]] | None = None) -> dict:
    """The complete recommendation payload (sensitive keys stripped).

    ``source_schema`` - :func:`ai.mapping.source.build_source_schema`
    of the selected dataset (names, dtypes, aggregate statistics);
    ``quality_findings`` - :func:`build_quality_findings` output;
    ``transformation_registry`` - :func:`ai.transformation.registry
    .transformation_catalog` output (the REAL registry, read dynamically);
    ``existing_transforms`` - the configured ``pipeline.transforms``
    (plain step dicts, no secrets);
    ``destination_context`` - :func:`build_destination_context` output or
    ``None``;
    ``samples`` - ``None`` (metadata only) or the output of
    :func:`build_samples`.
    """
    payload: dict[str, Any] = {
        "task": "Recommend transformations that improve data consistency "
                "and destination compatibility, using ONLY the "
                "transformations in the provided registry.",
        "dataset": source_schema,
        "quality_findings": quality_findings,
        "transformation_registry": transformation_registry,
        "existing_transforms": list(existing_transforms or []),
        "destination": destination_context,
        "include_sample_values": bool(samples),
    }
    if samples is not None:
        payload["sample_values"] = samples
    return strip_sensitive_keys(payload)


def payload_as_text(payload: dict) -> str:
    """Compact JSON text of one payload block (what the prompt renders)."""
    return mapping_request.payload_as_text(payload)


def column_max_lengths(profile: dict | None) -> dict[str, int]:
    """The observed maximum text length per column (from the profiler).

    Used by the deterministic destination checks: a source value that is
    longer than a destination character limit cannot fit without
    truncation - the validator reports it instead of hiding it.
    """
    if not profile:
        return {}
    lengths: dict[str, int] = {}
    for name, column in (profile.get("columns") or {}).items():
        if not isinstance(column, dict):
            continue
        max_length = column.get("max_length")
        if isinstance(max_length, (int, float)) and max_length > 0:
            lengths[str(name)] = int(max_length)
    return lengths


def column_names_of(profile: dict | None) -> list[str]:
    """The column names of a profiled dataset (from the profiling engine)."""
    if not profile:
        return []
    return [str(column.get("name"))
            for column in (profile.get("columns") or {}).values()
            if isinstance(column, dict) and column.get("name")]


def source_dtypes_of(profile: dict | None) -> dict[str, str]:
    """The pandas dtype per source column (from the profiling engine)."""
    if not profile:
        return {}
    return {str(name): str(column.get("dtype", ""))
            for name, column in (profile.get("columns") or {}).items()
            if isinstance(column, dict)}


__all__ = ["REDACTED", "MASKED", "SENSITIVE_KEYS", "strip_sensitive_keys",
           "redact_sample", "build_samples", "build_quality_findings",
           "build_destination_context", "build_payload", "payload_as_text",
           "column_max_lengths", "column_names_of", "source_dtypes_of"]
