"""Mapping request payload construction (Phase 4.1).

Builds the JSON payload the model receives - from REAL metadata only
(source profile report + destination connector inspection + the existing
``column_mapping``).

Privacy rules enforced here (the second line of defense after
:mod:`ai.mapping.source`, which already sends aggregates only):

- the payload is metadata by default; representative sample values are
  added ONLY when the caller passes them (the interface makes this an
  explicit, confirmed opt-in);
- sample values pass a basic redaction pass: emails keep only their
  domain, anything that looks like a URL/DSN/credential is masked, long
  digit runs (phones, card numbers) are masked, and columns whose NAME
  suggests sensitive content (password, token, ssn, ...) are always
  replaced by a placeholder;
- known-sensitive keys (dsn, password, api_key, token, env, ...) are
  stripped from the payload whatever the caller passed in;
- the payload never contains a full dataset, an identifier of the local
  machine or a timestamp beyond the dataset label the user sees anyway.

The redaction is deliberately simple and conservative - it is a safety
net, not a guarantee. The interface text says exactly that.
"""

from __future__ import annotations

import json
import re
from typing import Any

from ai.mapping import source as source_module

# Keys that must never appear in the payload (defense in depth: the
# builders below never add them, this filter removes them anyway).
SENSITIVE_KEYS = ("dsn", "password", "passwd", "api_key", "apikey",
                  "secret", "token", "authorization", "env", "environ",
                  "credentials", "host", "port", "user", "username", "uri",
                  "url", "connection", "raw_dsn", "path")

# A URL/DSN-ish value: scheme://... - always masked.
_URL_PATTERN = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://")
# Long digit runs (>=7 digits) inside a value: phone numbers, card numbers.
_DIGIT_RUN_PATTERN = re.compile(r"\d{7,}")
_EMAIL_PATTERN = re.compile(r"^[^@\s]+@([^@\s]+)$")

REDACTED = "[redacted]"
MASKED = "[value hidden]"


def redact_sample(value: str, column_name: str = "") -> str:
    """Basic, conservative redaction of one representative value.

    - sensitive column names: the value is replaced entirely;
    - URL/DSN-like values: replaced entirely;
    - emails: local part masked, domain kept;
    - long digit runs: each run replaced by a mask;
    - anything else passes through unchanged (it is an aggregate top value
      the user reviewed in the payload preview).
    """
    text = str(value)
    if source_module.column_name_looks_sensitive(column_name):
        return REDACTED
    if _URL_PATTERN.match(text):
        return MASKED
    email = _EMAIL_PATTERN.match(text)
    if email:
        return f"***@{email.group(1)}"
    return _DIGIT_RUN_PATTERN.sub(MASKED, text)


def _strip_sensitive_keys(node: Any) -> Any:
    """Recursively drop known-sensitive keys from dicts in the payload."""
    if isinstance(node, dict):
        return {key: _strip_sensitive_keys(value)
                for key, value in node.items()
                if str(key).lower() not in SENSITIVE_KEYS}
    if isinstance(node, list):
        return [_strip_sensitive_keys(item) for item in node]
    return node


def build_samples(profile: dict | None, source_columns: list[str],
                  enabled: bool) -> dict[str, list[str]] | None:
    """Representative sample values per column (opt-in, redacted).

    ``profile`` is the profiling-engine profile of the selected dataset.
    Returns ``None`` when sampling is disabled - the payload then contains
    schema and statistics only. Every value passes
    :func:`redact_sample`; a column whose values were all redacted still
    appears (with the placeholder) so the model does not see a missing
    column.
    """
    if not enabled:
        return None
    samples: dict[str, list[str]] = {}
    for column in source_columns:
        raw = source_module.sample_values_for(profile, column)
        samples[column] = [redact_sample(value, column) for value in raw]
    return samples


def build_payload(source_schema: dict, destination_schema: dict,
                  existing_mapping: dict | None = None,
                  samples: dict[str, list[str]] | None = None) -> dict:
    """The complete mapping payload (already stripped of sensitive keys).

    ``source_schema``  - :func:`ai.mapping.source.build_source_schema`;
    ``destination_schema`` - :func:`ai.mapping.destination
    .extract_destination_schema` (only its safe fields are copied);
    ``existing_mapping`` - the configured ``column_mapping`` of THIS
    destination (DataFrame column -> destination column);
    ``samples`` - ``None`` (metadata only) or the output of
    :func:`build_samples`.
    """
    destination = {
        "type": destination_schema.get("type"),
        "display_name": destination_schema.get("display_name"),
        "schema": destination_schema.get("schema"),
        "table": destination_schema.get("table"),
        "file": destination_schema.get("file"),
        "columns": destination_schema.get("columns") or [],
        "primary_key": destination_schema.get("primary_key") or [],
    }
    payload: dict[str, Any] = {
        "task": "Propose a column mapping from the source dataset to the "
                "destination schema.",
        "source": source_schema,
        "destination": destination,
        "existing_mapping": dict(existing_mapping or {}),
        "include_sample_values": bool(samples),
    }
    if samples is not None:
        payload["sample_values"] = samples
    return _strip_sensitive_keys(payload)


def payload_as_text(payload: dict) -> str:
    """Compact JSON text of the payload (what the prompt template renders)."""
    return json.dumps(payload, indent=2, default=str)
