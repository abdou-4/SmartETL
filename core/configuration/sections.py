"""Whole-pipeline section accessors of the configuration document:
transforms, quality checks, execution settings and the optional AI
section (providers, API key env names).
"""

from __future__ import annotations

import copy
from typing import Any
from ruamel.yaml.comments import CommentedMap
from connectors.base import ConfigError

from core.configuration.common import (  # noqa: F401
    _as_commented_mapping,
    _pipeline_of,
)

def get_transforms(document: Any) -> list[dict]:
    """The configured ``pipeline.transforms`` as plain step dicts (4.2).

    Used by the AI Transformation Assistant to show the existing
    configuration and to build the payload. The returned dicts are deep
    copies; mutating them never touches the document.
    """
    transforms = _pipeline_of(document).get("transforms") or []
    if not isinstance(transforms, list):
        return []
    return [copy.deepcopy(dict(step)) for step in transforms
            if isinstance(step, dict)]

def set_transforms(document: Any, steps: list[dict]) -> None:
    """Replace the ``pipeline.transforms`` list of the pipeline (4.2).

    Used by the AI Transformation Assistant AFTER the user approved the
    final step list (append / selective replacement are computed by the
    caller - this function stores exactly the ordered list it receives).

    Everything else in the pipeline (sources, destinations, column
    mappings, quality rules, execution settings, AI settings) stays
    untouched. An empty list removes the key instead of storing an empty
    entry. The full list is validated by ``save_config`` (the same
    ``etl.validate_config`` the engine uses) - an invalid step list can
    never reach the YAML file.
    """
    pipeline = _pipeline_of(document)
    if not isinstance(steps, list):
        raise ConfigError("The transformation list must be a list of steps.")
    if not steps:
        if "transforms" in pipeline:
            del pipeline["transforms"]
        return
    pipeline["transforms"] = [_as_commented_mapping(dict(step))
                              for step in steps
                              if isinstance(step, dict)]

def get_quality(document: Any) -> dict:
    """The ``pipeline.quality`` section as a plain dictionary (4.3).

    Missing sections come back as ``{}`` (the engine applies its own
    defaults: enabled, report_only). The returned dict is a deep copy;
    mutating it never touches the document.
    """
    quality = _pipeline_of(document).get("quality")
    return copy.deepcopy(dict(quality)) if isinstance(quality, dict) else {}

def get_quality_checks(document: Any) -> list[dict]:
    """The configured ``pipeline.quality.checks`` as plain rule dicts (4.3).

    Used by the AI Data Quality Assistant to show the existing checks and
    to detect duplicate rule names. Deep copies; the document is never
    touched.
    """
    checks = get_quality(document).get("checks")
    if not isinstance(checks, list):
        return []
    return [copy.deepcopy(dict(check)) for check in checks
            if isinstance(check, dict)]

# Canonical key order of one quality check written by the service.
_QUALITY_CHECK_ORDER = ("name", "type", "column", "transformed_column",
                        "severity", "values", "minimum", "maximum",
                        "expected", "stage")

def _as_quality_check_mapping(check: dict) -> CommentedMap:
    """One quality rule dict as a CommentedMap in the canonical order."""
    ordered: dict[str, Any] = {}
    for key in _QUALITY_CHECK_ORDER:
        if key in check:
            ordered[key] = check[key]
    for key, value in check.items():
        if key not in ordered:
            ordered[key] = value
    return _as_commented_mapping(ordered)

def set_quality_checks(document: Any, checks: list[dict]) -> None:
    """Replace ``pipeline.quality.checks`` (4.3).

    Used by the AI Data Quality Assistant AFTER the user approved the
    proposed rules (this function stores exactly the list it receives -
    filtering approved entries is the caller's job).

    Everything else in the quality section (``enabled``,
    ``execution_mode``, ``duplicate_keys`` and every comment) stays
    untouched; a missing quality section is created with the ``checks``
    list alone (the engine's defaults apply: enabled, report_only).
    Sources, destinations, transforms, execution and AI settings are
    never modified. The full section is validated by ``save_config``
    through ``etl.validate_config`` - an invalid rule can never reach
    the YAML file.
    """
    pipeline = _pipeline_of(document)
    if not isinstance(checks, list):
        raise ConfigError("The quality checks must be a list of rules.")
    quality = pipeline.get("quality")
    if not isinstance(quality, dict):
        quality = CommentedMap()
        pipeline["quality"] = quality
    quality["checks"] = [_as_quality_check_mapping(dict(check))
                         for check in checks if isinstance(check, dict)]

# The canonical key order of the 'execution' section written by set_execution.
_EXECUTION_ORDER = ("batch", "retries", "state_path")

def get_execution(document: Any) -> dict:
    """The current raw ``pipeline.execution`` section (empty when absent)."""
    execution = _pipeline_of(document).get("execution")
    return dict(execution) if isinstance(execution, dict) else {}

def set_execution(document: Any, execution: dict) -> None:
    """Replace ``pipeline.execution`` (everything else untouched).

    An EMPTY dict removes the section - an empty execution section carries no
    information (batch disabled, default retries, default state path are all
    the engine's defaults). Unknown keys are not filtered here: save_config
    runs the engine's validate_config, which rejects them with a clear
    message before anything is written.
    """
    pipeline = _pipeline_of(document)
    if not execution:
        if "execution" in pipeline:
            del pipeline["execution"]
        return
    ordered: dict[str, Any] = {}
    for key in _EXECUTION_ORDER:
        if key in execution:
            ordered[key] = execution[key]
    for key, value in execution.items():
        if key not in ordered:
            ordered[key] = value
    pipeline["execution"] = _as_commented_mapping(ordered)

_AI_SECTION_ORDER = ("enabled", "default_provider", "providers")

def get_ai(document: Any) -> dict:
    """The current ``ai`` section merged with defaults (plain dict).

    A configuration without an ``ai`` section yields the defaults: AI
    disabled, no default provider activated, every provider configured but
    disabled.
    """
    from ai.config import normalize_ai_section
    return normalize_ai_section(document.get("ai"))

def set_ai(document: Any, ai: dict) -> None:
    """Replace the top-level ``ai`` section (everything else untouched).

    Structural validation happens here (provider names, per-provider keys);
    the full validation - including the engine-side checks - runs again in
    ``save_config`` before anything is written. API keys are never accepted
    in this structure: the only key-related field is ``api_key_env``, the
    NAME of the environment variable (keys themselves live in .env).
    """
    from ai.config import PROVIDER_NAMES, validate_ai_section
    if not isinstance(ai, dict):
        raise ConfigError("The AI settings must be a mapping.")
    errors = validate_ai_section(ai)
    if errors:
        raise ConfigError(
            "The AI settings are invalid - nothing was saved:\n- "
            + "\n- ".join(errors))
    ordered: dict[str, Any] = {}
    for key in _AI_SECTION_ORDER:
        if key in ai:
            ordered[key] = ai[key]
    for key, value in ai.items():
        if key not in ordered:
            ordered[key] = value
    providers = ordered.get("providers")
    if isinstance(providers, dict):
        canonical_providers = {}
        for name in PROVIDER_NAMES:
            if name in providers:
                entry = providers[name]
                entry_order = ("enabled", "model", "api_key_env")
                canonical_entry: dict[str, Any] = {}
                for key in entry_order:
                    if key in entry:
                        canonical_entry[key] = entry[key]
                for key, value in entry.items():
                    if key not in canonical_entry:
                        canonical_entry[key] = value
                canonical_providers[name] = _as_commented_mapping(
                    canonical_entry)
        ordered["providers"] = _as_commented_mapping(canonical_providers)
    document["ai"] = _as_commented_mapping(ordered)

def update_provider(document: Any, provider: str, settings: dict) -> None:
    """Update ONE provider's non-secret settings (enabled, model, key ref).

    The other two providers are untouched - configuring one provider never
    overwrites another provider's model settings or key reference. Pass the
    whole (validated) AI section through :func:`set_ai` to change the
    global switch or the default provider.
    """
    from ai.config import PROVIDER_NAMES
    if provider not in PROVIDER_NAMES:
        raise ConfigError(
            f"Unknown AI provider '{provider}' - supported providers: "
            f"{', '.join(PROVIDER_NAMES)}.")
    ai = get_ai(document)
    merged_entry = dict(ai["providers"].get(provider) or {})
    merged_entry.update(settings or {})
    ai["providers"][provider] = merged_entry
    set_ai(document, ai)
