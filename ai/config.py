"""AI configuration parsing and validation (Phase 4.0).

This module is the SINGLE definition of the ``ai:`` top-level configuration
section. It is deliberately dependency-free (standard library only) so it
can be imported by ``etl.validate_config`` without pulling any AI SDK -
a broken or missing AI setup must never affect the ETL engine.

The ``ai`` section (structural example):

    ai:
      enabled: false
      default_provider: gemini
      providers:
        gemini:
          enabled: true
          model: my-configured-model-id
          api_key_env: GEMINI_API_KEY

Validation rules enforced here (structural only - API key presence is a
runtime/env concern and is deliberately NOT a YAML validation error, so a
config without a key stays valid and ETL runs keep working):

- the section must be a mapping when present;
- ``enabled`` must be a boolean;
- ``default_provider`` must be one of the registered provider names;
- every provider entry must be a known provider name and a mapping;
- per provider: ``enabled`` boolean, ``model`` a non-empty string when the
  provider is enabled, ``api_key_env`` a non-empty string, no unknown keys;
- unknown keys at the section level are rejected (typos must not vanish).

Everything unrelated to AI is untouched - the section only ADDS one optional
top-level mapping and existing configuration files without ``ai:`` remain
valid exactly as before.
"""

from __future__ import annotations

from typing import Any

# The three supported providers - identical to ai.providers.PROVIDER_REGISTRY
# but without importing the adapters (which would pull the SDK modules).
PROVIDER_NAMES: tuple[str, ...] = ("gemini", "groq", "openrouter")

# Canonical key order when the interface writes the section.
_SECTION_ORDER = ("enabled", "default_provider", "providers")
_PROVIDER_KEYS = ("enabled", "model", "api_key_env")

# Per-provider default settings written by the interface (all providers are
# configured-but-disabled until the user turns them on through the UI).
DEFAULT_PROVIDER_SETTINGS: dict[str, dict[str, Any]] = {
    name: {"enabled": False, "model": "", "api_key_env": f"{name.upper()}_API_KEY"}
    for name in PROVIDER_NAMES
}

# Default environment variable per provider - the ONLY names the AI layer
# reads; API keys are never stored in config.yaml.
API_KEY_ENV_VARS: dict[str, str] = {
    "gemini": "GEMINI_API_KEY",
    "groq": "GROQ_API_KEY",
    "openrouter": "OPENROUTER_API_KEY",
}


def normalize_ai_section(raw: Any) -> dict[str, Any]:
    """Merge an ``ai`` section with the defaults (no validation).

    Missing keys are filled with the defaults above; the raw values win
    when present. Returns a plain dictionary (the caller's dict is copied,
    never mutated). Unknown content is carried through unchanged so the
    validator - not the normalizer - decides what is an error.
    """
    merged: dict[str, Any] = {"enabled": False, "default_provider": "gemini"}
    providers: dict[str, Any] = {}
    for name in PROVIDER_NAMES:
        entry = DEFAULT_PROVIDER_SETTINGS[name].copy()
        if isinstance(raw, dict):
            providers_raw = raw.get("providers")
            if isinstance(providers_raw, dict) \
                    and isinstance(providers_raw.get(name), dict):
                entry.update(providers_raw[name])
        providers[name] = entry
    merged["providers"] = providers
    if not isinstance(raw, dict):
        return merged
    merged["enabled"] = raw.get("enabled", False)
    merged["default_provider"] = raw.get("default_provider", "gemini")
    # Carry extra unknown providers/keys through so validation can report them.
    providers_raw = raw.get("providers")
    if isinstance(providers_raw, dict):
        for name, entry in providers_raw.items():
            if name not in providers:
                providers[name] = entry
    for key, value in raw.items():
        if key not in ("enabled", "default_provider", "providers"):
            merged[key] = value
    return merged


def validate_ai_section(raw: Any) -> list[str]:
    """Validate an ``ai`` section; returns human-readable error lines.

    An absent section (``None``) is valid - AI is optional. The checks are
    structural only; whether an API key is actually configured is checked at
    request time by the AI service (never here, so YAML validity does not
    depend on environment state).
    """
    errors: list[str] = []
    if raw is None or raw == {}:
        return errors
    if not isinstance(raw, dict):
        errors.append(f"'ai' section must be a mapping, got {raw!r}.")
        return errors

    for key in ("enabled", "default_provider", "providers"):
        if key not in raw:
            errors.append(f"'ai.{key}' is required when an 'ai' section is "
                          f"present (AI settings are written by the AI "
                          f"Settings page of the interface).")

    if "enabled" in raw and not isinstance(raw["enabled"], bool):
        errors.append("'ai.enabled' must be true or false.")

    default_provider = raw.get("default_provider")
    if "default_provider" in raw:
        if not isinstance(default_provider, str) \
                or default_provider not in PROVIDER_NAMES:
            errors.append(
                f"'ai.default_provider' must be one of: "
                f"{', '.join(PROVIDER_NAMES)} (got {default_provider!r}).")

    providers = raw.get("providers")
    if "providers" in raw:
        if not isinstance(providers, dict) or not providers:
            errors.append(
                "'ai.providers' must be a mapping of provider name -> "
                "settings.")
        else:
            for name, entry in providers.items():
                if name not in PROVIDER_NAMES:
                    errors.append(
                        f"'ai.providers.{name}': unknown provider. "
                        f"Supported providers: {', '.join(PROVIDER_NAMES)}.")
                    continue
                if not isinstance(entry, dict):
                    errors.append(
                        f"'ai.providers.{name}' must be a mapping, got "
                        f"{entry!r}.")
                    continue
                if "enabled" in entry and not isinstance(entry["enabled"], bool):
                    errors.append(
                        f"'ai.providers.{name}.enabled' must be true or false.")
                if "model" in entry and not isinstance(entry["model"], str):
                    errors.append(
                        f"'ai.providers.{name}.model' must be a string "
                        f"model ID.")
                if "api_key_env" in entry and (not isinstance(entry["api_key_env"], str)
                                               or not entry["api_key_env"].strip()):
                    errors.append(
                        f"'ai.providers.{name}.api_key_env' must be a "
                        f"non-empty environment variable name.")
                for key in set(entry) - set(_PROVIDER_KEYS):
                    errors.append(
                        f"'ai.providers.{name}': unknown option '{key}'.")
                if entry.get("enabled"):
                    if not entry.get("model"):
                        errors.append(
                            f"'ai.providers.{name}.model' is required when "
                            f"the provider is enabled - configure a model "
                            f"ID in the AI Settings page.")
                    if not entry.get("api_key_env"):
                        errors.append(
                            f"'ai.providers.{name}.api_key_env' is required "
                            f"when the provider is enabled.")

    for key in set(raw) - set(_SECTION_ORDER):
        errors.append(f"'ai': unknown option '{key}'.")

    # NOTE: a provider that is disabled (or has no key yet) MAY remain the
    # configured default - that is a runtime/UI concern, not a YAML error.
    # The AI service refuses requests through an unusable default with a
    # clear message and never silently switches providers; the interface
    # shows a warning instead of re-writing the user's selection.
    return errors
