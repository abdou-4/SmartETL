"""Central AI service (Phase 4.0).

The ONE entry point every current and future AI feature uses. Future
assistants (schema mapping, transformation recommendations, quality
explanations) call this service - they never instantiate provider SDK
clients, never read config.yaml themselves and never touch ``.env``.

Responsibilities:

- respect the global ``ai.enabled`` switch and per-provider switches;
- resolve the provider (requested name or the configured default), its
  model ID and its API key (from the process environment, loaded by the
  existing ``smartetl_env`` service);
- enforce request timeouts, normalize provider responses and exceptions;
- validate structured responses locally (pydantic / JSON Schema);
- record usage metadata (tokens, duration, status) without storing prompt
  content;
- NEVER log keys, never retry silently, never fall back to another
  provider.

Eligibility rules: the default provider must be globally enabled, enabled
itself, have a non-empty model ID and a configured API key. When the
configured default becomes unavailable the service raises a clear error -
it does NOT silently pick another provider, and it does NOT send requests
anywhere without an explicit selection.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

from ai.config import normalize_ai_section
from ai.exceptions import (AIAuthenticationError, AIConfigError,
                           AIDisabledError, AIError, AIResponseError,
                           AIStructuredOutputError)
from ai.providers import PROVIDER_REGISTRY, create_provider
from ai.providers.base import AIProvider
from ai.schemas import AIRequest, AIResponse, ConnectionTestResult
from ai.usage import get_tracker
from ai.validation import parse_and_validate, validate_structured

# Fallback chain, documented (README): a provider whose structured mode is
# less strict than JSON Schema (json_object / json_prompting) still runs
# the request and the answer is validated locally afterwards. There is no
# second attempt with different settings, and no other provider is tried.
_FALLBACK_NOTE = (
    "The selected provider does not offer strict schema-constrained output; "
    "JSON mode was requested and the answer was validated locally against "
    "the schema.")


class AIService:
    """Facade in front of the provider adapters (one instance per app run)."""

    def __init__(self, ai_settings: dict[str, Any],
                 usage_tracker=None) -> None:
        self.settings = normalize_ai_section(ai_settings)
        self._tracker = usage_tracker if usage_tracker is not None \
            else get_tracker()

    # ---- construction ----------------------------------------------------- #

    @classmethod
    def from_yaml(cls, config_path: str | Path) -> "AIService":
        """Build a service from the ``ai`` section of a configuration file.

        Uses PyYAML directly (a read-only peek) to stay independent of the
        ETL engine: importing :mod:`etl` from the AI layer would create a
        cycle, and AI must work even when the pipeline config is being
        edited.
        """
        import yaml
        path = Path(config_path)
        try:
            document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except FileNotFoundError as exc:
            raise AIConfigError(
                f"The configuration file {path} does not exist.") from exc
        except OSError as exc:
            raise AIConfigError(
                f"The configuration file {path} could not be read: "
                f"{exc.strerror or exc}.") from exc
        except yaml.YAMLError as exc:
            raise AIConfigError(
                f"The configuration file {path} is not valid YAML.") from exc
        return cls(document.get("ai") or {})

    # ---- state ------------------------------------------------------------ #

    @property
    def enabled(self) -> bool:
        """The global AI switch (default: disabled until the user turns it on)."""
        return bool(self.settings.get("enabled", False))

    def _require_enabled(self) -> None:
        if not self.enabled:
            raise AIDisabledError(
                "AI is disabled - enable it in the AI Settings page. No AI "
                "requests are sent while AI is disabled.")

    def provider_settings(self, name: str) -> dict[str, Any]:
        """The normalized settings of one provider (empty when unknown)."""
        providers = self.settings.get("providers") or {}
        entry = providers.get(name)
        return dict(entry) if isinstance(entry, dict) else {}

    # ---- provider resolution ---------------------------------------------- #

    def provider_status(self, name: str) -> dict[str, Any]:
        """Display-safe status of one provider (no key material).

        ``eligible_as_default`` mirrors the interface rule: globally enabled
        AI is not required for eligibility - only the provider's own state
        (enabled, model configured, key present).
        """
        settings = self.provider_settings(name)
        model = str(settings.get("model", "")).strip()
        key_var = str(settings.get("api_key_env", "")).strip()
        has_key = bool(os.environ.get(key_var, "").strip()) if key_var \
            else False
        enabled = bool(settings.get("enabled", False))
        provider_class = PROVIDER_REGISTRY.get(name)
        return {
            "name": name,
            "enabled": enabled,
            "model": model,
            "api_key_env": key_var,
            "key_configured": has_key,
            "eligible_as_default": enabled and bool(model) and has_key,
            "structured_mode": (getattr(provider_class.capabilities,
                                        "structured_mode", None)
                                if provider_class else None),
        }

    def default_provider_name(self) -> str:
        """The configured default provider name (structural, no checks)."""
        return str(self.settings.get("default_provider", "")).strip()

    def get_provider(self, provider_name: str | None = None) -> AIProvider:
        """Resolve and instantiate a ready-to-use provider adapter.

        Order of checks (each failure raises a distinct, display-safe
        error): global switch -> known provider name -> provider enabled ->
        model configured -> API key configured.
        """
        self._require_enabled()
        name = provider_name or self.default_provider_name()
        if not name:
            raise AIConfigError(
                "No AI provider was selected - choose a default provider "
                "in the AI Settings page.")
        if name not in PROVIDER_REGISTRY:
            raise AIConfigError(
                f"Unknown AI provider '{name}' - supported providers: "
                f"{', '.join(sorted(PROVIDER_REGISTRY))}.")
        settings = self.provider_settings(name)
        if not settings.get("enabled", False):
            raise AIDisabledError(
                f"The provider '{name}' is disabled - enable it in the AI "
                f"Settings page before sending requests to it.")
        model = str(settings.get("model", "")).strip()
        if not model:
            raise AIConfigError(
                f"The provider '{name}' has no model configured - set a "
                f"model ID in the AI Settings page.")
        key_var = str(settings.get("api_key_env", "")).strip()
        api_key = os.environ.get(key_var, "").strip() if key_var else ""
        if not api_key:
            raise AIAuthenticationError(
                f"The provider '{name}' has no API key configured - add it "
                f"in the AI Settings page (it is stored in .env as "
                f"{key_var or 'the provider variable'}).", provider=name)
        provider = create_provider(name, settings, api_key=api_key)
        errors = provider.validate_config()
        if errors:
            raise AIConfigError(
                f"The provider '{name}' configuration is invalid: "
                + " ".join(errors))
        return provider

    def get_default_provider(self) -> AIProvider:
        """The configured default provider, fully resolved."""
        return self.get_provider(None)

    def default_provider_availability(self) -> dict[str, Any]:
        """Why the configured default is (not) usable - for the UI warning.

        Never silently switches: the caller decides what to show.
        """
        name = self.default_provider_name()
        if not name:
            return {"ok": False, "reason": "No default provider is selected."}
        status = self.provider_status(name)
        if not status["enabled"]:
            return {"ok": False, "reason": f"The default provider '{name}' "
                    f"is disabled."}
        if not status["model"]:
            return {"ok": False, "reason": f"The default provider '{name}' "
                    f"has no model configured."}
        if not status["key_configured"]:
            return {"ok": False, "reason": f"The default provider '{name}' "
                    f"has no API key configured."}
        return {"ok": True, "reason": "", "status": status}

    # ---- requests --------------------------------------------------------- #

    def generate(self, request: AIRequest) -> AIResponse:
        """Run a text-generation request through the resolved provider."""
        provider = self.get_provider(request.provider)
        model = request.model or provider.model
        started = time.monotonic()
        try:
            response = provider.generate(request)
        except AIError as exc:
            self._tracker.record(
                provider=provider.name, model=model,
                task_name=request.task_name, duration_ms=self._elapsed(started),
                status="failed", error_category=exc.category)
            raise
        self._tracker.record(
            provider=provider.name, model=model, task_name=request.task_name,
            duration_ms=self._elapsed(started), status="success",
            input_tokens=response.usage.input_tokens if response.usage else None,
            output_tokens=response.usage.output_tokens if response.usage else None,
            total_tokens=response.usage.total_tokens if response.usage else None)
        return response

    def generate_structured(self, request: AIRequest,
                            schema: Any) -> AIResponse:
        """Run a structured request and validate the answer locally.

        The provider's structured capability decides how the request is
        sent (schema-constrained for Gemini, JSON mode for Groq and
        OpenRouter); the answer is ALWAYS validated here - a model returning
        pretty but invalid JSON fails with :class:`AIStructuredOutputError`.
        """
        provider = self.get_provider(request.provider)
        model = request.model or provider.model
        started = time.monotonic()
        try:
            response = provider.generate_structured(request, schema)
        except AIResponseError as exc:
            self._tracker.record(
                provider=provider.name, model=model,
                task_name=request.task_name, duration_ms=self._elapsed(started),
                status="failed", error_category=exc.category)
            raise AIStructuredOutputError(
                f"{exc} The selected provider/model may not support "
                f"structured output - report this limitation, do not retry "
                f"blindly.", provider=provider.name) from exc
        except AIError as exc:
            self._tracker.record(
                provider=provider.name, model=model,
                task_name=request.task_name, duration_ms=self._elapsed(started),
                status="failed", error_category=exc.category)
            raise

        validated, error = (
            validate_structured(response.structured, schema)
            if response.structured is not None
            else parse_and_validate(response.text, schema))
        if error:
            self._tracker.record(
                provider=provider.name, model=model,
                task_name=request.task_name, duration_ms=self._elapsed(started),
                status="failed", error_category="structured_output")
            raise AIStructuredOutputError(
                f"{error} The structured response was validated locally and "
                f"did not pass - nothing was executed or forwarded.",
                provider=provider.name)

        if response.structured is None:
            response.structured = validated
        if provider.capabilities.structured_mode != "json_schema":
            response.finish_reason = response.finish_reason or ""
            response.finish_reason = (response.finish_reason + " "
                                      if response.finish_reason else "") \
                + "json_mode_fallback"
            response.text = (response.text or "")  # text kept as-is
        self._tracker.record(
            provider=provider.name, model=model, task_name=request.task_name,
            duration_ms=self._elapsed(started), status="success",
            input_tokens=response.usage.input_tokens if response.usage else None,
            output_tokens=response.usage.output_tokens if response.usage else None,
            total_tokens=response.usage.total_tokens if response.usage else None)
        return response

    def validate_response(self, response: AIResponse, schema: Any) -> Any:
        """Public local validation of a (normalized) response."""
        validated, error = (
            validate_structured(response.structured, schema)
            if response.structured is not None
            else parse_and_validate(response.text, schema))
        if error:
            raise AIStructuredOutputError(error)
        return validated

    # ---- connection testing / usage --------------------------------------- #

    def test_provider(self, provider_name: str) -> ConnectionTestResult:
        """Run a provider connection test (safe to display).

        The test respects the global AI switch and the provider switch:
        with AI disabled no request leaves the machine (the interface shows
        this instead of offering a button that would always fail).
        """
        self._require_enabled()
        if provider_name not in PROVIDER_REGISTRY:
            raise AIConfigError(
                f"Unknown AI provider '{provider_name}' - supported "
                f"providers: {', '.join(sorted(PROVIDER_REGISTRY))}.")
        provider = self.get_provider(provider_name)
        result = provider.test_connection()
        self._tracker.record(
            provider=provider_name, model=result.model,
            task_name="connection_test", duration_ms=result.duration_ms,
            status="success" if result.ok else "failed",
            error_category=None if result.ok else result.category)
        return result

    def get_usage(self) -> dict[str, Any]:
        """The aggregate usage summary (metadata only, no prompt content)."""
        return self._tracker.summary()

    def usage_recent(self, limit: int = 10) -> list[dict[str, Any]]:
        """Recent request records, newest first."""
        return self._tracker.recent(limit)

    # ---- helpers ---------------------------------------------------------- #

    @staticmethod
    def _elapsed(started: float) -> float:
        return round((time.monotonic() - started) * 1000, 1)
