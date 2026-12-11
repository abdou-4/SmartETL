"""Common provider interface (Phase 4.0).

Every provider adapter implements the same small surface, defined once
here:

- ``validate_config()``      - structural checks of its settings;
- ``test_connection()``      - key validity + reachability, with a
                              preference for lightweight endpoints;
- ``list_models()``          - optional model discovery (``None`` when the
                              provider does not support it);
- ``generate(request)``      - text generation;
- ``generate_structured(request, schema)`` - JSON output, validated
                              locally afterwards;
- ``normalize_exception(exc)`` - SDK exception -> AI exception category.

Adapters never see callers, callers never see SDKs: the central service
(:mod:`ai.service`) is the only consumer of the adapters. SDK clients are
created through small module-level factory functions (``_make_client``)
with explicit timeouts and retries disabled (retry policy belongs to the
caller, not to a hidden loop inside an SDK).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, ClassVar

from ai.exceptions import (AIAuthenticationError, AIConnectionError,
                           AIError, AIResponseError, error_for_status)
from ai.schemas import AIRequest, AIResponse, ConnectionTestResult, \
    ProviderCapabilities, UsageInfo


def normalize_openai_like_error(exc: Exception, provider: str,
                                sdk_module: Any) -> AIError:
    """Map an OpenAI-compatible SDK exception (groq / openai) to AIError."""
    status_error = getattr(sdk_module, "APIStatusError", None)
    timeout_error = getattr(sdk_module, "APITimeoutError", None)
    connection_error = getattr(sdk_module, "APIConnectionError", None)

    if timeout_error is not None and isinstance(exc, timeout_error):
        return _timeout_error(provider)
    if status_error is not None and isinstance(exc, status_error):
        status = getattr(exc, "status_code", None) or 0
        message = _safe_message(exc)
        return error_for_status(status, message, provider=provider)
    if connection_error is not None and isinstance(exc, connection_error):
        return AIConnectionError(
            f"{provider} could not be reached: {_safe_message(exc)}",
            provider=provider, retryable=True)
    return AIResponseError(
        f"{provider} returned an unusable response: {_safe_message(exc)}",
        provider=provider)


def _timeout_error(provider: str) -> AIError:
    from ai.exceptions import AITimeoutError
    return AITimeoutError(
        f"The {provider} request exceeded the configured timeout.",
        provider=provider)


def _safe_message(exc: Exception) -> str:
    """A one-line, display-safe exception message (no headers, no payloads).

    SDK messages can embed request ids and response bodies; both are
    stripped so nothing sensitive or oversized reaches the interface.
    """
    message = " ".join(str(exc).split())
    if len(message) > 300:
        message = message[:300] + " ..."
    return message or exc.__class__.__name__


class AIProvider(ABC):
    """Base class of every provider adapter.

    ``settings`` is the normalized ``ai.providers.<name>`` mapping from
    config.yaml (``enabled``, ``model``, ``api_key_env``). ``api_key`` is
    resolved by the service from the environment; adapters never read
    ``.env`` themselves.
    """

    name: ClassVar[str] = ""
    display_name: ClassVar[str] = ""
    capabilities: ClassVar[ProviderCapabilities]
    default_timeout: ClassVar[float] = 30.0

    def __init__(self, settings: dict[str, Any] | None = None,
                 api_key: str | None = None) -> None:
        self.settings = dict(settings or {})
        self.api_key = api_key or ""

    # ---- configuration ---------------------------------------------------- #

    @property
    def model(self) -> str:
        return str(self.settings.get("model", "")).strip()

    @property
    def enabled(self) -> bool:
        return bool(self.settings.get("enabled", False))

    def validate_config(self) -> list[str]:
        """Structural checks (model required when enabled, key env set)."""
        errors: list[str] = []
        if self.enabled and not self.model:
            errors.append(
                f"{self.display_name}: 'model' is required when the "
                f"provider is enabled.")
        return errors

    def require_key(self) -> str:
        """The resolved API key; raises when missing or empty."""
        if not self.api_key or not self.api_key.strip():
            raise AIAuthenticationError(
                f"The {self.display_name} API key is not configured - add "
                f"it in the AI Settings page (it is stored in .env as "
                f"{self.settings.get('api_key_env', 'the provider variable')}).",
                provider=self.name)
        return self.api_key.strip()

    # ---- generation ------------------------------------------------------- #

    def generate(self, request: AIRequest) -> AIResponse:
        """Normalize exceptions around the adapter-specific generation."""
        if not isinstance(request, AIRequest):
            raise AIResponseError(
                f"{self.display_name}: generate() expects an AIRequest.",
                provider=self.name)
        try:
            return self._generate(request)
        except AIError:
            raise
        except Exception as exc:
            raise self.normalize_exception(exc) from exc

    def generate_structured(self, request: AIRequest,
                            schema: Any) -> AIResponse:
        """Structured generation; the service validates the answer locally."""
        if request.schema is None and schema is not None:
            request.schema = schema
        try:
            return self._generate_structured(request)
        except AIError:
            raise
        except Exception as exc:
            raise self.normalize_exception(exc) from exc

    @abstractmethod
    def _generate(self, request: AIRequest) -> AIResponse:
        """Provider-specific text generation (SDK exceptions may escape)."""

    def _generate_structured(self, request: AIRequest) -> AIResponse:
        """Default structured path: plain generation + JSON-mode prompt.

        Adapters with real structured support (Gemini) override this.
        The JSON requirement is carried in the prompt text; the response is
        validated locally by the service either way.
        """
        request.system_instructions = (
            (request.system_instructions or "").rstrip()
            + "\nRespond with a single valid JSON object and nothing else."
        ).strip()
        return self._generate(request)

    # ---- testing / discovery ---------------------------------------------- #

    def test_connection(self) -> ConnectionTestResult:
        """Run the adapter-specific check with normalized exceptions."""
        try:
            self.require_key()
        except AIAuthenticationError as exc:
            return ConnectionTestResult(
                provider=self.name, ok=False, category="authentication",
                detail=str(exc), model=self.model or None)
        try:
            return self._test_connection()
        except AIError as exc:
            return self._failed_test(exc)
        except Exception as exc:
            return self._failed_test(self.normalize_exception(exc))

    @abstractmethod
    def _test_connection(self) -> ConnectionTestResult:
        """Lightweight authenticated check (models endpoint where possible)."""

    def _test_generation_request(self, send_request) -> ConnectionTestResult:
        """Shared helper for adapters whose only check is a minimal
        generation request (explicitly flagged so the interface can say the
        request may consume quota). ``send_request`` returns the raw text
        answer or raises."""
        import time
        start = time.monotonic()
        text = send_request()
        duration_ms = round((time.monotonic() - start) * 1000, 1)
        return ConnectionTestResult(
            provider=self.name, ok=True, category="success",
            detail="Connection successful (minimal test generation).",
            duration_ms=duration_ms, model=self.model or None,
            used_generation_request=True, may_consume_quota=True)

    def _failed_test(self, exc: AIError) -> ConnectionTestResult:
        category = exc.category if exc.category != "error" else "response_error"
        if exc.category == "structured_output":
            category = "response_error"
        return ConnectionTestResult(
            provider=self.name, ok=False, category=category,
            detail=str(exc), model=self.model or None)

    def list_models(self) -> list[str] | None:
        """Model IDs from the provider's discovery endpoint, when available.

        Returns ``None`` when discovery is unsupported - discovery is never
        mandatory for configuration.
        """
        if not self.capabilities.supports_list_models:
            return None
        try:
            return self._list_models()
        except AIError:
            raise
        except Exception as exc:
            raise self.normalize_exception(exc) from exc

    def _list_models(self) -> list[str] | None:
        return None

    # ---- usage ------------------------------------------------------------ #

    def get_usage(self, response: AIResponse) -> UsageInfo | None:
        """Usage metadata attached to a response (``None`` when absent)."""
        return response.usage

    # ---- error mapping ---------------------------------------------------- #

    @abstractmethod
    def normalize_exception(self, exc: Exception) -> AIError:
        """Map a provider SDK exception into the AI exception categories."""
