"""Google Gemini adapter (Phase 4.0).

Uses the official Google Gen AI SDK (``google-genai``), imported lazily so
the package stays importable (and fully testable with mocks) without the
SDK installed.

Honest capability reporting:

- text generation: supported;
- structured output: ``json_schema`` - the Gemini API accepts a
  ``responseJsonSchema`` (JSON-Schema dict). Pydantic model classes are
  converted with ``model_json_schema()`` first: the SDK's processed
  ``responseSchema`` path rejects ``additionalProperties`` on the Gemini
  Developer API with a local ValueError, which breaks contracts with
  flexible dict fields (e.g. the quality assistant's
  ``RecommendedAction.parameters``). The raw JSON-Schema field passes the
  generated schema through verbatim. Models differ in schema support: a
  model that rejects schema-constrained output surfaces a clear response
  error - it is never silently re-sent without the schema;
- usage metadata: reported when the model returns it (``None`` otherwise);
- model discovery: supported through the SDK's ``models.list()``.

Timeouts are enforced per client (``http_options.timeout``, milliseconds)
and SDK retries are not configured - error handling is explicit.
"""

from __future__ import annotations

import time
from typing import Any, ClassVar

from ai.exceptions import (AIError, AIResponseError, AITimeoutError,
                           AIConnectionError, error_for_status)
from ai.providers.base import AIProvider, _safe_message
from ai.schemas import AIRequest, AIResponse, ConnectionTestResult, \
    ProviderCapabilities
from ai.validation import json_schema_for

# Gemini caps the timeout at 600000 ms; the interface default (30 s) stays
# far below that.
_MAX_TIMEOUT_MS = 600_000


def _make_client(api_key: str, timeout: float):
    """Create a Gen AI client (module level so tests can mock it)."""
    from google import genai
    timeout_ms = min(int(timeout * 1000), _MAX_TIMEOUT_MS)
    return genai.Client(api_key=api_key,
                        http_options={"timeout": timeout_ms})


class GeminiProvider(AIProvider):
    name: ClassVar[str] = "gemini"
    display_name: ClassVar[str] = "Google Gemini"
    capabilities: ClassVar[ProviderCapabilities] = ProviderCapabilities(
        display_name="Google Gemini",
        structured_mode="json_schema",
        supports_list_models=True,
        supports_usage=True,
        description=("Official Google Gen AI SDK. Structured output uses "
                     "the API response schema; model support varies."))

    # ---- client ----------------------------------------------------------- #

    def _client(self, timeout: float):
        return _make_client(self.require_key(), timeout)

    # ---- generation ------------------------------------------------------- #

    def _generate(self, request: AIRequest) -> AIResponse:
        from google.genai import types

        client = self._client(request.timeout)
        model = request.model or self.model
        config: dict[str, Any] = {}
        if request.system_instructions:
            config["system_instruction"] = request.system_instructions
        if request.max_tokens:
            config["max_output_tokens"] = request.max_tokens
        if getattr(request, "schema", None) is not None:
            # Structured path (also used when the service delegates a
            # structured request to plain generate with a schema set).
            config["response_mime_type"] = "application/json"
            # Both schema forms go through ``response_json_schema``: the
            # SDK's processed ``response_schema`` path converts a pydantic
            # class to a ``types.Schema`` and REJECTS the generated
            # ``additionalProperties`` on the Gemini Developer API with a
            # local ValueError before any generation happens - which broke
            # contracts with flexible dict fields (e.g.
            # ``RecommendedAction.parameters`` in the quality assistant).
            # ``response_json_schema`` is forwarded verbatim by the SDK as
            # ``responseJsonSchema`` for pydantic-generated JSON Schema
            # (``model_json_schema()``) and for plain dict schemas alike.
            # Local validation against the ORIGINAL pydantic model still
            # happens in ``ai.service.generate_structured`` afterwards.
            json_schema = json_schema_for(request.schema)
            if json_schema is not None:
                config["response_json_schema"] = json_schema

        start = time.monotonic()
        try:
            response = client.models.generate_content(
                model=model,
                contents=[request.user_content],
                config=types.GenerateContentConfig(**config) if config else None,
            )
        except ValueError as exc:
            # SDK raises ValueError when the response has no text (safety
            # block or empty candidate) - normalize to a response error.
            raise AIResponseError(
                f"Gemini returned no usable text: {_safe_message(exc)}",
                provider=self.name) from exc
        duration_ms = round((time.monotonic() - start) * 1000, 1)

        text = response.text if isinstance(response.text, str) else None
        finish_reason = self._finish_reason(response)
        usage = self._usage(response)
        return AIResponse(
            provider=self.name, model=getattr(response, "model_version", None)
            or model, text=text, usage=usage, duration_ms=duration_ms,
            finish_reason=finish_reason)

    def _generate_structured(self, request: AIRequest) -> AIResponse:
        if request.schema is None:
            return self._generate(request)
        return self._generate(request)

    # ---- helpers ---------------------------------------------------------- #

    @staticmethod
    def _finish_reason(response: Any) -> str | None:
        try:
            candidates = response.candidates or []
            if candidates and candidates[0].finish_reason is not None:
                raw = candidates[0].finish_reason
                if isinstance(raw, str):
                    return raw
                value = getattr(raw, "value", None)
                if value is not None:
                    return str(value)
                return str(raw).split(".")[-1]
        except Exception:      # never invent - missing stays missing
            return None
        return None

    @staticmethod
    def _usage(response: Any) -> Any:
        try:
            metadata = response.usage_metadata
            if metadata is None:
                return None
            from ai.schemas import UsageInfo
            return UsageInfo(
                input_tokens=metadata.prompt_token_count,
                output_tokens=metadata.candidates_token_count,
                total_tokens=metadata.total_token_count)
        except Exception:
            return None

    # ---- testing / discovery ---------------------------------------------- #

    def _test_connection(self) -> ConnectionTestResult:
        """Lightweight check: the models list endpoint (no generation, no
        usage quota consumed)."""
        import time
        start = time.monotonic()
        client = self._client(self.default_timeout)
        try:
            names = [model.name for model in client.models.list()][:5]
        finally:
            duration_ms = round((time.monotonic() - start) * 1000, 1)
        detail = ("Connection successful: Gemini API is reachable and the "
                  "API key is accepted.")
        if names:
            detail += f" Example models: {', '.join(names)}."
        return ConnectionTestResult(
            provider=self.name, ok=True, category="success",
            detail=detail, duration_ms=duration_ms, model=self.model or None,
            used_generation_request=False, may_consume_quota=False)

    def _list_models(self) -> list[str]:
        client = self._client(self.default_timeout)
        return [model.name for model in client.models.list()]

    # ---- error mapping ---------------------------------------------------- #

    def normalize_exception(self, exc: Exception) -> AIError:
        import requests

        if isinstance(exc, AIError):
            return exc
        if isinstance(exc, requests.exceptions.Timeout):
            return AITimeoutError(
                "The Gemini request exceeded the configured timeout.",
                provider=self.name)
        if isinstance(exc, requests.exceptions.ConnectionError):
            return AIConnectionError(
                f"Gemini could not be reached: {_safe_message(exc)}",
                provider=self.name, retryable=True)

        # google.genai.errors: ClientError (4xx, has .code/.status) and
        # ServerError (5xx), both subclasses of APIError.
        code = getattr(exc, "code", None)
        message = _safe_message(exc)
        if code is not None and isinstance(code, int):
            if code == 429:
                mapped = error_for_status(429, message, provider=self.name)
            else:
                mapped = error_for_status(code, message, provider=self.name)
            return mapped
        module = type(exc).__module__ or ""
        if "google.genai.errors" in module and "Server" in type(exc).__name__:
            return AIConnectionError(
                f"Gemini server error: {message}",
                provider=self.name, retryable=True)
        return AIResponseError(
            f"Gemini returned an unusable response: {message}",
            provider=self.name)
