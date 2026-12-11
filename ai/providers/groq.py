"""Groq adapter (Phase 4.0).

Uses the official Groq Python SDK (``groq``), imported lazily.

Honest capability reporting:

- text generation: chat completions;
- structured output: ``json_object`` - JSON mode
  (``response_format={"type": "json_object"}``), which produces valid JSON
  without schema-level guarantees. The answer is always validated locally
  by the service; a schema-driven failure is reported as such. Groq models
  differ in JSON-mode support - a model that rejects it surfaces a clear
  provider error, never a silent fallback;
- usage metadata: reported when the model returns it;
- model discovery: supported through the SDK's ``models.list()``.

Timeouts are enforced per client and SDK retries are disabled
(``max_retries=0``) - no hidden retry loop, no automatic fallback.
"""

from __future__ import annotations

import time
from typing import Any, ClassVar

from ai.exceptions import AIError
from ai.providers.base import AIProvider, normalize_openai_like_error
from ai.schemas import AIRequest, AIResponse, ConnectionTestResult, \
    ProviderCapabilities, UsageInfo


def _make_client(api_key: str, timeout: float):
    """Create a Groq client (module level so tests can mock it)."""
    from groq import Groq
    return Groq(api_key=api_key, timeout=timeout, max_retries=0)


class GroqProvider(AIProvider):
    name: ClassVar[str] = "groq"
    display_name: ClassVar[str] = "Groq"
    capabilities: ClassVar[ProviderCapabilities] = ProviderCapabilities(
        display_name="Groq",
        structured_mode="json_object",
        supports_list_models=True,
        supports_usage=True,
        description=("Official Groq SDK. Structured output uses JSON mode; "
                     "the response is validated locally."))

    # ---- client ----------------------------------------------------------- #

    def _client(self, timeout: float):
        return _make_client(self.require_key(), timeout)

    # ---- generation ------------------------------------------------------- #

    def _generate(self, request: AIRequest) -> AIResponse:
        client = self._client(request.timeout)
        model = request.model or self.model
        messages: list[dict[str, str]] = []
        if request.system_instructions:
            messages.append({"role": "system",
                             "content": request.system_instructions})
        messages.append({"role": "user", "content": request.user_content})
        kwargs: dict[str, Any] = {}
        if request.max_tokens:
            kwargs["max_tokens"] = request.max_tokens
        if getattr(request, "schema", None) is not None:
            # Structured path: JSON mode (valid JSON, schema checked locally).
            kwargs["response_format"] = {"type": "json_object"}

        start = time.monotonic()
        response = client.chat.completions.create(
            model=model, messages=messages, **kwargs)
        duration_ms = round((time.monotonic() - start) * 1000, 1)

        choice = response.choices[0] if response.choices else None
        text = getattr(choice.message, "content", None) if choice else None
        return AIResponse(
            provider=self.name,
            model=getattr(response, "model", None) or model,
            text=text,
            usage=self._usage(getattr(response, "usage", None)),
            duration_ms=duration_ms,
            finish_reason=getattr(choice, "finish_reason", None),
            request_id=getattr(response, "id", None) or "")

    # ---- helpers ---------------------------------------------------------- #

    @staticmethod
    def _usage(usage: Any) -> UsageInfo | None:
        if usage is None:
            return None
        return UsageInfo(
            input_tokens=getattr(usage, "prompt_tokens", None),
            output_tokens=getattr(usage, "completion_tokens", None),
            total_tokens=getattr(usage, "total_tokens", None))

    # ---- testing / discovery ---------------------------------------------- #

    def _test_connection(self) -> ConnectionTestResult:
        """Lightweight check: the models list endpoint (no generation)."""
        import time
        start = time.monotonic()
        client = self._client(self.default_timeout)
        try:
            ids = [model.id for model in client.models.list()][:5]
        finally:
            duration_ms = round((time.monotonic() - start) * 1000, 1)
        detail = ("Connection successful: Groq API is reachable and the "
                  "API key is accepted.")
        if ids:
            detail += f" Example models: {', '.join(ids)}."
        return ConnectionTestResult(
            provider=self.name, ok=True, category="success",
            detail=detail, duration_ms=duration_ms, model=self.model or None,
            used_generation_request=False, may_consume_quota=False)

    def _list_models(self) -> list[str]:
        client = self._client(self.default_timeout)
        return [model.id for model in client.models.list()]

    # ---- error mapping ---------------------------------------------------- #

    def normalize_exception(self, exc: Exception) -> AIError:
        import groq
        return normalize_openai_like_error(exc, self.name, groq)
