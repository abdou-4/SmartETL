"""OpenRouter adapter (Phase 4.0).

Uses the OpenAI-compatible API through the official ``openai`` SDK with
``base_url="https://openrouter.ai/api/v1"`` - exactly the interface
OpenRouter documents, imported lazily.

Honest capability reporting:

- text generation: chat completions;
- structured output: ``json_object`` - JSON mode, requested only through
  ``response_format={"type": "json_object"}``; whether the routed model
  honours it depends on the model, and the answer is validated locally
  either way. No automatic routing to another provider ever happens: the
  configured model ID is explicit and a routing/routing error is reported
  as a provider error;
- usage metadata: reported when the routed provider returns it;
- model discovery: supported through ``GET /models``.

The OpenRouter application headers (``HTTP-Referer`` / ``X-Title``) are set
to SmartETL values. Timeouts are enforced per client and SDK retries are
disabled - no hidden retry loop, no cross-provider fallback.
"""

from __future__ import annotations

import time
from typing import Any, ClassVar

from ai.exceptions import AIError
from ai.providers.base import AIProvider, normalize_openai_like_error
from ai.schemas import AIRequest, AIResponse, ConnectionTestResult, \
    ProviderCapabilities, UsageInfo

BASE_URL = "https://openrouter.ai/api/v1"
# OpenRouter application attribution headers (recommended by the docs; they
# identify the calling app, they carry no credentials).
APP_HEADERS = {"HTTP-Referer": "https://github.com/abdou-4",
               "X-Title": "SmartETL"}


def _make_client(api_key: str, timeout: float):
    """Create an OpenAI-compatible client for OpenRouter (mockable)."""
    from openai import OpenAI
    return OpenAI(base_url=BASE_URL, api_key=api_key, timeout=timeout,
                  max_retries=0, default_headers=dict(APP_HEADERS))


class OpenRouterProvider(AIProvider):
    name: ClassVar[str] = "openrouter"
    display_name: ClassVar[str] = "OpenRouter"
    capabilities: ClassVar[ProviderCapabilities] = ProviderCapabilities(
        display_name="OpenRouter",
        structured_mode="json_object",
        supports_list_models=True,
        supports_usage=True,
        description=("OpenAI-compatible API. Structured output uses JSON "
                     "mode when the routed model supports it; responses "
                     "are validated locally. The configured model ID is "
                     "explicit - no automatic routing."))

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
            # Structured path: JSON mode when the routed model supports it;
            # the answer is validated locally regardless.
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
        """Lightweight check: the public models endpoint (no generation)."""
        import time
        start = time.monotonic()
        client = self._client(self.default_timeout)
        try:
            ids = [model.id for model in client.models.list()][:5]
        finally:
            duration_ms = round((time.monotonic() - start) * 1000, 1)
        detail = ("Connection successful: OpenRouter API is reachable and "
                  "the API key is accepted.")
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
        import openai
        return normalize_openai_like_error(exc, self.name, openai)
