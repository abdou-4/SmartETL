"""SmartETL AI integration layer (Phase 4.0).

A reusable, provider-independent AI foundation:

- three supported API providers: Google Gemini, Groq, OpenRouter
  (:mod:`ai.providers`);
- one central service (:class:`ai.service.AIService`) that enforces the
  global AI switch, resolves models and keys, normalizes responses and
  exceptions and records usage metadata;
- secure API-key management (:mod:`ai.keys`): keys live only in the
  process environment / the project ``.env`` file, never in config.yaml,
  logs or rendered output;
- local structured-response validation (:mod:`ai.validation`, pydantic +
  JSON Schema) - model output is never trusted or executed blindly;
- bounded in-memory usage tracking (:mod:`ai.usage`).

The layer is independent of ETL extraction, transformations, destination
loading, data profiling and Streamlit rendering: nothing in :mod:`ai`
imports :mod:`etl`, :mod:`connectors`, :mod:`profiling` or :mod:`streamlit`.

AI is DISABLED by default (``ai.enabled: false``); with AI disabled no
request ever leaves the machine and all ETL behaviour is untouched.

This ``__init__`` is deliberately lightweight: submodules are imported
lazily (PEP 562) so ``import ai.config`` from the ETL engine stays free of
pydantic/SDK dependencies.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # pragma: no cover - static typing only
    from ai.service import AIService

_LAZY_IMPORTS: dict[str, tuple[str, str]] = {
    # attribute -> (module, name)
    "AIService": ("ai.service", "AIService"),
    "AIRequest": ("ai.schemas", "AIRequest"),
    "AIResponse": ("ai.schemas", "AIResponse"),
    "UsageInfo": ("ai.schemas", "UsageInfo"),
    "ProviderCapabilities": ("ai.schemas", "ProviderCapabilities"),
    "ConnectionTestResult": ("ai.schemas", "ConnectionTestResult"),
    "AIError": ("ai.exceptions", "AIError"),
    "AIConfigError": ("ai.exceptions", "AIConfigError"),
    "AIDisabledError": ("ai.exceptions", "AIDisabledError"),
    "AIAuthenticationError": ("ai.exceptions", "AIAuthenticationError"),
    "AIRateLimitError": ("ai.exceptions", "AIRateLimitError"),
    "AIModelUnavailableError": ("ai.exceptions", "AIModelUnavailableError"),
    "AIConnectionError": ("ai.exceptions", "AIConnectionError"),
    "AITimeoutError": ("ai.exceptions", "AITimeoutError"),
    "AIResponseError": ("ai.exceptions", "AIResponseError"),
    "AIStructuredOutputError": ("ai.exceptions", "AIStructuredOutputError"),
    "PROVIDER_NAMES": ("ai.config", "PROVIDER_NAMES"),
    "API_KEY_ENV_VARS": ("ai.config", "API_KEY_ENV_VARS"),
    "validate_ai_section": ("ai.config", "validate_ai_section"),
    "normalize_ai_section": ("ai.config", "normalize_ai_section"),
    "PROVIDER_REGISTRY": ("ai.providers", "PROVIDER_REGISTRY"),
    "create_provider": ("ai.providers", "create_provider"),
    "get_tracker": ("ai.usage", "get_tracker"),
}

__all__ = list(_LAZY_IMPORTS)


def __getattr__(name: str) -> Any:  # PEP 562 lazy re-exports
    try:
        module_name, attribute = _LAZY_IMPORTS[name]
    except KeyError:
        raise AttributeError(
            f"module 'ai' has no attribute '{name}'") from None
    import importlib
    module = importlib.import_module(module_name)
    return getattr(module, attribute)


def __dir__() -> list[str]:
    return sorted(list(globals()) + list(_LAZY_IMPORTS))
