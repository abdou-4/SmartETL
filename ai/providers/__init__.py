"""Provider registry (Phase 4.0).

The single place that maps a provider name to its adapter class. The AI
service and the interface discover providers from this registry - adding
another provider later means adding one module and one registry entry.

Importing this package does NOT import any SDK: the adapters pull their
SDK lazily (inside their methods), so the whole AI layer stays importable
without ``google-genai`` / ``groq`` / ``openai`` installed and all unit
tests can run with mocked clients.
"""

from __future__ import annotations

from typing import Any

from ai.exceptions import AIConfigError
from ai.providers.base import AIProvider
from ai.providers.gemini import GeminiProvider
from ai.providers.groq import GroqProvider
from ai.providers.openrouter import OpenRouterProvider

PROVIDER_REGISTRY: dict[str, type[AIProvider]] = {
    GeminiProvider.name: GeminiProvider,
    GroqProvider.name: GroqProvider,
    OpenRouterProvider.name: OpenRouterProvider,
}

# Display order used by the interface (Gemini, Groq, OpenRouter).
PROVIDER_ORDER: tuple[str, ...] = ("gemini", "groq", "openrouter")


def known_provider(name: str) -> bool:
    """True when ``name`` is a registered provider."""
    return name in PROVIDER_REGISTRY


def create_provider(name: str, settings: dict[str, Any],
                    api_key: str | None = None) -> AIProvider:
    """Instantiate a registered provider adapter.

    Raises :class:`AIConfigError` for an unknown provider name - the AI
    layer never invents a default provider on the caller's behalf.
    """
    provider_class = PROVIDER_REGISTRY.get(name)
    if provider_class is None:
        raise AIConfigError(
            f"Unknown AI provider '{name}' - supported providers: "
            f"{', '.join(sorted(PROVIDER_REGISTRY))}.")
    return provider_class(settings, api_key=api_key)


__all__ = ["AIProvider", "PROVIDER_REGISTRY", "PROVIDER_ORDER",
           "GeminiProvider", "GroqProvider", "OpenRouterProvider",
           "create_provider", "known_provider"]
