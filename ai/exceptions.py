"""AI exception hierarchy (Phase 4.0).

One consistent set of error categories for every provider adapter, the
central AI service and the interface. Provider-specific SDK exceptions are
mapped into these categories by the adapters (see ``ai/providers``), so
callers never need to know which SDK raised what.

Rules encoded here:

- transient vs non-transient is explicit (``retryable``); nothing in the
  AI layer retries automatically, and there is no cross-provider fallback;
- messages are safe to display: adapters must never include API keys,
  authorization headers or raw HTTP payloads in ``AIError`` messages.
"""

from __future__ import annotations


class AIError(Exception):
    """Base class for every AI-layer error.

    ``category`` is a short machine-readable tag (used by the usage tracker
    and the interface); ``provider`` names the provider adapter that raised
    it (``None`` when the error is not provider-specific).
    """

    category = "error"

    def __init__(self, message: str, *, provider: str | None = None,
                 retryable: bool = False) -> None:
        super().__init__(message)
        self.provider = provider
        self.retryable = retryable


class AIConfigError(AIError):
    """The AI configuration is invalid or incomplete (not a runtime issue)."""

    category = "config"


class AIDisabledError(AIError):
    """AI is disabled globally or for the requested provider."""

    category = "disabled"


class AIAuthenticationError(AIError):
    """The API key is missing, empty or was rejected by the provider."""

    category = "authentication"


class AIRateLimitError(AIError):
    """The provider answered 429 / a quota exhaustion signal."""

    category = "rate_limit"


class AIModelUnavailableError(AIError):
    """The configured model does not exist or is not available."""

    category = "model_unavailable"


class AIConnectionError(AIError):
    """The provider could not be reached (DNS, socket, TLS, 5xx)."""

    category = "connection"


class AITimeoutError(AIError):
    """The request exceeded the configured timeout."""

    category = "timeout"


class AIResponseError(AIError):
    """The provider answered with something unusable (bad status/body)."""

    category = "response"


class AIStructuredOutputError(AIError):
    """A structured request failed or the answer failed local validation."""

    category = "structured_output"


# HTTP status -> exception class. Shared by every adapter so the mapping is
# defined exactly once.
_STATUS_MAP: dict[int, type[AIError]] = {
    400: AIResponseError,
    401: AIAuthenticationError,
    403: AIAuthenticationError,
    404: AIModelUnavailableError,
    422: AIResponseError,
    429: AIRateLimitError,
}


def error_for_status(status_code: int, message: str, *, provider: str
                     ) -> AIError:
    """Map an HTTP status code to the matching :class:`AIError` subclass."""
    if status_code == 408:
        return AITimeoutError(message, provider=provider)
    exc_class = _STATUS_MAP.get(status_code)
    if exc_class is None:
        if 500 <= status_code <= 599:
            return AIConnectionError(
                f"{provider} server error {status_code}: {message}",
                provider=provider, retryable=True)
        return AIResponseError(
            f"{provider} request failed with status {status_code}: {message}",
            provider=provider)
    return exc_class(message, provider=provider,
                     retryable=status_code == 429)
