"""Standardized AI request/response structures (Phase 4.0).

Plain dataclasses - no provider SDK imports, no Streamlit, no ETL. Every
provider adapter converts these structures to/from its own SDK types, so
future AI assistants talk to ONE shape regardless of the backend provider.

Missing provider information stays ``None`` - it is never invented (some
providers do not report token usage or a finish reason).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ProviderCapabilities:
    """What a provider adapter actually supports.

    ``structured_mode`` is one of:

    - ``"json_schema"``  - strict JSON-Schema constrained output;
    - ``"json_object"``  - JSON mode (valid JSON object, no schema control);
    - ``"json_prompting"`` - ordinary prompting, JSON requested by prompt.

    Adapters must report honestly: the service never claims strict
    structured output for a provider that only offers JSON mode.
    """

    display_name: str
    structured_mode: str
    supports_list_models: bool
    supports_usage: bool
    description: str = ""


@dataclass
class UsageInfo:
    """Token usage as reported by a provider (all fields optional)."""

    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None

    def as_dict(self) -> dict[str, int | None]:
        return {"input_tokens": self.input_tokens,
                "output_tokens": self.output_tokens,
                "total_tokens": self.total_tokens}


@dataclass
class AIRequest:
    """One AI request, provider-independent.

    ``task_name`` labels the purpose (shown in the usage log; never the
    prompt content itself). ``provider``/``model`` override the configured
    default when set. ``schema`` carries a pydantic model class or a JSON
    Schema dict for structured requests. Prompts must never contain source
    records, DSNs or credentials - that rule belongs to the callers and is
    enforced by keeping this phase's built-in prompts minimal.
    """

    task_name: str
    user_content: str
    system_instructions: str | None = None
    provider: str | None = None
    model: str | None = None
    schema: Any = None
    timeout: float = 30.0
    max_tokens: int | None = None


@dataclass
class AIResponse:
    """Normalized provider response (missing fields stay ``None``)."""

    provider: str
    model: str | None = None
    text: str | None = None
    structured: Any = None
    usage: UsageInfo | None = None
    duration_ms: float | None = None
    request_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    finish_reason: str | None = None


@dataclass
class ConnectionTestResult:
    """Outcome of a provider connection test (safe to display)."""

    provider: str
    ok: bool
    category: str          # success | authentication | rate_limit | model_unavailable | network | timeout | response_error | unsupported | disabled | config
    detail: str
    duration_ms: float | None = None
    model: str | None = None
    # True when the test sent a minimal generation request instead of using
    # a lightweight models/auth endpoint (the display explains this).
    used_generation_request: bool = False
    # True when the request may consume usage quota.
    may_consume_quota: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {"provider": self.provider, "ok": self.ok,
                "category": self.category, "detail": self.detail,
                "duration_ms": self.duration_ms, "model": self.model,
                "used_generation_request": self.used_generation_request,
                "may_consume_quota": self.may_consume_quota}
