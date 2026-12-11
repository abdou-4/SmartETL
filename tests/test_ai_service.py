"""Phase 4.0 tests: the central AI service (ai/service.py).

All requests run against FAKE providers (the service is pointed at stub
adapter classes through the provider registry) - no SDK, no network, no
key. Verified:

- AI is disabled by default and AIDisabledError blocks every request;
- provider resolution: unknown names, disabled providers, missing models,
  missing keys - each with a distinct error;
- the configured default is NEVER silently replaced: an unusable default
  fails loudly;
- response normalization, local structured validation and usage recording;
- connection tests respect the global switch and record usage metadata.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai import exceptions as ai_exc  # noqa: E402
from ai.providers import base as provider_base  # noqa: E402
from ai.schemas import (AIRequest, AIResponse, ProviderCapabilities,  # noqa: E402
                        UsageInfo)
from ai.service import AIService  # noqa: E402
from ai.usage import UsageTracker  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def full_settings(**overrides) -> dict:
    settings = {
        "enabled": True,
        "default_provider": "groq",
        "providers": {
            "gemini": {"enabled": True, "model": "gemini-2.0-flash",
                       "api_key_env": "GEMINI_API_KEY"},
            "groq": {"enabled": True, "model": "llama-3.3-70b",
                     "api_key_env": "GROQ_API_KEY"},
            "openrouter": {"enabled": False, "model": "",
                           "api_key_env": "OPENROUTER_API_KEY"},
        },
    }
    settings.update(overrides)
    return settings


class FakeProvider(provider_base.AIProvider):
    name = "groq"
    display_name = "Groq"
    capabilities = ProviderCapabilities(
        display_name="Groq", structured_mode="json_object",
        supports_list_models=True, supports_usage=True)

    def __init__(self, settings=None, api_key=None):
        super().__init__(settings or {}, api_key=api_key)
        self.generate_calls = []
        self.structured_calls = []
        self.test_calls = 0

    def _generate(self, request):
        self.generate_calls.append(request)
        response = AIResponse(provider=self.name, model=self.model,
                              text='{"status": "ok", "message": "hi"}',
                              usage=UsageInfo(5, 3, 8), duration_ms=12.5,
                              finish_reason="stop")
        return response

    def _generate_structured(self, request):
        self.structured_calls.append(request)
        return self._generate(request)

    def _test_connection(self):
        self.test_calls += 1
        from ai.schemas import ConnectionTestResult
        return ConnectionTestResult(
            provider=self.name, ok=True, category="success",
            detail="ok", duration_ms=1.0, model=self.model)

    def normalize_exception(self, exc):
        return ai_exc.AIResponseError(str(exc), provider=self.name)


class StructuredFakeProvider(FakeProvider):
    name = "groq"
    display_name = "Groq"

    def _generate(self, request):
        self.generate_calls.append(request)
        text = request.user_content if "BAD" in request.user_content \
            else '{"status": "ok", "message": "fine"}'
        return AIResponse(provider=self.name, model=self.model, text=text,
                          usage=UsageInfo(5, 3, 8), duration_ms=5.0)


@pytest.fixture
def service(monkeypatch):
    from ai.usage import reset_tracker
    reset_tracker()
    tracker = UsageTracker()
    svc = AIService(full_settings(), usage_tracker=tracker)
    # Patch the registry in BOTH namespaces: ai.providers (used by
    # create_provider) and ai.service (used by provider_status). Each
    # registry entry gets its own dynamically named fake so the reported
    # provider name matches the requested one (like the real adapters).
    def make_fake(name):
        return type(f"FakeProvider_{name}", (StructuredFakeProvider,),
                    {"name": name})

    fake_registry = {name: make_fake(name)
                     for name in ("groq", "gemini", "openrouter")}
    monkeypatch.setattr("ai.providers.PROVIDER_REGISTRY", fake_registry)
    monkeypatch.setattr("ai.service.PROVIDER_REGISTRY", fake_registry)
    monkeypatch.setenv("GROQ_API_KEY", "test-groq-key")
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    monkeypatch.delenv("OPENROUTER_API_KEY", raising=False)
    return svc


# --------------------------------------------------------------------------- #
# Global switch
# --------------------------------------------------------------------------- #


def test_ai_is_disabled_by_default():
    svc = AIService({"enabled": False}, usage_tracker=UsageTracker())
    assert svc.enabled is False


def test_missing_enabled_key_means_disabled():
    svc = AIService({}, usage_tracker=UsageTracker())
    assert svc.enabled is False


def test_disabled_ai_blocks_generation(service):
    service.settings["enabled"] = False
    with pytest.raises(ai_exc.AIDisabledError):
        service.generate(AIRequest(task_name="t", user_content="hi"))


def test_disabled_ai_blocks_connection_tests(service):
    service.settings["enabled"] = False
    with pytest.raises(ai_exc.AIDisabledError):
        service.test_provider("groq")


def test_disabled_ai_blocks_structured_requests(service):
    service.settings["enabled"] = False
    with pytest.raises(ai_exc.AIDisabledError):
        service.generate_structured(
            AIRequest(task_name="t", user_content="hi"), None)


# --------------------------------------------------------------------------- #
# Provider resolution
# --------------------------------------------------------------------------- #


def test_unknown_provider_name_is_rejected(service):
    with pytest.raises(ai_exc.AIConfigError):
        service.get_provider("cohere")


def test_disabled_provider_is_rejected(service):
    with pytest.raises(ai_exc.AIDisabledError):
        service.get_provider("openrouter")


def test_provider_without_model_is_rejected(service):
    service.settings["providers"]["gemini"]["model"] = ""
    with pytest.raises(ai_exc.AIConfigError):
        service.get_provider("gemini")


def test_provider_without_key_is_rejected(service, monkeypatch):
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    with pytest.raises(ai_exc.AIAuthenticationError):
        service.get_provider("groq")


def test_default_provider_resolution(service):
    provider = service.get_default_provider()
    assert provider.name == "groq"


def test_default_provider_availability_report(service):
    report = service.default_provider_availability()
    assert report["ok"] is True
    service.settings["providers"]["groq"]["model"] = ""
    report = service.default_provider_availability()
    assert report["ok"] is False
    assert "no model" in report["reason"]


def test_unusable_default_is_never_silently_switched(service):
    # The default provider loses its key: requests fail loudly, no other
    # provider is tried.
    import os
    os.environ.pop("GROQ_API_KEY", None)
    with pytest.raises(ai_exc.AIAuthenticationError):
        service.generate(AIRequest(task_name="t", user_content="hi"))
    # Gemini still has a key and is enabled - but it is NOT tried.
    assert service.provider_status("gemini")["key_configured"] is True


def test_explicit_provider_override_in_request(service):
    request = AIRequest(task_name="t", user_content="hi",
                        provider="gemini")
    response = service.generate(request)
    assert response.provider == "gemini"


# --------------------------------------------------------------------------- #
# Generation + usage recording
# --------------------------------------------------------------------------- #


def test_generate_returns_normalized_response(service):
    response = service.generate(AIRequest(task_name="demo", user_content="hi"))
    assert response.text.startswith('{"status"')
    assert response.usage.total_tokens == 8
    assert response.provider == "groq"


def test_generate_records_usage(service):
    service.generate(AIRequest(task_name="demo", user_content="hi"))
    summary = service.get_usage()
    assert summary["total_requests"] == 1
    assert summary["successful_requests"] == 1
    assert summary["failed_requests"] == 0
    assert summary["by_provider"]["groq"]["requests"] == 1
    assert summary["total_tokens"] == 8
    assert summary["cost"] == "unavailable"
    recent = service.usage_recent(1)
    assert recent[0]["task_name"] == "demo"
    assert "hi" not in str(recent)          # prompt content is NOT stored
    assert "test-groq-key" not in str(recent)   # keys are NEVER stored


def test_failed_request_is_recorded_with_category(service, monkeypatch):
    def exploding(request):
        raise ai_exc.AIRateLimitError("quota", provider="groq")

    monkeypatch.setattr(StructuredFakeProvider, "_generate",
                        staticmethod(exploding))
    with pytest.raises(ai_exc.AIRateLimitError):
        service.generate(AIRequest(task_name="demo", user_content="hi"))
    summary = service.get_usage()
    assert summary["failed_requests"] == 1
    assert summary["by_provider"]["groq"]["failed"] == 1


# --------------------------------------------------------------------------- #
# Structured responses
# --------------------------------------------------------------------------- #


from pydantic import BaseModel  # noqa: E402


class DemoPayload(BaseModel):
    status: str
    message: str


def test_structured_response_is_parsed_and_validated(service):
    response = service.generate_structured(
        AIRequest(task_name="t", user_content="hi"), DemoPayload)
    assert response.structured.status == "ok"
    assert response.structured.message == "fine"


def test_structured_response_with_unparseable_text_is_rejected(service):
    # The fake echoes back non-JSON text when the content contains "BAD".
    request = AIRequest(task_name="t", user_content="BAD - plain text, no json")
    with pytest.raises(ai_exc.AIStructuredOutputError):
        service.generate_structured(request, DemoPayload)


def test_structured_response_wrong_shape_is_rejected(service):
    class Strict(BaseModel):
        status: str
        message: str
        extra_required_field: int

    request = AIRequest(
        task_name="t",
        user_content='{"status": "ok", "message": "missing field"}')
    with pytest.raises(ai_exc.AIStructuredOutputError):
        service.generate_structured(request, Strict)


def test_validate_response_public_method(service):
    response = AIResponse(provider="groq",
                          text='{"status": "s", "message": "m"}')
    validated = service.validate_response(response, DemoPayload)
    assert validated.status == "s"
    bad = AIResponse(provider="groq", text="not json at all")
    with pytest.raises(ai_exc.AIStructuredOutputError):
        service.validate_response(bad, DemoPayload)


# --------------------------------------------------------------------------- #
# Connection testing
# --------------------------------------------------------------------------- #


def test_connection_test_records_usage(service):
    result = service.test_provider("groq")
    assert result.ok is True
    summary = service.get_usage()
    assert summary["by_provider"]["groq"]["requests"] == 1
    recent = service.usage_recent(1)[0]
    assert recent["task_name"] == "connection_test"


def test_connection_test_unknown_provider(service):
    with pytest.raises(ai_exc.AIConfigError):
        service.test_provider("cohere")


# --------------------------------------------------------------------------- #
# Building from YAML
# --------------------------------------------------------------------------- #


def test_service_reads_the_ai_section_from_yaml(tmp_path):
    config_path = tmp_path / "config.yaml"
    (tmp_path / "config.yaml").write_text(
        "ai:\n"
        "  enabled: true\n"
        "  default_provider: gemini\n"
        "  providers:\n"
        "    gemini:\n"
        "      enabled: true\n"
        "      model: gemini-2.0-flash\n"
        "      api_key_env: GEMINI_API_KEY\n",
        encoding="utf-8")
    service = AIService.from_yaml(config_path)
    assert service.enabled is True
    assert service.default_provider_name() == "gemini"
    assert service.provider_settings("gemini")["model"] == "gemini-2.0-flash"


def test_service_from_yaml_without_ai_section(tmp_path):
    config_path = tmp_path / "config.yaml"
    config_path.write_text("pipeline:\n  name: x\n", encoding="utf-8")
    service = AIService.from_yaml(config_path)
    assert service.enabled is False
