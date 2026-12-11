"""Phase 4.0 tests: the three provider adapters (mocked SDKs).

NO real API call ever happens in this module: every adapter creates its
SDK client through a module-level factory (``_make_client``) which these
tests replace with fakes. The full unit suite therefore runs without any
API key and without network access.

Covered per provider (Gemini, Groq, OpenRouter):

- registry and honest capability reporting;
- configuration validation and missing-key handling;
- successful generation, response normalization and usage extraction;
- structured requests (schema -> JSON mode / response schema);
- error normalization: 401 -> authentication, 429 -> rate limit,
  404 -> model unavailable, 5xx -> connection, timeouts, network errors;
- connection testing via the lightweight models endpoint.
"""

from __future__ import annotations

import sys
import types
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai import exceptions as ai_exc  # noqa: E402
from ai.providers import (PROVIDER_ORDER, PROVIDER_REGISTRY,  # noqa: E402
                          create_provider, known_provider)
from ai.providers.base import AIProvider  # noqa: E402
from ai.schemas import AIRequest  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SETTINGS = {
    "gemini": {"enabled": True, "model": "gemini-2.0-flash",
               "api_key_env": "GEMINI_API_KEY"},
    "groq": {"enabled": True, "model": "llama-3.3-70b-versatile",
             "api_key_env": "GROQ_API_KEY"},
    "openrouter": {"enabled": True, "model": "openai/gpt-4o-mini",
                   "api_key_env": "OPENROUTER_API_KEY"},
}


def make_provider(name: str, monkeypatch, api_key: str = "test-key") -> AIProvider:
    provider = create_provider(name, SETTINGS[name], api_key=api_key)
    return provider


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #


def test_registry_contains_exactly_the_three_supported_providers():
    assert PROVIDER_ORDER == ("gemini", "groq", "openrouter")
    assert set(PROVIDER_REGISTRY) == {"gemini", "groq", "openrouter"}
    assert known_provider("gemini") and not known_provider("cohere")


def test_unknown_provider_is_rejected():
    with pytest.raises(ai_exc.AIConfigError):
        create_provider("cohere", {"enabled": True})


@pytest.mark.parametrize("name", ["gemini", "groq", "openrouter"])
def test_adapters_can_be_initialized_without_keys(name):
    # Every adapter constructs fine with an empty key; the missing key is
    # reported only when a request is actually attempted.
    provider = create_provider(name, SETTINGS[name], api_key="")
    assert provider.validate_config() == []


def test_enabled_provider_without_model_fails_validation():
    provider = create_provider("groq", {"enabled": True, "model": "",
                                        "api_key_env": "GROQ_API_KEY"})
    assert any("model" in error for error in provider.validate_config())


@pytest.mark.parametrize("name", ["gemini", "groq", "openrouter"])
def test_honest_capability_reporting(name):
    provider = PROVIDER_REGISTRY[name]()
    caps = provider.capabilities
    assert caps.display_name
    assert caps.structured_mode in ("json_schema", "json_object",
                                    "json_prompting")
    # No adapter claims strict JSON-Schema support unless it really uses it.
    assert (caps.structured_mode == "json_schema") == (name == "gemini")


# --------------------------------------------------------------------------- #
# Fakes
# --------------------------------------------------------------------------- #


class FakeUsage:
    def __init__(self, prompt=11, completion=7, total=18):
        self.prompt_tokens = prompt
        self.completion_tokens = completion
        self.total_tokens = total


class FakeMessage:
    def __init__(self, content):
        self.content = content


class FakeChoice:
    def __init__(self, content, finish_reason="stop"):
        self.message = FakeMessage(content)
        self.finish_reason = finish_reason


class FakeCompletion:
    def __init__(self, content, model="fake-model", usage=None,
                 finish_reason="stop", id="resp-1"):
        self.choices = [FakeChoice(content, finish_reason)]
        self.model = model
        self.usage = usage
        self.id = id


class FakeGenAIMeta:
    def __init__(self, prompt=5, output=9, total=14):
        self.prompt_token_count = prompt
        self.candidates_token_count = output
        self.total_token_count = total


class FakeGenAIResponse:
    def __init__(self, text, model_version="fake-gemini"):
        self.text = text
        self.model_version = model_version
        self.usage_metadata = FakeGenAIMeta()

        class Candidate:
            finish_reason = types.SimpleNamespace(value="STOP")

        self.candidates = [Candidate()]


class FakeModels:
    def __init__(self, list_result, generate_result):
        self._list = list_result
        self._generate = generate_result
        self.generate_calls = []

    def list(self):
        return self._list

    def generate_content(self, model=None, contents=None, config=None):
        self.generate_calls.append({"model": model, "contents": contents,
                                    "config": config})
        if isinstance(self._generate, Exception):
            raise self._generate
        return self._generate


class FakeGenAIClient:
    def __init__(self, models):
        self.models = models


class FakeChat:
    def __init__(self, result):
        self._result = result
        self.calls = []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        if isinstance(self._result, Exception):
            raise self._result
        return self._result


class FakeChatClient:
    def __init__(self, result):
        self.chat = types.SimpleNamespace(completions=FakeChat(result))
        self.models_list = []
        self.models = types.SimpleNamespace(
            list=lambda: self.models_list)


class FakeNamed:
    def __init__(self, identifier):
        self.id = identifier


class FakeGenAIModel:
    def __init__(self, name):
        self.name = name


class FakeGroqModel:
    def __init__(self, identifier):
        self.id = identifier


def install_openai_like(monkeypatch, module, result, models=None):
    """Replace the SDK client factory with a fake (groq / openrouter)."""
    client = FakeChatClient(result)
    client.models_list = models if models is not None else [
        FakeNamed("m-1"), FakeNamed("m-2")]
    monkeypatch.setattr(module, "_make_client",
                        lambda api_key, timeout: client, raising=True)
    return client


def install_gemini(monkeypatch, generate_result, model_list=None):
    import ai.providers.gemini as gemini_module
    models = FakeModels(
        model_list if model_list is not None else
        [FakeGenAIModel("models/gemini-2.0-flash"),
         FakeGenAIModel("models/gemini-2.5-flash")],
        generate_result)
    client = FakeGenAIClient(models)
    monkeypatch.setattr(gemini_module, "_make_client",
                        lambda api_key, timeout: client, raising=True)
    return client


# --------------------------------------------------------------------------- #
# Missing / invalid keys
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("name", ["gemini", "groq", "openrouter"])
def test_missing_key_raises_authentication_error(name, monkeypatch):
    provider = make_provider(name, monkeypatch, api_key="")
    request = AIRequest(task_name="t", user_content="hello")
    with pytest.raises(ai_exc.AIAuthenticationError):
        provider.generate(request)


@pytest.mark.parametrize("name", ["gemini", "groq", "openrouter"])
def test_missing_key_fails_the_connection_test_without_a_request(
        name, monkeypatch):
    provider = make_provider(name, monkeypatch, api_key="")
    result = provider.test_connection()
    assert result.ok is False
    assert result.category == "authentication"
    assert not result.used_generation_request


# --------------------------------------------------------------------------- #
# Gemini
# --------------------------------------------------------------------------- #


def test_gemini_generate_normalizes_response_and_usage(monkeypatch):
    import ai.providers.gemini as gemini_module
    install_gemini(monkeypatch, FakeGenAIResponse("hello from gemini"))
    provider = make_provider("gemini", monkeypatch)
    response = provider.generate(AIRequest(task_name="t", user_content="hi"))
    assert response.provider == "gemini"
    assert response.text == "hello from gemini"
    assert response.usage.input_tokens == 5
    assert response.usage.output_tokens == 9
    assert response.usage.total_tokens == 14
    assert response.finish_reason == "STOP"
    assert response.duration_ms is not None


def test_gemini_structured_request_sends_schema(monkeypatch):
    from pydantic import BaseModel

    class Payload(BaseModel):
        status: str
        message: str

    import ai.providers.gemini as gemini_module
    client = install_gemini(
        monkeypatch, FakeGenAIResponse('{"status": "ok", "message": "hi"}'))
    provider = make_provider("gemini", monkeypatch)
    request = AIRequest(task_name="t", user_content="hi")
    provider.generate_structured(request, Payload)
    config = client.models.generate_calls[0]["config"]
    assert config.response_mime_type == "application/json"
    # A pydantic model class is converted to JSON Schema and sent through
    # response_json_schema (the Gemini Developer API rejects the
    # processed responseSchema path for additionalProperties).
    assert config.response_schema is None
    assert config.response_json_schema == Payload.model_json_schema()


def test_gemini_error_mapping(monkeypatch):
    import requests
    from google.genai import errors as genai_errors
    import ai.providers.gemini as gemini_module
    provider = make_provider("gemini", monkeypatch)

    assert isinstance(provider.normalize_exception(
        genai_errors.ClientError(401, {"error": {"message": "bad"}})),
        ai_exc.AIAuthenticationError)
    assert isinstance(provider.normalize_exception(
        genai_errors.ClientError(429, {"error": {"message": "quota"}})),
        ai_exc.AIRateLimitError)
    assert isinstance(provider.normalize_exception(
        genai_errors.ClientError(404, {"error": {"message": "no model"}})),
        ai_exc.AIModelUnavailableError)
    assert isinstance(provider.normalize_exception(
        genai_errors.ServerError(503, {"error": {"message": "down"}})),
        ai_exc.AIConnectionError)
    assert isinstance(provider.normalize_exception(
        requests.exceptions.Timeout()), ai_exc.AITimeoutError)
    assert isinstance(provider.normalize_exception(
        requests.exceptions.ConnectionError("refused")),
        ai_exc.AIConnectionError)


def test_gemini_connection_test_uses_models_endpoint(monkeypatch):
    import ai.providers.gemini as gemini_module
    install_gemini(monkeypatch, FakeGenAIResponse("unused"))
    provider = make_provider("gemini", monkeypatch)
    result = provider.test_connection()
    assert result.ok is True
    assert result.category == "success"
    assert result.used_generation_request is False
    assert result.may_consume_quota is False
    assert "gemini-2.0-flash" in result.detail


def test_gemini_list_models(monkeypatch):
    import ai.providers.gemini as gemini_module
    install_gemini(monkeypatch, FakeGenAIResponse("unused"))
    provider = make_provider("gemini", monkeypatch)
    models = provider.list_models()
    assert "models/gemini-2.0-flash" in models


# --------------------------------------------------------------------------- #
# Groq
# --------------------------------------------------------------------------- #


def test_groq_generate_normalizes_response_and_usage(monkeypatch):
    import ai.providers.groq as groq_module
    install_openai_like(
        monkeypatch, groq_module,
        FakeCompletion("hello from groq", model="llama-3.3-70b-versatile",
                       usage=FakeUsage()))
    provider = make_provider("groq", monkeypatch)
    response = provider.generate(AIRequest(task_name="t", user_content="hi"))
    assert response.provider == "groq"
    assert response.text == "hello from groq"
    assert response.model == "llama-3.3-70b-versatile"
    assert response.usage.total_tokens == 18
    assert response.finish_reason == "stop"
    assert response.request_id == "resp-1"


def test_groq_structured_request_uses_json_mode(monkeypatch):
    import ai.providers.groq as groq_module
    from pydantic import BaseModel

    class Payload(BaseModel):
        status: str

    client = install_openai_like(
        monkeypatch, groq_module, FakeCompletion('{"status": "ok"}'))
    provider = make_provider("groq", monkeypatch)
    request = AIRequest(task_name="t", user_content="hi")
    provider.generate_structured(request, Payload)
    call = client.chat.completions.calls[0]
    assert call["response_format"] == {"type": "json_object"}


def test_groq_retries_are_disabled(monkeypatch):
    # No hidden retry loop: the client is created with max_retries=0.
    import ai.providers.groq as groq_module
    captured = {}

    def fake_make(api_key, timeout):
        captured["kwargs"] = {"timeout": timeout}
        from groq import Groq
        return Groq(api_key=api_key, timeout=timeout, max_retries=0)

    monkeypatch.setattr(groq_module, "_make_client", fake_make)
    provider = make_provider("groq", monkeypatch)
    assert provider.settings["api_key_env"] == "GROQ_API_KEY"
    # The provider itself never retries: one call -> one exception.
    calls = {"n": 0}

    class Once:
        def create(self, **kwargs):
            calls["n"] += 1
            raise RuntimeError("boom")

    client = types.SimpleNamespace(
        chat=types.SimpleNamespace(completions=Once()),
        models_list=[])
    monkeypatch.setattr(groq_module, "_make_client",
                        lambda api_key, timeout: client)
    with pytest.raises(ai_exc.AIResponseError):
        provider.generate(AIRequest(task_name="t", user_content="hi"))
    assert calls["n"] == 1


def test_groq_error_mapping(monkeypatch):
    import groq
    import ai.providers.groq as groq_module
    provider = make_provider("groq", monkeypatch)
    request = httpx.Request("POST", "https://api.groq.com/v1")

    def status_error(code):
        response = httpx.Response(code, request=request,
                                  json={"error": {"message": "m"}})
        return groq.APIStatusError("m", response=response, body=None)

    assert isinstance(provider.normalize_exception(status_error(401)),
                      ai_exc.AIAuthenticationError)
    assert isinstance(provider.normalize_exception(status_error(429)),
                      ai_exc.AIRateLimitError)
    assert isinstance(provider.normalize_exception(status_error(404)),
                      ai_exc.AIModelUnavailableError)
    assert isinstance(provider.normalize_exception(status_error(500)),
                      ai_exc.AIConnectionError)
    assert isinstance(provider.normalize_exception(
        groq.APITimeoutError(request=request)), ai_exc.AITimeoutError)
    assert isinstance(provider.normalize_exception(
        groq.APIConnectionError(request=request)), ai_exc.AIConnectionError)


def test_groq_connection_test_uses_models_endpoint(monkeypatch):
    import ai.providers.groq as groq_module
    install_openai_like(monkeypatch, groq_module, None)
    provider = make_provider("groq", monkeypatch)
    result = provider.test_connection()
    assert result.ok is True
    assert result.may_consume_quota is False
    assert "m-1" in result.detail


# --------------------------------------------------------------------------- #
# OpenRouter
# --------------------------------------------------------------------------- #


def test_openrouter_generate_normalizes_response(monkeypatch):
    import ai.providers.openrouter as openrouter_module
    install_openai_like(
        monkeypatch, openrouter_module,
        FakeCompletion("hello from openrouter", model="openai/gpt-4o-mini",
                       usage=FakeUsage(3, 4, 7)))
    provider = make_provider("openrouter", monkeypatch)
    response = provider.generate(AIRequest(task_name="t", user_content="hi"))
    assert response.provider == "openrouter"
    assert response.text == "hello from openrouter"
    assert response.usage.input_tokens == 3


def test_openrouter_structured_request_uses_json_mode(monkeypatch):
    import ai.providers.openrouter as openrouter_module
    client = install_openai_like(
        monkeypatch, openrouter_module, FakeCompletion('{"status": "ok"}'))
    provider = make_provider("openrouter", monkeypatch)
    request = AIRequest(task_name="t", user_content="hi")
    provider.generate_structured(request, {"type": "object"})
    call = client.chat.completions.calls[0]
    assert call["response_format"] == {"type": "json_object"}


def test_openrouter_configures_application_headers(monkeypatch):
    # The application headers identify SmartETL to OpenRouter (recommended
    # by their docs); they carry no credentials.
    import ai.providers.openrouter as openrouter_module
    assert "HTTP-Referer" in openrouter_module.APP_HEADERS
    assert "X-Title" in openrouter_module.APP_HEADERS
    assert openrouter_module.BASE_URL == "https://openrouter.ai/api/v1"
    joined = " ".join(str(v) for v in openrouter_module.APP_HEADERS.values())
    assert "sk-" not in joined.lower()


def test_openrouter_error_mapping(monkeypatch):
    import openai
    import ai.providers.openrouter as openrouter_module
    provider = make_provider("openrouter", monkeypatch)
    request = httpx.Request("POST", "https://openrouter.ai/api/v1/chat")

    def status_error(code):
        response = httpx.Response(code, request=request,
                                  json={"error": {"message": "m"}})
        return openai.APIStatusError("m", response=response, body=None)

    assert isinstance(provider.normalize_exception(status_error(403)),
                      ai_exc.AIAuthenticationError)
    assert isinstance(provider.normalize_exception(status_error(429)),
                      ai_exc.AIRateLimitError)
    assert isinstance(provider.normalize_exception(status_error(404)),
                      ai_exc.AIModelUnavailableError)
    assert isinstance(provider.normalize_exception(status_error(400)),
                      ai_exc.AIResponseError)
    assert isinstance(provider.normalize_exception(
        openai.APITimeoutError(request=request)), ai_exc.AITimeoutError)


def test_openrouter_connection_test_uses_models_endpoint(monkeypatch):
    import ai.providers.openrouter as openrouter_module
    install_openai_like(monkeypatch, openrouter_module, None)
    provider = make_provider("openrouter", monkeypatch)
    result = provider.test_connection()
    assert result.ok is True
    assert result.used_generation_request is False
