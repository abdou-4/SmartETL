"""Phase 5 regression tests: Gemini structured-output configuration.

The Gemini adapter used to pass pydantic model classes through the SDK's
processed ``response_schema`` path. The SDK converts such a class with
``model_json_schema()`` and then REJECTS the generated
``additionalProperties`` keyword on the Gemini Developer API with a local
``ValueError`` (``_raise_for_unsupported_mldev_properties``) BEFORE any
generation happens - which broke the AI Data Quality Assistant, whose
contract (``ai.quality.schemas.RecommendedAction.parameters`` /
``RecommendedAction.rule``) contains flexible dict fields that generate
``"additionalProperties": true``.

The fix sends every schema through ``response_json_schema`` (forwarded
verbatim by the SDK as ``responseJsonSchema``): pydantic classes are
converted with ``model_json_schema()``, plain dict schemas pass as-is.
Nothing else changes: the answer is still parsed and validated locally
against the ORIGINAL pydantic model (``extra="forbid"``, real registries)
by ``ai.service.generate_structured`` - the API's schema restrictions
never replace SmartETL's local validation.

NO real API call happens in this module: the SDK client factory
(``_make_client``) is replaced with fakes, exactly like
``tests/test_ai_providers.py``. The suite runs without any API key.
"""

from __future__ import annotations

import sys
import types
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai import exceptions as ai_exc  # noqa: E402
from ai.exceptions import AIResponseError, AIStructuredOutputError  # noqa: E402
from ai.providers import create_provider  # noqa: E402
from ai.providers.base import AIProvider  # noqa: E402
from ai.quality.schemas import QualityAnalysis  # noqa: E402
from ai.quality.service import QualityAssistantService  # noqa: E402
from ai.quality import validation as quality_validation  # noqa: E402
from ai.schemas import (AIRequest, AIResponse, ProviderCapabilities,  # noqa: E402
                        UsageInfo)
from ai.service import AIService  # noqa: E402
from ai.usage import UsageTracker  # noqa: E402
from ai.validation import validate_structured  # noqa: E402
from profiling.quality import (compute_quality_metrics,  # noqa: E402
                               run_quality_checks)

# --------------------------------------------------------------------------- #
# Gemini SDK fakes (same shape as tests/test_ai_providers.py)
# --------------------------------------------------------------------------- #


class FakeGenAIMeta:
    def __init__(self):
        self.prompt_token_count = 5
        self.candidates_token_count = 9
        self.total_token_count = 14


class FakeGenAIResponse:
    def __init__(self, text):
        self.text = text
        self.model_version = "fake-gemini"
        self.usage_metadata = FakeGenAIMeta()

        class Candidate:
            finish_reason = types.SimpleNamespace(value="STOP")

        self.candidates = [Candidate()]


class FakeModels:
    def __init__(self, generate_result):
        self._generate = generate_result
        self.generate_calls = []

    def generate_content(self, model=None, contents=None, config=None):
        self.generate_calls.append({"model": model, "contents": contents,
                                    "config": config})
        if isinstance(self._generate, Exception):
            raise self._generate
        return self._generate


class FakeGenAIClient:
    def __init__(self, models):
        self.models = models


def install_gemini(monkeypatch, generate_result):
    import ai.providers.gemini as gemini_module
    client = FakeGenAIClient(FakeModels(generate_result))
    monkeypatch.setattr(gemini_module, "_make_client",
                        lambda api_key, timeout: client, raising=True)
    return client


GEMINI_SETTINGS = {"enabled": True, "model": "gemini-2.0-flash",
                   "api_key_env": "GEMINI_API_KEY"}


def make_provider(monkeypatch, api_key: str = "test-key") -> AIProvider:
    return create_provider("gemini", GEMINI_SETTINGS, api_key=api_key)


# --------------------------------------------------------------------------- #
# 1-5: provider configuration (mocked SDK client)
# --------------------------------------------------------------------------- #


def _structured_request() -> AIRequest:
    request = AIRequest(task_name="quality_analysis", user_content="hi")
    request.schema = QualityAnalysis
    return request


def test_pydantic_schema_is_converted_with_model_json_schema(monkeypatch):
    """1+2: the pydantic class is converted and assigned to
    ``response_json_schema``."""
    client = install_gemini(monkeypatch, FakeGenAIResponse('{"findings": []}'))
    provider = make_provider(monkeypatch)
    provider.generate_structured(_structured_request(), QualityAnalysis)
    config = client.models.generate_calls[0]["config"]
    assert config.response_json_schema == QualityAnalysis.model_json_schema()


def test_legacy_response_schema_is_not_used_for_pydantic_models(monkeypatch):
    """3: the processed ``response_schema`` field stays unset."""
    client = install_gemini(monkeypatch, FakeGenAIResponse('{"findings": []}'))
    provider = make_provider(monkeypatch)
    provider.generate_structured(_structured_request(), QualityAnalysis)
    config = client.models.generate_calls[0]["config"]
    assert config.response_schema is None
    assert config.response_json_schema is not None
    assert config.response_mime_type == "application/json"


def test_plain_dict_schema_continues_to_work(monkeypatch):
    """4: a plain JSON-Schema dict still goes through the same field."""
    schema = {"type": "object", "properties": {"status": {"type": "string"}}}
    client = install_gemini(monkeypatch, FakeGenAIResponse('{"status": "ok"}'))
    provider = make_provider(monkeypatch)
    request = AIRequest(task_name="t", user_content="hi")
    provider.generate_structured(request, dict(schema))
    config = client.models.generate_calls[0]["config"]
    assert config.response_schema is None
    assert config.response_json_schema == schema


def test_quality_schema_with_additional_properties_passes_through(monkeypatch):
    """5: the exact schema feature that broke the assistant
    (``additionalProperties`` from the flexible dict fields) is sent
    through ``response_json_schema`` unchanged."""
    json_schema = QualityAnalysis.model_json_schema()
    assert "additionalProperties" in json_schema
    assert json_schema["$defs"]["RecommendedAction"]["properties"][
        "parameters"]["additionalProperties"] is True

    client = install_gemini(monkeypatch, FakeGenAIResponse('{"findings": []}'))
    provider = make_provider(monkeypatch)
    provider.generate_structured(_structured_request(), QualityAnalysis)
    config = client.models.generate_calls[0]["config"]
    # Passed through verbatim (pydantic copies the dict when building
    # GenerateContentConfig) - no rewriting, no stripping of $defs/$ref.
    assert config.response_json_schema == json_schema

    # And the SDK forwards it verbatim as ``responseJsonSchema`` on the
    # Gemini Developer API (mldev) request path - no responseSchema is set.
    class FakeMldevClient:
        vertexai = False

    from google.genai.models import _GenerateContentConfig_to_mldev
    request_dict = _GenerateContentConfig_to_mldev(
        FakeMldevClient(), config, parent_object={}, root_object={})
    assert request_dict["responseJsonSchema"] == json_schema
    assert "responseSchema" not in request_dict


def test_old_response_schema_path_still_rejects_the_quality_schema():
    """The root cause stays a fact of the SDK: the processed path raises
    locally for the assistant contract, which is why the adapter must NOT
    use it for pydantic models (regression guard against reintroduction).
    """
    from google.genai import _transformers

    class FakeClient:
        vertexai = False

    with pytest.raises(ValueError, match="additionalProperties"):
        _transformers.t_schema(FakeClient(), QualityAnalysis)


# --------------------------------------------------------------------------- #
# 6-7: local validation keeps the original guarantees
# --------------------------------------------------------------------------- #


def test_local_validation_still_rejects_unexpected_fields():
    """6: ``extra="forbid"`` still makes a fabricated metric field fail
    schema validation - the outbound schema never replaces it."""
    payload = {"findings": [], "warnings": [], "affected": 12}
    validated, error = validate_structured(payload, QualityAnalysis)
    assert validated is None
    assert "affected" in error

    with pytest.raises(Exception):
        QualityAnalysis.model_validate(payload)


def _finding(rule_name="valid_email", **overrides):
    finding = {
        "rule_name": rule_name,
        "column": "email",
        "summary": "Some email values are malformed.",
        "explanation": "The deterministic report detected values that do "
                       "not look like valid e-mail addresses.",
        "possible_causes": [{"description": "Domain part may be missing.",
                             "type": "hypothesis"}],
        "consequences": ["Destination loads may reject the records."],
        "recommended_actions": [
            {"action_type": "inspect_records",
             "description": "Review the affected e-mail values."}],
        "priority": "medium",
        "priority_reason": "warning severity and a small affected share.",
        "confidence": 0.9,
    }
    finding.update(overrides)
    return {"findings": [finding], "warnings": []}


def test_local_validation_still_rejects_invalid_action_types():
    """7a: the action vocabulary is enforced by the ORIGINAL pydantic
    model, not by the outbound schema."""
    document = _finding(recommended_actions=[
        {"action_type": "run_shell_command",
         "description": "Delete the rows."}])
    validated, error = validate_structured(document, QualityAnalysis)
    assert validated is None
    assert "run_shell_command" in error


@pytest.fixture
def quality_results():
    data = pd.DataFrame({
        "id": [1, 2, 2, 4],
        "email": ["a@x.com", "bad-email", "  b@x.com ", None],
        "ville": ["Paris", "paris", "LYON", None],
    })
    rules = [
        {"name": "email_required", "type": "not_null", "column": "email",
         "severity": "error"},
        {"name": "valid_email", "type": "email_format", "column": "email",
         "severity": "warning"},
        {"name": "unique_id", "type": "unique", "column": "id",
         "severity": "error"},
    ]
    results = run_quality_checks(data, rules)
    metrics = compute_quality_metrics(data, results, rules)
    return results, metrics, rules


def test_local_validation_still_rejects_fabricated_findings(quality_results):
    """7b: a finding referencing a rule the REAL report does not contain
    fails deterministic validation (QualityAnalysis parsed it fine)."""
    results, _, _ = quality_results
    analysis = QualityAnalysis.model_validate(
        _finding(rule_name="made_up_rule"))
    validation = QualityAssistantService(None).validate(analysis, results)
    assert not validation.valid
    assert validation.errors()[0].code == \
        quality_validation.CODE_FABRICATED_FINDING


# --------------------------------------------------------------------------- #
# 8-9: service behavior on Gemini errors (no retry, no fallback)
# --------------------------------------------------------------------------- #


class RecordingProvider(AIProvider):
    """Fake provider that records every call in a SHARED (class-level)
    list and can be made to fail - ``get_provider`` creates a fresh
    instance per request, so recording happens on the class."""

    _error = None
    calls = []

    def _generate(self, request):
        self.calls.append(request)
        if self._error is not None:
            raise self._error
        return AIResponse(provider=self.name, model=self.model,
                          text='{"findings": []}',
                          usage=UsageInfo(5, 3, 8), duration_ms=1.0)

    def _generate_structured(self, request):
        return self._generate(request)

    def _test_connection(self):
        raise NotImplementedError

    def normalize_exception(self, exc):
        return AIResponseError(str(exc), provider=self.name)


def _fake_provider_class(name: str, calls: list, error=None) -> type:
    body = type(f"RecordingProvider_{name}", (RecordingProvider,), {})
    body.name = name
    body.display_name = name
    body.calls = calls
    body._error = error
    return body


def _gemini_service(monkeypatch, error=None):
    """An AIService whose 'gemini' provider is a recording fake; a second
    provider exists but must NEVER be called (no fallback). Returns the
    service and the shared call lists of both providers."""
    from ai.usage import reset_tracker
    reset_tracker()

    gemini_calls: list = []
    groq_calls: list = []
    registry = {
        "gemini": _fake_provider_class(
            "gemini", gemini_calls, error),
        "groq": _fake_provider_class(
            "groq", groq_calls, None),
    }
    monkeypatch.setattr("ai.providers.PROVIDER_REGISTRY", registry)
    monkeypatch.setattr("ai.service.PROVIDER_REGISTRY", registry)
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    monkeypatch.setenv("GROQ_API_KEY", "test-groq-key")
    service = AIService(
        {"enabled": True, "default_provider": "gemini",
         "providers": {"gemini": GEMINI_SETTINGS,
                       "groq": {"enabled": True, "model": "llama-3.3-70b",
                                "api_key_env": "GROQ_API_KEY"}}},
        usage_tracker=UsageTracker())
    return service, gemini_calls, groq_calls


def test_no_retry_and_no_provider_fallback_on_structured_failure(monkeypatch):
    """8: a provider response error surfaces as AIStructuredOutputError
    after exactly ONE call - the request is never retried and never
    re-sent to another provider."""
    error = AIResponseError(
        "Gemini returned no usable text: empty candidate.",
        provider="gemini")
    service, gemini_calls, groq_calls = _gemini_service(monkeypatch,
                                                        error=error)
    with pytest.raises(AIStructuredOutputError) as excinfo:
        service.generate_structured(_structured_request(), QualityAnalysis)
    assert "do not retry" in str(excinfo.value)
    # Exactly one structured call to the selected provider, zero to any
    # other provider, and none repeated.
    assert len(gemini_calls) == 1
    assert groq_calls == []


def test_gemini_api_error_is_surfaced_safely(monkeypatch):
    """9: a Gemini API error is mapped to an AI error with a safe message
    (no key, no prompt content) and still surfaces through the service."""
    from google.genai import errors as genai_errors
    error = genai_errors.ClientError(
        503, {"error": {"message": "Service unavailable"}})

    provider = make_provider(monkeypatch)
    install_gemini(monkeypatch, error)
    with pytest.raises(ai_exc.AIConnectionError) as excinfo:
        provider.generate(_structured_request())
    message = str(excinfo.value)
    assert "Service unavailable" in message
    assert "test-key" not in message

    from ai.usage import reset_tracker
    reset_tracker()
    service, gemini_calls, groq_calls = _gemini_service(monkeypatch,
                                                        error=error)
    with pytest.raises(ai_exc.AIError) as excinfo:
        service.generate_structured(_structured_request(), QualityAnalysis)
    message = str(excinfo.value)
    assert "Service unavailable" in message
    assert "test-gemini-key" not in message
    assert "test-groq-key" not in message
    assert len(gemini_calls) == 1
    assert groq_calls == []
