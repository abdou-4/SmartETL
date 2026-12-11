"""Phase 4.0 tests: local structured-output validation (ai/validation.py)
and the usage tracker (ai/usage.py).

No network, no SDKs - pure parsing/validation/counter checks, including
the security property that parsed JSON is returned as data and never
executed.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from pydantic import BaseModel

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai.exceptions import AIStructuredOutputError  # noqa: E402
from ai.usage import UsageTracker  # noqa: E402
from ai.validation import (extract_json_object, is_pydantic_model,  # noqa: E402
                           json_schema_for, parse_and_validate,
                           require_structured, validate_structured)


# --------------------------------------------------------------------------- #
# JSON extraction
# --------------------------------------------------------------------------- #


def test_bare_json_object():
    payload, error = extract_json_object('{"status": "ok"}')
    assert error is None and payload == {"status": "ok"}


def test_json_in_markdown_fence():
    text = '```json\n{"status": "ok", "message": "hi"}\n```'
    payload, error = extract_json_object(text)
    assert error is None and payload["message"] == "hi"


def test_json_embedded_in_explanation_text():
    text = 'Sure! Here is the answer: {"status": "ok"} hope that helps.'
    payload, error = extract_json_object(text)
    assert error is None and payload == {"status": "ok"}


def test_plain_text_is_not_json():
    payload, error = extract_json_object("The connection works fine.")
    assert payload is None and "No valid JSON" in error


def test_empty_response():
    payload, error = extract_json_object(None)
    assert payload is None and error


def test_truncated_json_is_rejected():
    payload, error = extract_json_object('{"status": "ok", "message":')
    assert payload is None and error


# --------------------------------------------------------------------------- #
# Schema validation (pydantic + JSON Schema dict)
# --------------------------------------------------------------------------- #


class Payload(BaseModel):
    status: str
    message: str


def test_pydantic_validation_passes():
    validated, error = validate_structured(
        {"status": "ok", "message": "fine"}, Payload)
    assert error is None
    assert validated.status == "ok"


def test_pydantic_validation_fails_with_clear_error():
    validated, error = validate_structured({"status": 1, "message": "m"},
                                           Payload)
    assert validated is None and "failed schema validation" in error


def test_json_schema_dict_validation():
    schema = {"type": "object", "required": ["status"],
              "properties": {"status": {"type": "string"}}}
    validated, error = validate_structured({"status": "ok"}, schema)
    assert error is None and validated == {"status": "ok"}
    validated, error = validate_structured({"status": 5}, schema)
    assert validated is None and error


def test_invalid_schema_itself_is_reported():
    validated, error = validate_structured({}, {"type": "not-a-type"})
    assert validated is None and "schema" in error


def test_none_schema_returns_payload_unchanged():
    validated, error = validate_structured({"a": 1}, None)
    assert error is None and validated == {"a": 1}


def test_json_schema_generation_from_pydantic():
    schema = json_schema_for(Payload)
    assert schema["type"] == "object"
    assert set(schema["required"]) == {"status", "message"}
    assert json_schema_for({"type": "object"}) == {"type": "object"}
    assert json_schema_for(42) is None


def test_is_pydantic_model():
    assert is_pydantic_model(Payload) is True
    assert is_pydantic_model(Payload(status="s", message="m")) is False
    assert is_pydantic_model(dict) is False


def test_parse_and_validate_pipeline():
    validated, error = parse_and_validate('{"status": "ok", "message": "x"}',
                                          Payload)
    assert error is None and validated.status == "ok"


def test_require_structured_raises():
    with pytest.raises(AIStructuredOutputError):
        require_structured("no json here", Payload)


def test_parsed_json_is_data_and_never_executed():
    # A malicious-looking payload is returned as data - nothing is executed.
    text = '{"status": "__import__(\'os\').system(\'touch /tmp/pwn\')"}'
    validated, error = parse_and_validate(text, Payload)
    # The string content becomes an ordinary attribute value (or a
    # validation error) - either way nothing ran.
    assert error is None or validated is None
    import glob
    assert not glob.glob("/tmp/pwn")


# --------------------------------------------------------------------------- #
# Usage tracker
# --------------------------------------------------------------------------- #


def test_tracker_records_and_aggregates():
    tracker = UsageTracker()
    tracker.record(provider="groq", model="llama", task_name="t1",
                   duration_ms=10.0, status="success",
                   input_tokens=10, output_tokens=5, total_tokens=15)
    tracker.record(provider="gemini", model="gemini-2.0-flash",
                   task_name="t2", duration_ms=20.0, status="failed",
                   error_category="rate_limit")
    summary = tracker.summary()
    assert summary["total_requests"] == 2
    assert summary["successful_requests"] == 1
    assert summary["failed_requests"] == 1
    assert summary["by_provider"]["groq"]["total_tokens"] == 15
    assert summary["by_provider"]["gemini"]["tokens_known"] is False
    assert summary["total_tokens"] == 15
    assert summary["cost"] == "unavailable"
    assert tracker.recent(1)[0]["provider"] == "gemini"


def test_tracker_is_bounded():
    tracker = UsageTracker(max_records=5)
    for index in range(20):
        tracker.record(provider="groq", model="m", task_name=f"t{index}",
                       duration_ms=1.0, status="success")
    summary = tracker.summary()
    assert summary["total_requests"] == 5
    assert tracker.recent(1)[0]["task_name"] == "t19"


def test_tracker_never_stores_prompt_content():
    tracker = UsageTracker()
    entry = tracker.record(provider="groq", model="m", task_name="demo",
                           duration_ms=1.0, status="success")
    assert "prompt" not in entry
    assert "content" not in entry
    assert "user_content" not in entry
