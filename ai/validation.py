"""Local structured-response validation (Phase 4.0).

A model returning valid JSON is NOT trusted blindly: every structured
answer is parsed and validated locally before it reaches any caller.

Supported schema forms:

- a **pydantic** model class (primary form): ``model_validate`` gives full
  typed validation and ``model_json_schema()`` gives JSON-Schema generation
  for providers that accept schemas;
- a plain **JSON Schema dict**: validated with :mod:`jsonschema` (already a
  dependency of the interface stack via altair, declared explicitly in
  pyproject.toml so the pin is visible).

Security rules kept here:

- parsed JSON content is returned as data - nothing is ever executed
  (no ``eval``, no ``exec``, no SQL, no code generation);
- errors carry no prompt content, only the validation problem;
- a fenced / embedded JSON object inside ordinary text is extracted with
  :meth:`json.JSONDecoder.raw_decode` - a parser, never code execution.
"""

from __future__ import annotations

import json
from typing import Any

import jsonschema
from pydantic import BaseModel

from ai.exceptions import AIStructuredOutputError


def is_pydantic_model(schema: Any) -> bool:
    """True when ``schema`` is a pydantic model class (not an instance)."""
    return isinstance(schema, type) and issubclass(schema, BaseModel)


def json_schema_for(schema: Any) -> dict[str, Any] | None:
    """JSON Schema for a pydantic model class; ``None`` when unavailable.

    A plain dict schema is returned as-is; anything else yields ``None``.
    """
    if is_pydantic_model(schema):
        return schema.model_json_schema()
    if isinstance(schema, dict):
        return schema
    return None


def extract_json_object(text: str) -> tuple[Any, str | None]:
    """Extract the first JSON object/array embedded in ``text``.

    Handles the common model output shapes: bare JSON, JSON inside
    ```json fences```, JSON preceded by explanation text. Returns
    ``(payload, None)`` on success or ``(None, error_message)`` when no
    valid JSON object/array can be found.
    """
    if text is None:
        return None, "The response contains no text to parse."
    candidate = text.strip()
    # Strip the usual markdown fence decorations, without trusting them.
    if candidate.startswith("```"):
        first_newline = candidate.find("\n")
        if first_newline != -1:
            candidate = candidate[first_newline + 1:]
        if candidate.rstrip().endswith("```"):
            candidate = candidate.rstrip()[:-3]
        candidate = candidate.strip()
    decoder = json.JSONDecoder()
    for start in range(len(candidate)):
        char = candidate[start]
        if char not in "{[":
            continue
        try:
            payload, _ = decoder.raw_decode(candidate[start:])
        except ValueError:
            continue
        return payload, None
    return None, ("No valid JSON object was found in the response "
                  "(the model returned plain text or invalid JSON).")


def validate_structured(payload: Any, schema: Any) -> tuple[Any, str | None]:
    """Validate ``payload`` against a pydantic model or JSON Schema dict.

    Returns ``(validated, None)`` on success - the validated pydantic model
    instance for pydantic schemas, the payload itself for dict schemas -
    or ``(None, error_message)``. The error message describes the
    validation problem only; it never contains prompt or payload content
    beyond the offending schema path.
    """
    if schema is None:
        return payload, None
    if is_pydantic_model(schema):
        try:
            return schema.model_validate(payload), None
        except Exception as exc:  # pydantic.ValidationError and subclasses
            return None, f"The structured response failed schema validation: {exc}"
    if isinstance(schema, dict):
        try:
            jsonschema.validate(instance=payload, schema=schema)
            return payload, None
        except jsonschema.ValidationError as exc:
            path = "/".join(str(part) for part in exc.absolute_path)
            location = f" at '{path}'" if path else ""
            return None, (f"The structured response failed schema validation"
                          f"{location}: {exc.message}")
        except jsonschema.SchemaError as exc:
            return None, f"The provided schema itself is invalid: {exc.message}"
    return None, "No supported schema was provided for validation."


def parse_and_validate(text: str | None, schema: Any) -> tuple[Any, str | None]:
    """Extract, parse and validate a structured response in one step."""
    payload, error = extract_json_object(text or "")
    if error:
        return None, error
    return validate_structured(payload, schema)


def require_structured(text: str | None, schema: Any) -> Any:
    """Like :func:`parse_and_validate` but raises on any problem."""
    validated, error = parse_and_validate(text, schema)
    if error:
        raise AIStructuredOutputError(error)
    return validated
