"""Phase 4.1 OPTIONAL integration test: one real schema-mapping request.

This test is SKIPPED unless ALL of the following hold:

- the environment variable ``SMARTETL_AI_MAPPING_LIVE`` is set to ``1``
  (explicit opt-in, because the request consumes real API quota);
- the API key of the selected provider is present in the environment
  (``SMARTETL_AI_MAPPING_LIVE_PROVIDER`` names it; the default is
  ``groq``), which the AI service resolves like always.

The full unit suite NEVER depends on external APIs. The test uses an
isolated, static payload (a tiny fictional customer schema - the example
of the phase document); nothing touches the user's real databases, files
or configuration. It verifies end-to-end that the configured provider
returns an answer that passes the local pydantic validation and the
deterministic checks - it does NOT judge mapping quality.

Unverified-by-default behaviour (reported honestly in the delivery notes):
live provider behaviour, real token accounting and real latency.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai.config import PROVIDER_NAMES  # noqa: E402
from ai.mapping import request as request_module  # noqa: E402
from ai.mapping import source as source_module  # noqa: E402
from ai.mapping.service import SchemaMappingService  # noqa: E402

PROVIDER = os.environ.get("SMARTETL_AI_MAPPING_LIVE_PROVIDER", "groq")


def _live_allowed() -> bool:
    if os.environ.get("SMARTETL_AI_MAPPING_LIVE") != "1":
        return False
    if PROVIDER not in PROVIDER_NAMES:
        return False
    settings = {"enabled": True, "default_provider": PROVIDER,
                "providers": {PROVIDER: {
                    "enabled": True,
                    "model": os.environ.get(
                        "SMARTETL_AI_MAPPING_LIVE_MODEL",
                        "llama-3.3-70b-versatile"),
                    "api_key_env": f"{PROVIDER.upper()}_API_KEY"}}}
    from ai.service import AIService
    try:
        AIService(settings).get_provider(PROVIDER)
    except Exception:
        return False
    return True


pytestmark = pytest.mark.skipif(
    not _live_allowed(),
    reason="set SMARTETL_AI_MAPPING_LIVE=1 plus the provider API key to "
           "run this OPTIONAL quota-consuming test")


def test_one_real_mapping_request():
    from ai.service import AIService
    from ai.schemas import AIRequest  # noqa: F401  (used via the service)

    settings = {"enabled": True, "default_provider": PROVIDER,
                "providers": {PROVIDER: {
                    "enabled": True,
                    "model": os.environ.get(
                        "SMARTETL_AI_MAPPING_LIVE_MODEL",
                        "llama-3.3-70b-versatile"),
                    "api_key_env": f"{PROVIDER.upper()}_API_KEY"}}}
    service = AIService(settings)
    profile = {
        "dataset": {"rows": 4, "columns": 4},
        "columns": {
            "fullName": {"name": "fullName", "dtype": "object",
                         "kind": "text", "non_null": 4, "missing_pct": 0.0,
                         "unique": 4, "min_length": 2, "max_length": 12},
            "Mail": {"name": "Mail", "dtype": "object", "kind": "text",
                     "non_null": 4, "missing_pct": 0.0, "unique": 4},
            "City_Name": {"name": "City_Name", "dtype": "object",
                          "kind": "text", "non_null": 3, "missing_pct": 0.25,
                          "unique": 3},
            "phone_no": {"name": "phone_no", "dtype": "object",
                         "kind": "text", "non_null": 4, "missing_pct": 0.0,
                         "unique": 4},
        },
    }
    source_schema = source_module.build_source_schema(profile,
                                                      "Combined raw data")
    destination = {
        "type": "postgres", "display_name": "PostgreSQL", "kind": "database",
        "schema": "public", "table": "dim_customers", "file": None,
        "columns": [
            {"name": "customer_id", "type": "INTEGER", "nullable": False},
            {"name": "customer_name", "type": "VARCHAR", "nullable": True},
            {"name": "email", "type": "VARCHAR", "nullable": True},
            {"name": "city", "type": "VARCHAR", "nullable": True},
            {"name": "telephone", "type": "VARCHAR", "nullable": True},
        ],
        "primary_key": ["customer_id"],
    }
    payload = request_module.build_payload(source_schema, destination)
    result = SchemaMappingService(service).generate(payload,
                                                    provider=PROVIDER)
    assert result.ok, f"live request failed: {result.error}"
    validation = SchemaMappingService(service).validate(
        result.proposal, [column["name"] for column in source_schema
                          ["columns"]], destination)
    # Columns were checked against the real schemas - invented ones cannot
    # survive the deterministic validation.
    for issue in validation.errors():
        pytest.fail(f"deterministic validation rejected the live answer: "
                    f"{issue.message}")
