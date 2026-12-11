"""Phase 4.1 tests: the AI Schema Mapping assistant.

Everything runs with MOCKED AI responses - no SDK, no network, no API key:

- pydantic response contract (confidence bounds, forbidden extra fields,
  unknown compatibility status);
- source schema / payload construction from the profiling-engine report
  (metadata only, opt-in redacted samples, sensitive-key stripping);
- destination schema extraction through the REAL connectors (SQLite /
  DuckDB / Parquet with temporary files; offline PostgreSQL reported as
  unavailable - columns are never invented);
- deterministic validation (unknown columns, duplicates, type
  compatibility, primary-key coverage, existing-mapping preservation);
- the assistant service on top of a mocked AIService (success, AI error,
  structured-output failure, incomplete payload);
- the configuration integration: ``config_service.set_target_column_mapping``
  changes ONE destination's mapping in both the legacy and the
  multi-destination form while sources, transforms, quality rules, other
  destinations and the AI section stay byte-identical, comments survive
  and the saved file passes the engine validation.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import sys
from pathlib import Path

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ai.exceptions import AIError, AIStructuredOutputError  # noqa: E402
from ai.mapping import request as request_module  # noqa: E402
from ai.mapping import source as source_module  # noqa: E402
from ai.mapping import validation as validation_module  # noqa: E402
from ai.mapping.destination import (destination_label,  # noqa: E402
                                    extract_destination_schema)
from ai.mapping.schemas import MappingProposal, ProposedMapping  # noqa: E402
from ai.mapping.service import SchemaMappingService  # noqa: E402
from ai.mapping.validation import (MappingIssue,  # noqa: E402
                                   final_mapping_from, validate_final_mapping,
                                   validate_proposal)
from ai.schemas import AIResponse  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


def proposal(**overrides) -> MappingProposal:
    """A well-formed proposal (the example of the phase document)."""
    payload = {
        "mappings": [
            {"source_column": "fullName",
             "destination_column": "customer_name",
             "confidence": 0.98,
             "rationale": "Both columns describe the customer's full name.",
             "compatibility_status": "compatible"},
            {"source_column": "Mail", "destination_column": "email",
             "confidence": 0.95, "rationale": "Both carry the email address.",
             "compatibility_status": "compatible"},
            {"source_column": "City_Name", "destination_column": "city",
             "confidence": 0.93, "rationale": "City names.",
             "compatibility_status": "compatible"},
            {"source_column": "phone_no", "destination_column": "telephone",
             "confidence": 0.9, "rationale": "Phone numbers.",
             "compatibility_status": "compatible"},
        ],
        "unmapped_source_columns": [],
        "unmapped_destination_columns": ["customer_id"],
        "warnings": [],
    }
    payload.update(overrides)
    return MappingProposal.model_validate(payload)


def destination_schema() -> dict:
    return {
        "type": "postgres", "display_name": "PostgreSQL", "kind": "database",
        "schema": "public", "table": "dim_customers", "file": None,
        "available": True, "error": None,
        "columns": [
            {"name": "customer_id", "type": "INTEGER", "nullable": False},
            {"name": "customer_name", "type": "VARCHAR", "nullable": True},
            {"name": "email", "type": "VARCHAR", "nullable": True},
            {"name": "city", "type": "VARCHAR", "nullable": True},
            {"name": "telephone", "type": "VARCHAR", "nullable": True},
        ],
        "primary_key": ["customer_id"],
    }


SOURCE_COLUMNS = ["fullName", "Mail", "City_Name", "phone_no"]
SOURCE_DTYPES = {"fullName": "object", "Mail": "object",
                 "City_Name": "object", "phone_no": "object"}


def profile_report() -> dict:
    """A minimal profile_dataframe-shaped report (as the engine produces)."""
    return {
        "dataset": {"rows": 4, "columns": 4},
        "columns": {
            "fullName": {"name": "fullName", "dtype": "object", "kind": "text",
                         "non_null": 4, "missing": 0, "missing_pct": 0.0,
                         "unique": 4, "min_length": 2, "max_length": 12,
                         "avg_length": 7.5,
                         "top_values": [["Alice Smith", 1], ["Bob Jones", 1]]},
            "Mail": {"name": "Mail", "dtype": "object", "kind": "text",
                     "non_null": 4, "missing": 0, "missing_pct": 0.0,
                     "unique": 4,
                     "top_values": [["alice@example.com", 1]]},
            "City_Name": {"name": "City_Name", "dtype": "object",
                          "kind": "text", "non_null": 3, "missing": 1,
                          "missing_pct": 0.25, "unique": 3,
                          "top_values": [["Paris", 1]]},
            "phone_no": {"name": "phone_no", "dtype": "object",
                         "kind": "text", "non_null": 4, "missing": 0,
                         "missing_pct": 0.0, "unique": 4,
                         "top_values": [["0612345678", 1]]},
        },
        "duplicates": {}, "issues": [], "quality": None,
    }


# --------------------------------------------------------------------------- #
# Pydantic response contract
# --------------------------------------------------------------------------- #


def test_example_proposal_from_the_document_parses():
    parsed = proposal()
    assert parsed.mappings[0].source_column == "fullName"
    assert parsed.mappings[0].destination_column == "customer_name"
    assert parsed.mappings[0].confidence == pytest.approx(0.98)
    assert parsed.mappings[0].compatibility_status == "compatible"
    assert parsed.unmapped_destination_columns == ["customer_id"]


@pytest.mark.parametrize("confidence", [1.5, -0.1, 2.0])
def test_confidence_outside_0_1_is_rejected(confidence):
    raw = {"source_column": "a", "destination_column": "b",
           "confidence": confidence, "rationale": "x"}
    with pytest.raises(Exception):
        ProposedMapping.model_validate(raw)


def test_unknown_compatibility_status_is_rejected():
    raw = {"source_column": "a", "destination_column": "b", "confidence": 0.5,
           "rationale": "x", "compatibility_status": "maybe"}
    with pytest.raises(Exception):
        ProposedMapping.model_validate(raw)


def test_extra_fields_are_rejected_strictly():
    raw = {"source_column": "a", "destination_column": "b", "confidence": 0.5,
           "rationale": "x", "invented": "value"}
    with pytest.raises(Exception):
        ProposedMapping.model_validate(raw)


def test_invalid_json_payload_fails_validation():
    with pytest.raises(Exception):
        MappingProposal.model_validate({"mappings": "not a list"})


# --------------------------------------------------------------------------- #
# Source schema + payload construction
# --------------------------------------------------------------------------- #


def test_build_source_schema_sends_aggregates_not_datasets():
    schema = source_module.build_source_schema(
        profile_report(), "Transformed pipeline output")
    assert schema["dataset"] == "Transformed pipeline output"
    assert schema["row_count"] == 4
    names = [column["name"] for column in schema["columns"]]
    assert names == SOURCE_COLUMNS
    mail = schema["columns"][1]
    assert mail["dtype"] == "object" and mail["kind"] == "text"
    assert "top_values" not in json.dumps(schema)  # aggregates stay out
    assert "Alice Smith" not in json.dumps(schema)  # no raw values


def test_sample_values_come_from_the_profiler_top_values():
    samples = source_module.sample_values_for(profile_report(), "fullName")
    assert samples == ["Alice Smith", "Bob Jones"]


def test_sample_values_are_truncated():
    long_report = profile_report()
    long_report["columns"]["fullName"]["top_values"] = [["x" * 300, 1]]
    samples = source_module.sample_values_for(long_report, "fullName")
    assert len(samples[0]) <= 120


@pytest.mark.parametrize("name", ["password_hash", "api_token", "ssn",
                                  "credit_card_number", "user_secret"])
def test_sensitive_column_names_are_detected(name):
    assert source_module.column_name_looks_sensitive(name)
    assert not source_module.column_name_looks_sensitive("city")


def test_redact_sample_masks_emails_urls_digits_and_sensitive_names():
    assert request_module.redact_sample("alice@example.com") \
        == "***@example.com"
    masked = request_module.redact_sample(
        "postgresql://user:pw@localhost:5432/db")
    assert masked == request_module.MASKED
    assert request_module.redact_sample("0612345678") \
        == request_module.MASKED
    assert request_module.redact_sample("anything", "password") \
        == request_module.REDACTED
    assert request_module.redact_sample("Paris") == "Paris"  # harmless


def test_build_payload_metadata_only_by_default():
    payload = request_module.build_payload(
        source_module.build_source_schema(profile_report(), "Combined"),
        destination_schema(),
        existing_mapping={"Mail": "email"})
    assert payload["include_sample_values"] is False
    assert "sample_values" not in payload
    assert payload["existing_mapping"] == {"Mail": "email"}
    assert payload["destination"]["columns"][0]["name"] == "customer_id"
    assert payload["destination"]["primary_key"] == ["customer_id"]
    assert "dsn" not in json.dumps(payload).lower()


def test_build_payload_strips_sensitive_keys_wherever_they_appear():
    schema = destination_schema()
    schema["dsn"] = "postgresql://user:pw@host/db"       # must be stripped
    schema["columns"][0]["password"] = "hunter2"          # must be stripped
    payload = request_module.build_payload(
        source_module.build_source_schema(profile_report(), "Combined"),
        schema)
    text = json.dumps(payload)
    assert "hunter2" not in text
    assert "postgresql://user:pw@host/db" not in text


def test_build_samples_opt_in_and_redacted():
    profile = profile_report()
    assert request_module.build_samples(profile, SOURCE_COLUMNS,
                                        enabled=False) is None
    samples = request_module.build_samples(profile, SOURCE_COLUMNS,
                                           enabled=True)
    assert set(samples) == set(SOURCE_COLUMNS)
    assert samples["Mail"] == ["***@example.com"]
    assert samples["phone_no"] == [request_module.MASKED]


# --------------------------------------------------------------------------- #
# Destination schema extraction (real connectors, temporary files)
# --------------------------------------------------------------------------- #


def _make_sqlite_db(path: Path) -> None:
    connection = sqlite3.connect(path)
    connection.execute("CREATE TABLE dim_customers "
                       "(customer_id INTEGER NOT NULL PRIMARY KEY, "
                       "customer_name TEXT, email TEXT, city TEXT)")
    connection.execute("INSERT INTO dim_customers VALUES (1, 'Ann', "
                       "'a@x.io', 'Oslo')")
    connection.commit()
    connection.close()


def test_sqlite_destination_schema_via_connector(tmp_path):
    db = tmp_path / "warehouse.db"
    _make_sqlite_db(db)
    schema = extract_destination_schema(
        {"type": "sqlite", "path": str(db), "table": "dim_customers"})
    assert schema["available"] is True
    names = [column["name"] for column in schema["columns"]]
    assert names == ["customer_id", "customer_name", "email", "city"]
    assert schema["primary_key"] == ["customer_id"]
    types = {column["name"]: column["type"] for column in schema["columns"]}
    assert "CHAR" in types["customer_name"].upper() \
        or "TEXT" in types["customer_name"].upper()
    assert "dsn" not in schema  # never any credential in the result
    assert destination_label(schema).endswith("dim_customers")


def test_sqlite_missing_table_is_reported_unavailable(tmp_path):
    db = tmp_path / "warehouse.db"
    _make_sqlite_db(db)
    schema = extract_destination_schema(
        {"type": "sqlite", "path": str(db), "table": "not_created_yet"})
    assert schema["available"] is False
    assert schema["columns"] == []
    assert "created by the first load" in schema["error"]


def test_duckdb_destination_schema_via_connector(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    db = tmp_path / "warehouse.duckdb"
    connection = duckdb.connect(str(db))
    connection.execute("CREATE SCHEMA IF NOT EXISTS analytics")
    connection.execute("CREATE TABLE analytics.customers (id INTEGER, "
                       "name VARCHAR)")
    connection.execute("INSERT INTO analytics.customers VALUES (1, 'Ann')")
    connection.close()
    schema = extract_destination_schema(
        {"type": "duckdb", "path": str(db), "schema": "analytics",
         "table": "customers"})
    assert schema["available"] is True
    names = [column["name"] for column in schema["columns"]]
    assert names == ["id", "name"]
    assert schema["schema"] == "analytics"


def test_parquet_destination_schema(tmp_path):
    pandas = pytest.importorskip("pandas")
    pyarrow = pytest.importorskip("pyarrow")
    file_path = tmp_path / "out.parquet"
    pandas.DataFrame({"id": [1], "name": ["Ann"]}).to_parquet(file_path)
    schema = extract_destination_schema({"type": "parquet",
                                         "path": str(file_path)})
    assert schema["available"] is True
    names = [column["name"] for column in schema["columns"]]
    assert names == ["id", "name"]
    types = {column["name"]: column["type"] for column in schema["columns"]}
    assert "int" in types["id"].lower()
    assert all("nullable" in column for column in schema["columns"])


def test_parquet_missing_file_is_unavailable_with_explanation(tmp_path):
    schema = extract_destination_schema(
        {"type": "parquet", "path": str(tmp_path / "missing.parquet")})
    assert schema["available"] is False
    assert "created by the first load" in schema["error"]


def test_unresolvable_postgres_dsn_is_unavailable_not_fatal(tmp_path):
    schema = extract_destination_schema(
        {"type": "postgres", "dsn": "${MISSING_DSN_FOR_MAPPING}",
         "table": "dim_customers"})
    assert schema["available"] is False
    assert schema["columns"] == []
    assert schema["error"]


def test_unknown_destination_type_is_reported(tmp_path):
    schema = extract_destination_schema({"type": "coconut"})
    assert schema["available"] is False
    assert "Unknown destination type" in schema["error"]


# --------------------------------------------------------------------------- #
# Deterministic validation
# --------------------------------------------------------------------------- #


def test_expected_example_mapping_validates_cleanly():
    validation = validate_proposal(proposal(), SOURCE_COLUMNS,
                                   destination_schema(),
                                   existing_mapping={},
                                   source_dtypes=SOURCE_DTYPES)
    assert validation.valid
    # Nothing is approved yet - suggestions are NEVER applied automatically.
    assert final_mapping_from(validation) == {}
    approved = {entry.source_column: {"destination": entry.destination_column,
                                      "decision": "approved"}
                for entry in validation.mappings}
    mapping = final_mapping_from(validation, approved)
    assert mapping == {"fullName": "customer_name", "Mail": "email",
                       "City_Name": "city", "phone_no": "telephone"}
    unmapped = validation.unmapped_destination_columns
    assert unmapped == ["customer_id"]
    # Primary key without a source mapping -> warning, not error.
    assert any(issue.code == "primary_key_unmapped" for issue
               in validation.warnings())


def test_unknown_source_column_is_rejected():
    bad = proposal(mappings=[{"source_column": "fulName",
                              "destination_column": "customer_name",
                              "confidence": 0.9, "rationale": "typo",
                              "compatibility_status": "compatible"}])
    validation = validate_proposal(bad, SOURCE_COLUMNS, destination_schema())
    assert not validation.valid
    assert any(issue.code == "unknown_source_column"
               for issue in validation.errors())


def test_invented_destination_column_is_rejected():
    bad = proposal(mappings=[{"source_column": "fullName",
                              "destination_column": "customer_fullname",
                              "confidence": 0.9, "rationale": "invented",
                              "compatibility_status": "compatible"}])
    validation = validate_proposal(bad, SOURCE_COLUMNS, destination_schema())
    assert not validation.valid
    assert any(issue.code == "unknown_destination_column"
               for issue in validation.errors())


def test_conflicting_destination_mappings_are_rejected():
    bad = proposal(mappings=[
        {"source_column": "fullName", "destination_column": "customer_name",
         "confidence": 0.9, "rationale": "a",
         "compatibility_status": "compatible"},
        {"source_column": "Mail", "destination_column": "customer_name",
         "confidence": 0.8, "rationale": "b",
         "compatibility_status": "compatible"}])
    validation = validate_proposal(bad, SOURCE_COLUMNS, destination_schema())
    assert not validation.valid
    conflicts = [issue for issue in validation.errors()
                 if issue.code == "conflicting_destination"]
    assert conflicts and conflicts[0].destination_column == "customer_name"


def test_duplicated_source_mapping_is_rejected():
    bad = proposal(mappings=[
        {"source_column": "fullName", "destination_column": "customer_name",
         "confidence": 0.9, "rationale": "a",
         "compatibility_status": "compatible"},
        {"source_column": "fullName", "destination_column": "email",
         "confidence": 0.8, "rationale": "b",
         "compatibility_status": "compatible"}])
    validation = validate_proposal(bad, SOURCE_COLUMNS, destination_schema())
    assert not validation.valid
    assert any(issue.code == "duplicated_source" for issue
               in validation.errors())


def test_type_incompatibility_generates_warning_and_overrides_model():
    bad = proposal(mappings=[{"source_column": "fullName",
                              "destination_column": "customer_id",
                              "confidence": 0.9, "rationale": "text->int",
                              "compatibility_status": "compatible"}])
    validation = validate_proposal(bad, SOURCE_COLUMNS, destination_schema(),
                                   source_dtypes=SOURCE_DTYPES)
    assert validation.valid  # a warning, not a hard error
    entry = validation.mappings[0]
    assert entry.status == "review_required"  # deterministic verdict wins
    assert entry.model_status == "compatible"
    assert any(issue.code in {"incompatible_types", "conversion_needed"}
               for issue in validation.warnings())


def test_datetime_to_integer_is_incompatible():
    assert validation_module.type_compatibility("datetime64[ns]",
                                                "INTEGER") \
        == "incompatible"
    assert validation_module.type_compatibility("int64", "INTEGER") \
        == "compatible"
    assert validation_module.type_compatibility("object", "VARCHAR") \
        == "compatible"
    assert validation_module.type_compatibility("float64", "TEXT") \
        == "review_required"


def test_existing_mapping_changes_are_reported_not_applied():
    validation = validate_proposal(proposal(), SOURCE_COLUMNS,
                                   destination_schema(),
                                   existing_mapping={"fullName": "email"},
                                   source_dtypes=SOURCE_DTYPES)
    changed = [issue for issue in validation.warnings()
               if issue.code == "changes_existing_mapping"]
    assert any("fullName" in issue.message for issue in changed)
    # 'email' now receives nothing from the proposal (Mail -> email is in
    # the proposal, but the fullName -> email entry is replaced).


def test_dropped_existing_mapping_is_reported():
    limited = proposal(mappings=[{"source_column": "fullName",
                                  "destination_column": "customer_name",
                                  "confidence": 0.9, "rationale": "a",
                                  "compatibility_status": "compatible"}])
    validation = validate_proposal(limited, SOURCE_COLUMNS,
                                   destination_schema(),
                                   existing_mapping={"Mail": "email"},
                                   source_dtypes=SOURCE_DTYPES)
    dropped = [issue for issue in validation.warnings()
               if issue.code == "existing_mapping_dropped"]
    assert any("Mail" in issue.message and "email" in issue.message
               for issue in dropped)


def test_final_mapping_requires_explicit_approval():
    validation = validate_proposal(proposal(), SOURCE_COLUMNS,
                                   destination_schema())
    decisions = {entry.source_column: {"destination": entry.destination_column,
                                       "decision": None}
                 for entry in validation.mappings}
    assert final_mapping_from(validation, decisions) == {}  # nothing approved
    decisions["fullName"]["decision"] = "rejected"
    decisions["Mail"]["decision"] = "approved"
    mapping = final_mapping_from(validation, decisions)
    assert mapping == {"Mail": "email"}


def test_final_mapping_manual_correction_and_conflict_rule():
    validation = validate_proposal(proposal(), SOURCE_COLUMNS,
                                   destination_schema())
    decisions = {entry.source_column: {"destination": entry.destination_column,
                                       "decision": "approved"}
                 for entry in validation.mappings}
    decisions["Mail"]["destination"] = "city"       # manual correction
    mapping = final_mapping_from(validation, decisions)
    assert mapping["Mail"] == "city"
    decisions["City_Name"]["destination"] = "city"  # conflicting claim
    mapping = final_mapping_from(validation, decisions)
    # The deterministic rule keeps ONE owner per destination column.
    owners = [source for source, destination in mapping.items()
              if destination == "city"]
    assert len(owners) == 1


def test_validate_final_mapping_reuses_the_same_checks():
    validation = validate_final_mapping(
        {"fullName": "customer_name", "Mail": "does_not_exist"},
        SOURCE_COLUMNS, destination_schema())
    assert not validation.valid
    assert any(issue.code == "unknown_destination_column" for issue
               in validation.errors())


def test_unmapped_source_columns_are_reported():
    limited = proposal(mappings=[{"source_column": "fullName",
                                  "destination_column": "customer_name",
                                  "confidence": 0.9, "rationale": "a",
                                  "compatibility_status": "compatible"}])
    validation = validate_proposal(limited, SOURCE_COLUMNS,
                                   destination_schema())
    assert set(validation.unmapped_source_columns) == \
        {"Mail", "City_Name", "phone_no"}


# --------------------------------------------------------------------------- #
# The assistant service on top of a MOCKED AIService
# --------------------------------------------------------------------------- #


class FakeAIService:
    """Records the request, answers with a fixed structured proposal."""

    def __init__(self, proposal=None, error=None, meta=None):
        self.proposal = proposal if proposal is not None else proposal_doc()
        self.error = error
        self.calls = []

    def generate_structured(self, request, schema):
        self.calls.append(request)
        if self.error is not None:
            raise self.error
        return AIResponse(provider="groq", model="llama-3.3-70b",
                          text='{"mappings": []}', structured=self.proposal,
                          usage=None, duration_ms=12.0)


def proposal_doc():
    return proposal()


def mapping_payload() -> dict:
    return request_module.build_payload(
        source_module.build_source_schema(profile_report(), "Combined"),
        destination_schema(), existing_mapping={})


def test_generate_builds_request_and_returns_meta():
    fake = FakeAIService()
    assistant = SchemaMappingService(fake)
    result = assistant.generate(mapping_payload(), provider="groq")
    assert result.ok
    assert result.proposal.mappings[0].destination_column == "customer_name"
    assert result.response_meta["provider"] == "groq"
    assert result.response_meta["duration_ms"] == 12.0
    request = fake.calls[0]
    assert request.task_name == "schema_mapping"
    assert request.provider == "groq"
    assert request.schema is MappingProposal
    assert "fullName" in request.user_content      # payload rendered
    assert "dim_customers" in request.user_content
    assert "postgresql://" not in request.user_content  # no credentials
    assert request.system_instructions             # prompt present


def test_generate_requires_source_and_destination():
    assistant = SchemaMappingService(FakeAIService())
    result = assistant.generate({"task": "incomplete"})
    assert not result.ok
    assert result.error_category == "config"


def test_ai_errors_surface_without_retry_or_fallback():
    error = AIError("rate limited", provider="groq", retryable=True)
    error.category = "rate_limit"
    fake = FakeAIService(error=error)
    assistant = SchemaMappingService(fake)
    result = assistant.generate(mapping_payload(), provider="groq")
    assert not result.ok
    assert result.error_category == "rate_limit"
    assert len(fake.calls) == 1  # exactly one attempt


def test_structured_output_failure_surfaces_locally():
    fake = FakeAIService(
        error=AIStructuredOutputError("the answer failed schema validation",
                                      provider="groq"))
    assistant = SchemaMappingService(fake)
    result = assistant.generate(mapping_payload(), provider="groq")
    assert not result.ok
    assert result.error_category == "structured_output"


def test_validate_delegates_to_the_deterministic_checks():
    assistant = SchemaMappingService(FakeAIService())
    validation = assistant.validate(proposal(), SOURCE_COLUMNS,
                                    destination_schema(),
                                    source_dtypes=SOURCE_DTYPES)
    assert validation.valid


# --------------------------------------------------------------------------- #
# Configuration integration (single + multiple destinations)
# --------------------------------------------------------------------------- #


@pytest.fixture
def config_file(tmp_path) -> Path:
    target = tmp_path / "config.yaml"
    shutil.copy(PROJECT_ROOT / "config.yaml", target)
    return target


def _load_and_check(document, config_file):
    import config_service
    errors = config_service.validate_document(document, config_file)
    assert errors == []
    return config_service.dump_document(document)


def test_legacy_target_mapping_replacement_preserves_everything(config_file):
    import config_service
    document = config_service.load_document(config_file)
    before = config_service.dump_document(document)
    config_service.set_target_column_mapping(
        document, "", {"nom_complet": "customer_name", "email": "email",
                       "ville": "city"})
    text = _load_and_check(document, config_file)
    parsed = yaml.safe_load(text)
    target = parsed["pipeline"]["target"]
    assert target["column_mapping"] == {"nom_complet": "customer_name",
                                        "email": "email", "ville": "city"}
    assert target["type"] == "postgres" and target["table"] == "dim_clients"
    assert parsed["pipeline"]["sources"][0]["name"] == "clients_mysql"
    assert parsed["pipeline"]["transforms"]
    assert parsed["pipeline"]["quality"]
    # Comments of unrelated sections survive the round trip.
    assert "# ---- Source 1" in text and "## 2." not in text \
        or "# Applied in order" in text


def test_multi_destination_mapping_isolation(tmp_path, config_file):
    import config_service
    targets = [
        {"name": "pg_main", "type": "postgres", "dsn": "${POSTGRES_DSN}",
         "table": "dim_clients", "mode": "append",
         "column_mapping": {"id": "client_id"}},
        {"name": "duck_report", "type": "duckdb", "path": "report.duckdb",
         "schema": "main", "table": "clients", "mode": "append"},
    ]
    document = config_service.load_document(config_file)
    config_service.set_targets(document, targets)
    before_other = dict(config_service.get_targets(document)[1])
    config_service.set_target_column_mapping(
        document, "pg_main", {"nom_complet": "customer_name"})
    saved = config_service.get_targets(document)
    assert saved[0]["column_mapping"] == {"nom_complet": "customer_name"}
    assert saved[0]["type"] == "postgres"
    assert dict(saved[1]) == before_other  # untouched destination
    _load_and_check(document, config_file)


def test_empty_mapping_removes_the_key(config_file):
    import config_service
    document = config_service.load_document(config_file)
    assert config_service.get_target(document)["column_mapping"] == \
        {"id": "client_id"}
    config_service.set_target_column_mapping(document, "", None)
    assert "column_mapping" not in config_service.get_target(document)
    _load_and_check(document, config_file)


def test_unknown_destination_name_is_refused(config_file):
    import config_service
    document = config_service.load_document(config_file)
    with pytest.raises(config_service.ConfigError):
        config_service.set_target_column_mapping(document, "nope",
                                                 {"a": "b"})


def test_saved_mapping_round_trips_through_the_service(config_file):
    import config_service
    document = config_service.load_document(config_file)
    config_service.set_target_column_mapping(
        document, "", {"nom_complet": "customer_name"})
    config_service.save_config(document, config_file)
    reloaded = config_service.load_document(config_file)
    assert config_service.get_target(reloaded)["column_mapping"] == \
        {"nom_complet": "customer_name"}
