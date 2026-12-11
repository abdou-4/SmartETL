"""Phase 3 tests: connector metadata contracts and registry discovery.

Covers the extensibility architecture for connectors WITHOUT touching any
database:

- every built-in connector is discoverable through the registry metadata
  APIs, with stable identifiers and complete metadata;
- duplicate registration and missing metadata are explicit errors;
- configuration fields are structured (required/optional, sensitive
  designation, kinds) and JSON-serializable;
- capabilities mirror what the connectors REALLY implement;
- source/destination separation (the same type name in both roles);
- registration validity reporting.

Offline: no server, no credential, no real database.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors import (DESTINATION_CAPABILITIES, SOURCE_CAPABILITIES,
                        ConfigError, DestinationConnector,
                        DESTINATION_CONNECTORS, SourceConnector,
                        SOURCE_CONNECTORS, destination_type_names,
                        get_destination_capabilities,
                        get_destination_metadata, get_source_capabilities,
                        get_source_config_schema, get_source_connector,
                        get_source_metadata,
                        is_registered_destination, is_registered_source,
                        list_destination_metadata, list_source_metadata,
                        register_destination, register_source,
                        source_type_names, validate_registrations)
from connectors.metadata import (ConnectorMetadata, describe_capability,
                                 validate_connector_registration)

EXPECTED_SOURCES = {"csv", "excel", "json", "mongodb", "mysql", "parquet",
                    "postgres", "sqlite"}
EXPECTED_DESTINATIONS = {"duckdb", "parquet", "postgres", "sqlite"}


# --------------------------------------------------------------------------- #
# Discovery of the built-in connectors
# --------------------------------------------------------------------------- #


def test_all_builtin_sources_are_discoverable():
    assert source_type_names() == tuple(sorted(EXPECTED_SOURCES))


def test_all_builtin_destinations_are_discoverable():
    assert destination_type_names() == tuple(sorted(EXPECTED_DESTINATIONS))


def test_list_source_metadata_covers_every_source():
    listed = {entry.identifier for entry in list_source_metadata()}
    assert listed == EXPECTED_SOURCES


def test_list_destination_metadata_covers_every_destination():
    listed = {entry.identifier for entry in list_destination_metadata()}
    assert listed == EXPECTED_DESTINATIONS


def test_metadata_identifiers_are_stable_type_names():
    for entry in list_source_metadata() + list_destination_metadata():
        assert entry.identifier == entry.identifier.strip()
        assert entry.identifier  # non-empty stable identifier
        assert entry.connector_type in {"source", "destination"}


def test_every_connector_has_identity_metadata():
    for entry in list_source_metadata() + list_destination_metadata():
        assert entry.display_name
        assert entry.description
        assert entry.version
        assert isinstance(entry.version, str)


def test_unknown_identifiers_raise_clear_errors():
    with pytest.raises(ConfigError) as excinfo:
        get_source_metadata("oracle")
    assert "oracle" in str(excinfo.value)
    assert "csv" in str(excinfo.value)       # lists the registered types
    with pytest.raises(ConfigError):
        get_destination_metadata("oracle")


def test_unknown_role_is_rejected():
    with pytest.raises(ValueError):
        etl.get_connector("csv", "middleware")


# --------------------------------------------------------------------------- #
# Registration behaviour
# --------------------------------------------------------------------------- #


class _MinimalSource(SourceConnector):
    type_name = "csv"           # deliberately collides with the built-in

    def extract(self, source):
        raise NotImplementedError

    def get_metadata(self, source):
        raise NotImplementedError

    def preview(self, source, limit=10):
        raise NotImplementedError


def test_duplicate_source_registration_is_an_error():
    with pytest.raises(ValueError) as excinfo:
        register_source(_MinimalSource)
    assert "csv" in str(excinfo.value)
    # The built-in registration is untouched.
    assert SOURCE_CONNECTORS["csv"] is not _MinimalSource


class _MinimalDestination(DestinationConnector):
    type_name = "duckdb"

    def test_connection(self, target):
        raise NotImplementedError

    def inspect_destination(self, target):
        raise NotImplementedError

    def load(self, dataframe, target, mode):
        raise NotImplementedError


def test_duplicate_destination_registration_is_an_error():
    with pytest.raises(ValueError):
        register_destination(_MinimalDestination)
    assert DESTINATION_CONNECTORS["duckdb"] is not _MinimalDestination


def test_re_registering_the_same_class_is_idempotent():
    from connectors.sources.csv_source import CsvSourceConnector
    register_source(CsvSourceConnector)     # same class: allowed, no error
    assert SOURCE_CONNECTORS["csv"] is CsvSourceConnector


def test_registration_without_type_name_is_rejected():
    class _Anonymous(SourceConnector):
        type_name = ""

        def extract(self, source):
            ...

        def get_metadata(self, source):
            ...

        def preview(self, source, limit=10):
            ...

    with pytest.raises(ValueError):
        register_source(_Anonymous)


def test_is_registered_helpers():
    assert is_registered_source("csv")
    assert not is_registered_source("oracle")
    assert is_registered_destination("parquet")
    assert not is_registered_destination("csv")  # csv is source-only


def test_validate_registrations_reports_no_problems():
    assert validate_registrations() == []


def test_registration_validation_detects_missing_metadata():
    class _Broken(SourceConnector):
        type_name = ""
        display_name = ""
        description = ""
        version = ""               # explicitly broken (base default is set)
        config_form = ({"key": "path", "label": "", "kind": "nope"},)

        def extract(self, source):
            ...

        def get_metadata(self, source):
            ...

        def preview(self, source, limit=10):
            ...

    problems = validate_connector_registration(_Broken)
    joined = "\n".join(problems)
    assert "type_name" in joined
    assert "display_name" in joined
    assert "description" in joined
    assert "version" in joined
    assert "unknown kind" in joined        # kind 'nope' is not renderable
    assert "label" in joined


# --------------------------------------------------------------------------- #
# Configuration schema metadata
# --------------------------------------------------------------------------- #


def test_csv_source_config_schema():
    schema = {field.key: field for field in get_source_config_schema("csv")}
    assert schema["path"].required is True
    assert schema["path"].sensitive is False
    assert schema["separator"].required is False
    assert schema["separator"].default == ","
    # every declared option of the connector is covered by the schema
    csv_meta = get_source_metadata("csv")
    assert (set(schema)
            >= set(csv_meta.required_options) | set(csv_meta.optional_options))


def test_declared_options_without_a_form_entry_are_still_covered():
    # MySQL declares 'query' as required; the schema must expose it even
    # though the interface form renders it (full coverage guarantee).
    schema = {field.key for field in get_source_config_schema("mysql")}
    assert {"dsn", "query", "string_columns"} <= schema


def test_sensitive_fields_are_marked_and_values_are_never_exposed():
    mysql = get_source_metadata("mysql")
    assert "dsn" in mysql.sensitive_options
    schema = {field.key: field for field in mysql.config_fields}
    assert schema["dsn"].sensitive is True
    mongodb = get_source_metadata("mongodb")
    assert "uri" in mongodb.sensitive_options
    # The metadata is field descriptors only - no credential VALUES ever.
    payload = json.dumps(mysql.as_dict())
    assert "mysql+pymysql" not in payload
    assert "${MYSQL_DSN}" not in payload


def test_sensitive_defaults_for_file_connectors():
    for type_name in ("csv", "excel", "json", "parquet"):
        meta = get_source_metadata(type_name)
        assert meta.sensitive_options == ()
        for field in meta.config_fields:
            assert field.sensitive is False


def test_postgres_destination_marks_dsn_sensitive():
    meta = get_destination_metadata("postgres")
    assert "dsn" in meta.sensitive_options
    schema = {field.key: field for field in meta.config_fields}
    assert schema["dsn"].sensitive is True


def test_config_metadata_is_json_serializable():
    payload = {
        "sources": [entry.as_dict() for entry in list_source_metadata()],
        "destinations": [entry.as_dict()
                         for entry in list_destination_metadata()],
    }
    text = json.dumps(payload)          # must not raise
    assert len(text) > 1000


def test_connector_config_forms_unchanged_for_the_interface():
    # The existing interface contract (list of plain dicts) is preserved.
    from connectors.sources.csv_source import CsvSourceConnector
    fields = CsvSourceConnector().form_fields()
    assert isinstance(fields, tuple)
    assert all(isinstance(field, dict) for field in fields)
    assert fields[0]["key"] == "path"


# --------------------------------------------------------------------------- #
# Capability metadata
# --------------------------------------------------------------------------- #


def test_capability_vocabulary_is_respected():
    for entry in list_source_metadata():
        assert entry.capabilities <= SOURCE_CAPABILITIES
    for entry in list_destination_metadata():
        assert entry.capabilities <= DESTINATION_CAPABILITIES


def test_mysql_source_capabilities():
    caps = get_source_capabilities("mysql")
    assert {"extraction", "schema_discovery", "preview",
            "incremental_extraction", "batch_extraction", "query_extraction",
            "table_or_collection_discovery"} <= caps


def test_csv_source_has_no_incremental_capability():
    caps = get_source_capabilities("csv")
    assert "incremental_extraction" not in caps
    assert {"extraction", "preview", "schema_discovery"} <= caps


def test_mongodb_discovers_collections_but_not_sql_queries():
    caps = get_source_capabilities("mongodb")
    assert "table_or_collection_discovery" in caps
    assert "query_extraction" not in caps
    assert "incremental_extraction" not in caps


def test_parquet_destination_only_supports_overwrite_style_loading():
    caps = get_destination_capabilities("parquet")
    assert "refresh" in caps            # the overwrite mode maps to refresh
    assert "append" not in caps
    assert "upsert" not in caps
    assert "transaction_support" not in caps   # atomic replace, not a DB tx
    assert "batch_loading" in caps
    # C8: writing its output file is part of LOADING, not schema creation -
    # the Parquet destination must not advertise 'schema_creation'.
    assert "schema_creation" not in caps
    meta = get_destination_metadata("parquet")
    capability_descriptions = meta.as_dict()["capability_descriptions"]
    assert "schema_creation" not in capability_descriptions


def test_schema_creation_definition_is_narrow_and_documented():
    """C8: the capability means DB schema/table creation, not file writing."""
    from connectors.metadata import describe_capability
    description = describe_capability("schema_creation")
    assert "schema" in description.lower()
    assert "not this capability" in description.lower()  # the file-creation caveat
    # The database destinations that declare 'create_if_missing' keep
    # advertising it.
    for identifier in ("sqlite", "duckdb", "postgres"):
        assert "schema_creation" in get_destination_capabilities(identifier)


def test_postgres_destination_full_capabilities():
    caps = get_destination_capabilities("postgres")
    assert {"loading", "append", "refresh", "upsert", "batch_loading",
            "transaction_support", "schema_creation"} <= caps


def test_capability_descriptions_exist():
    for entry in list_source_metadata() + list_destination_metadata():
        for capability in entry.capabilities:
            assert describe_capability(capability)


# --------------------------------------------------------------------------- #
# Source / destination separation
# --------------------------------------------------------------------------- #


def test_same_type_name_in_both_roles_is_separated():
    source_meta = get_source_metadata("sqlite")
    destination_meta = get_destination_metadata("sqlite")
    assert source_meta.connector_type == "source"
    assert destination_meta.connector_type == "destination"
    # Separate configuration requirements per role: the source only needs
    # the database FILE, the destination additionally needs the TABLE.
    assert "table" not in source_meta.required_options
    assert "table" in destination_meta.required_options


def test_postgres_roles_have_distinct_metadata():
    source_caps = get_source_capabilities("postgres")
    destination_caps = get_destination_capabilities("postgres")
    assert "incremental_extraction" in source_caps
    assert "upsert" in destination_caps
    assert "upsert" not in source_caps


def test_metadata_instances_are_frozen_dataclasses():
    meta = get_source_metadata("csv")
    assert isinstance(meta, ConnectorMetadata)
    with pytest.raises(Exception):
        meta.identifier = "changed"    # frozen: metadata cannot be tampered


def test_registration_order_is_predictable():
    # The listing order is the sorted identifier order - stable across runs.
    assert list_source_metadata() == tuple(
        sorted(list_source_metadata(), key=lambda entry: entry.identifier))


# --------------------------------------------------------------------------- #
# C7: configuration-dependent batching - the STATIC metadata must not
# misrepresent the run-time capability (and vice versa)
# --------------------------------------------------------------------------- #


def test_json_source_static_capability_is_stable_and_honest():
    """The JSON source CAN batch (JSON Lines); the static metadata says so.

    The run-time property (supports_batching) depends on whichever source
    configuration was inspected last - the registry metadata must not.
    """
    caps = get_source_capabilities("json")
    assert "batch_extraction" in caps
    meta = get_source_metadata("json")
    assert meta.batch_limitation
    assert "lines" in meta.batch_limitation      # the condition is stated
    # ... and the advertisement is stable against run-time state changes:
    connector = get_source_connector("json")
    connector.supports_batching_for({"path": "x.json"})   # standard JSON
    assert "batch_extraction" in get_source_capabilities("json")
    connector.supports_batching_for({"path": "x.jsonl", "lines": True})
    assert "batch_extraction" in get_source_capabilities("json")


def test_json_source_run_time_truth_stays_configuration_dependent():
    """The engine keeps asking per configuration - unchanged by C7."""
    connector = get_source_connector("json")
    assert connector.supports_batching_for(
        {"path": "x.jsonl", "lines": True}) is True
    assert connector.supports_batching_for({"path": "x.json"}) is False


def test_plain_boolean_batching_declarations_are_unchanged():
    """Connectors with an unconditional declaration advertise as before."""
    assert "batch_extraction" in get_source_capabilities("csv")
    meta = get_source_metadata("csv")
    assert meta.batch_limitation == ""           # no limitation to document


def test_excel_batch_limitation_travels_with_the_metadata():
    meta = get_source_metadata("excel")
    assert "batch_extraction" in meta.capabilities
    assert "openpyxl" in meta.batch_limitation


def test_batch_limitation_is_serialized_through_discovery():
    payload = etl.describe_component("source", "json")
    assert payload["batch_limitation"]
    assert isinstance(json.dumps(payload), str)


def test_connector_metadata_field_order_preserves_positional_calls():
    # Compatibility: ``batch_limitation`` (C7) sits at the END of the
    # dataclass field sequence, so positional callers written BEFORE the
    # field existed keep binding every argument to the same field.
    meta = ConnectorMetadata(
        "csv", "CSV file", "Reads CSV files.", "source", "1.0.0",
        (),                                     # config_fields
        frozenset({"extraction"}),              # capabilities
        ("path",),                              # required_options
        ("encoding",),                          # optional_options
    )
    assert meta.required_options == ("path",)
    assert meta.optional_options == ("encoding",)
    assert meta.sensitive_options == ()
    assert meta.explorer_kind is None
    # The appended field keeps its default for old-style callers.
    assert meta.batch_limitation == ""

    full = ConnectorMetadata(
        "json", "JSON file", "Reads JSON.", "source", "1.0.0",
        (), frozenset({"extraction"}),
        ("path",), (), (),
        None,                # explorer_kind
        False,               # supports_schemas
        None,                # default_load_mode
        (),                  # supported_load_modes
        "JSON Lines only",   # batch_limitation is the LAST argument
    )
    assert full.batch_limitation == "JSON Lines only"
