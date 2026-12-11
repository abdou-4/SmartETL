"""MongoDB configuration and Data Sources UI integration tests.

These tests exercise the pure configuration-form/view helpers. The live
MongoDB explorer is tested through the connector fakes in test_mongodb_source
and does not require a MongoDB server.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402
from connectors import SOURCE_CONNECTORS  # noqa: E402


def test_mongodb_configuration_form_defaults_and_env_reference_round_trip():
    connector = SOURCE_CONNECTORS["mongodb"]()
    current = {
        "name": "mongo_customers",
        "type": "mongodb",
        "uri": "${MONGODB_URI}",
        "database": "application",
        "collection": "customers",
        "filter": {"active": True},
        "projection": {"_id": 0, "email": 1},
    }

    values = app.form_initial_values(connector, current)
    assert values["uri"] == "MONGODB_URI"
    assert values["database"] == "application"
    assert values["collection"] == "customers"
    assert json.loads(values["filter"]) == {"active": True}
    assert json.loads(values["projection"]) == {"_id": 0, "email": 1}

    rebuilt, errors = app.build_source_from_form(
        connector, values, name_value="mongo_customers",
        current_source=current)
    assert errors == []
    assert rebuilt == current


def test_mongodb_configuration_form_rejects_invalid_json_and_non_objects():
    connector = SOURCE_CONNECTORS["mongodb"]()
    values = app.form_initial_values(connector, None)
    values.update({"uri": "MONGODB_URI", "database": "application",
                   "collection": "customers", "filter": "[1, 2]"})
    rebuilt, errors = app.build_source_from_form(
        connector, values, name_value="mongo_customers")
    assert rebuilt is None
    assert any("must be a JSON object" in error for error in errors)

    values["filter"] = "{not valid JSON}"
    rebuilt, errors = app.build_source_from_form(
        connector, values, name_value="mongo_customers")
    assert rebuilt is None
    assert any("must be valid JSON" in error for error in errors)


def test_mongodb_configuration_view_never_exposes_literal_uri():
    view = app.describe_config({"pipeline": {
        "name": "mongo_demo",
        "sources": [{
            "name": "mongo_customers", "type": "mongodb",
            "uri": "mongodb://reader:super-secret@example.test:27017",
            "database": "application", "collection": "customers",
            "filter": {"active": True},
        }],
        "transforms": [],
        "target": {"type": "parquet", "path": "out.parquet"},
    }})
    rendered = repr(view)
    assert "super-secret" not in rendered
    assert "mongodb://" not in rendered
    assert view["sources"][0]["uri_variable"] is None
    assert view["sources"][0]["uri_configured"] is True
    assert view["sources"][0]["database"] == "application"
    assert view["sources"][0]["collection"] == "customers"
    assert view["sources"][0]["filter_configured"] is True


def test_mongodb_explorer_is_registered_and_source_label_is_visible():
    assert app.SOURCE_EXPLORERS["mongodb"] is app.render_mongodb_explorer
    assert app.SOURCE_LABELS["mongodb"] == "MongoDB"
    assert app.SOURCE_EXPLANATIONS["mongodb"] == \
        SOURCE_CONNECTORS["mongodb"].description


def test_mongodb_source_card_hides_literal_uri_without_faking_env_variable():
    source = app.describe_config({"pipeline": {
        "name": "mongo_demo",
        "sources": [{
            "name": "mongo_customers", "type": "mongodb",
            "uri": "mongodb://reader:super-secret@example.test:27017",
            "database": "application", "collection": "customers",
        }],
        "transforms": [],
        "target": {"type": "parquet", "path": "out.parquet"},
    }})["sources"][0]
    rows = app._source_card_rows(source)
    rendered = "\n".join(rows)
    assert "configured (URI hidden)" in rendered
    assert "${configured directly" not in rendered
    assert "super-secret" not in rendered


def test_mongodb_source_card_shows_environment_variable_name_only():
    source = app.describe_config({"pipeline": {
        "name": "mongo_demo",
        "sources": [{
            "name": "mongo_customers", "type": "mongodb",
            "uri": "${MONGODB_URI}",
            "database": "application", "collection": "customers",
        }],
        "transforms": [],
        "target": {"type": "parquet", "path": "out.parquet"},
    }})["sources"][0]
    rows = app._source_card_rows(source)
    rendered = "\n".join(rows)
    assert "${MONGODB_URI}" in rendered
    assert "configured directly" not in rendered


def test_mongodb_explorer_resolves_uri_from_raw_config_without_exposing_it(monkeypatch):
    """The explorer must validate raw YAML, not the sanitized display view."""
    secret_uri = "mongodb://reader:private-test-password@example.test:27017"
    config = {"pipeline": {"sources": [{
        "name": "mongo_customers", "type": "mongodb",
        "uri": "${MONGODB_URI}", "database": "application",
        "collection": "customers", "filter": {"active": True},
    }]}}
    display_source = app.describe_config(config)["sources"][0]
    assert "uri" not in display_source
    assert secret_uri not in repr(display_source)

    raw_source = app._raw_configured_source(
        display_source, config, "mongodb")
    assert raw_source is not None
    assert raw_source["uri"] == "${MONGODB_URI}"

    monkeypatch.setenv("MONGODB_URI", secret_uri)
    normalized = SOURCE_CONNECTORS["mongodb"]().normalize_config(
        raw_source, expand=app.etl._expand_env)
    assert normalized["uri"] == secret_uri
    assert secret_uri not in repr(display_source)


def test_mongodb_explorer_uses_raw_config_for_validation_and_never_renders_uri(monkeypatch):
    secret_uri = "mongodb://reader:private-test-password@example.test:27017"
    config = {"pipeline": {"sources": [{
        "name": "mongo_customers", "type": "mongodb",
        "uri": "${MONGODB_URI}", "database": "application",
        "collection": "customers",
    }]}}
    view = app.describe_config(config)
    monkeypatch.setenv("MONGODB_URI", secret_uri)
    monkeypatch.setattr(app.etl, "load_config", lambda _path: config)
    monkeypatch.setattr(app.st, "session_state", {}, raising=False)

    displayed = []
    for method in ("markdown", "text", "caption", "warning", "error", "info"):
        monkeypatch.setattr(app.st, method,
                            lambda value, *args, _method=method, **kwargs:
                            displayed.append((_method, str(value))), raising=False)

    connector = SOURCE_CONNECTORS["mongodb"]()
    captured = {}
    monkeypatch.setattr(app, "get_source_connector", lambda _name: connector)

    def fake_test_connection(source):
        captured["uri"] = source["uri"]
        return {"available": False, "error": "synthetic unavailable"}

    monkeypatch.setattr(connector, "test_connection", fake_test_connection)
    app.render_mongodb_explorer(view, "mongodb")

    assert captured["uri"] == secret_uri
    rendered = "\n".join(value for _, value in displayed)
    assert secret_uri not in rendered
    assert "private-test-password" not in rendered
    assert "MongoDB is unreachable" in rendered


def test_raw_mongodb_source_lookup_requires_matching_name_and_type():
    display_source = {"name": "mongo_customers", "type": "mongodb"}
    wrong_type = {"pipeline": {"sources": [{
        "name": "mongo_customers", "type": "mysql", "uri": "not-a-mongo-uri"}]}}
    assert app._raw_configured_source(display_source, wrong_type, "mongodb") is None
