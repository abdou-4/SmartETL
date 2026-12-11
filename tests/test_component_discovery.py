"""Phase 3 tests: unified component discovery.

The discovery layer (``core.discovery``) must answer "which components
exist, what do they require, how are they configured and would this
configuration be valid" with STRUCTURED metadata - no implementation
inspection, no Streamlit, no AI imports.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from core.discovery import (COMPONENT_KINDS, UnknownComponentError,  # noqa: E402
                            available_destinations, available_sources,
                            available_transformations, component_catalog,
                            component_config_schema, describe_component,
                            validate_component_config)


def test_component_kinds_vocabulary():
    assert COMPONENT_KINDS == ("source", "destination", "transformation")


def test_available_sources_returns_all_registered_sources():
    sources = {entry["identifier"] for entry in available_sources()}
    assert sources == {"csv", "excel", "json", "mongodb", "mysql", "parquet",
                       "postgres", "sqlite"}


def test_available_destinations_returns_all_registered_destinations():
    destinations = {entry["identifier"] for entry in available_destinations()}
    assert destinations == {"duckdb", "parquet", "postgres", "sqlite"}


def test_available_transformations_returns_all_registered_transforms():
    transformations = {entry["name"]
                       for entry in available_transformations()}
    assert {"select_columns", "rename", "trim", "lower", "deduplicate",
            "filter", "add_column"} <= transformations


def test_discovery_payloads_are_json_serializable():
    catalog = component_catalog()
    text = json.dumps(catalog)
    assert len(text) > 2000


def test_component_catalog_shape():
    catalog = component_catalog()
    assert set(catalog) == {"sources", "destinations", "transformations"}
    assert catalog["sources"] and catalog["destinations"] \
        and catalog["transformations"]


def test_describe_component_all_kinds():
    source = describe_component("source", "mongodb")
    assert source["connector_type"] == "source"
    assert source["display_name"] == "MongoDB"
    destination = describe_component("destination", "duckdb")
    assert destination["connector_type"] == "destination"
    transformation = describe_component("transformation", "rename")
    assert transformation["category"] == "columns"


def test_describe_component_unknown_kind_and_identifier():
    with pytest.raises(UnknownComponentError):
        describe_component("widget", "csv")
    with pytest.raises(UnknownComponentError):
        describe_component("source", "oracle")
    with pytest.raises(UnknownComponentError):
        describe_component("transformation", "pivot_v9")


def test_component_config_schema_matches_the_metadata():
    schema = component_config_schema("source", "mongodb")
    keys = {field["key"] for field in schema}
    assert {"uri", "database", "collection", "filter", "projection",
            "string_columns"} <= keys
    sensitive = {field["key"] for field in schema if field["sensitive"]}
    assert sensitive == {"uri"}
    params = component_config_schema("transformation", "add_column")
    assert {param["name"] for param in params} == {"name", "value"}


def test_validate_component_config_accepts_valid_connector_config(tmp_path):
    csv_file = tmp_path / "data.csv"
    csv_file.write_text("id,nom\n1,Dupont\n", encoding="utf-8")
    assert validate_component_config(
        "source", "csv",
        {"name": "s", "type": "csv", "path": str(csv_file)}) == []
    assert validate_component_config(
        "destination", "parquet",
        {"type": "parquet", "path": str(tmp_path / "out.parquet")}) == []


def test_validate_component_config_reports_connector_errors():
    errors = validate_component_config("source", "csv", {"separator": ";"})
    assert any("path" in message for message in errors)   # required option
    errors = validate_component_config("source", "csv",
                                       {"path": "x.csv", "bogus": 1})
    assert any("bogus" in message for message in errors)  # unknown option
    errors = validate_component_config("destination", "postgres",
                                       {"dsn": "${X}", "table": "t"})
    # postgres validates further (e.g. mode / key rules) but no crash:
    assert isinstance(errors, list)


def test_validate_component_config_reports_transformation_errors():
    errors = validate_component_config("transformation", "lower", {})
    assert errors                                  # 'columns' is required
    assert validate_component_config(
        "transformation", "lower", {"columns": ["a"]}) == []


def test_etl_facade_exposes_the_discovery_apis():
    # The compatibility facade keeps ONE import place working.
    assert etl.available_sources() == available_sources()
    assert etl.component_catalog() == component_catalog()
    assert etl.validate_component_config(
        "transformation", "trim", {"columns": ["a"]}) == []


def test_registry_module_has_no_streamlit_import():
    import core.discovery as discovery_module
    source = Path(discovery_module.__file__).read_text(encoding="utf-8")
    assert "streamlit" not in source
    assert "import ai" not in source
