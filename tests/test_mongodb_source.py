"""MongoDB source connector tests without a live MongoDB service.

The connector is exercised through the same public methods the ETL engine,
profiling layer, CLI, and Data Sources explorer use. PyMongo clients are faked
at the connector boundary so the suite does not require a MongoDB server or
consume network resources.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etl  # noqa: E402
from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        ConfigError, ExtractError, get_source_connector,
                        source_type_names)  # noqa: E402
from connectors import mongodb_source as mongo_module  # noqa: E402


class FakeCursor:
    def __init__(self, documents):
        self.documents = list(documents)
        self.requested_batch_size = None
        self.requested_limit = None

    def batch_size(self, size):
        self.requested_batch_size = size
        return self

    def limit(self, count):
        self.requested_limit = count
        self.documents = self.documents[:count]
        return self

    def __iter__(self):
        return iter(self.documents)


class FakeCollection:
    def __init__(self, documents):
        self.documents = list(documents)
        self.last_filter = None
        self.last_projection = None
        self.last_cursor = None
        self.count_filter = None

    def find(self, query_filter=None, projection=None):
        self.last_filter = query_filter
        self.last_projection = projection
        self.last_cursor = FakeCursor(self.documents)
        return self.last_cursor

    def count_documents(self, query_filter):
        self.count_filter = query_filter
        return len(self.documents)


class FakeDatabase:
    def __init__(self, collections):
        self.collections = collections

    def __getitem__(self, name):
        return self.collections[name]

    def list_collection_names(self):
        return sorted(self.collections)


class FakeAdmin:
    def __init__(self, error=None):
        self.error = error
        self.commands = []

    def command(self, name):
        self.commands.append(name)
        if self.error:
            raise self.error
        return {"ok": 1}


class FakeClient:
    def __init__(self, collections, ping_error=None):
        self.database = FakeDatabase(collections)
        self.admin = FakeAdmin(ping_error)
        self.closed = False

    def __getitem__(self, _database_name):
        return self.database

    def close(self):
        self.closed = True


def source_config(**overrides):
    source = {
        "name": "mongo_events",
        "type": "mongodb",
        "uri": "mongodb://reader:secret@example.test:27017/analytics",
        "database": "analytics",
        "collection": "events",
        "filter": {"active": True},
        "projection": {"_id": 0, "email": 1},
    }
    source.update(overrides)
    return source


def fake_factory(monkeypatch, documents=None, collections=None, ping_error=None):
    documents = list(documents or [])
    if collections is None:
        collections = {"events": documents}
    clients = []

    def create(_uri):
        client = FakeClient({name: FakeCollection(items)
                             for name, items in collections.items()},
                            ping_error=ping_error)
        clients.append(client)
        return client

    monkeypatch.setattr(mongo_module, "_new_client", create)
    return clients


def test_mongodb_source_is_registered_as_source_only():
    connector = get_source_connector("mongodb")
    assert connector.type_name == "mongodb"
    assert connector.display_name == "MongoDB"
    assert connector.explorer_kind == "mongodb"
    assert connector.supports_batching is True
    assert connector.supports_incremental is False
    assert "mongodb" in source_type_names()
    assert "mongodb" in SOURCE_CONNECTORS
    assert "mongodb" not in DESTINATION_CONNECTORS
    assert {field["kind"] for field in connector.form_fields()} >= {
        "env_var", "text", "json"}


def test_valid_mongodb_source_configuration_is_accepted():
    connector = get_source_connector("mongodb")
    assert connector.validate_config(source_config()) == []
    srv = source_config(uri="mongodb+srv://reader:secret@example.test/analytics")
    assert connector.validate_config(srv) == []


@pytest.mark.parametrize("overrides, expected", [
    ({"uri": "https://example.test"}, "mongodb://"),
    ({"database": "analytics.prod"}, "database"),
    ({"database": "bad/name"}, "database"),
    ({"collection": "system.users"}, "system collections"),
    ({"collection": "events$archive"}, "collection"),
    ({"filter": ["not", "a", "mapping"]}, "filter"),
    ({"filter": {"nested": {"$where": "this.active"}},
      "projection": None}, "$where"),
    ({"filter": {"$expr": {"$function": {"body": "x", "args": [],
                                             "lang": "js"}}},
      "projection": None}, "$function"),
    ({"projection": ["email"]}, "projection"),
    ({"projection": {"email": 2}}, "projection values"),
    ({"projection": {"email": 1.0}}, "projection values"),
    ({"incremental": {"enabled": True, "watermark_column": "updated_at"}},
     "incremental watermark"),
])
def test_mongodb_validation_rejects_unsafe_or_unsupported_config(overrides,
                                                                  expected):
    connector = get_source_connector("mongodb")
    assert any(expected.lower() in error.lower()
               for error in connector.validate_config(source_config(**overrides)))


def test_mongodb_config_requires_all_mandatory_values():
    connector = get_source_connector("mongodb")
    for missing in ("uri", "database", "collection"):
        config = source_config()
        config.pop(missing)
        assert any(missing in error for error in connector.validate_config(config))
    for empty in ("", "   "):
        config = source_config(database=empty)
        assert any("database" in error for error in connector.validate_config(config))


def test_mongodb_normalization_expands_uri_and_does_not_mutate_source():
    connector = get_source_connector("mongodb")
    raw = source_config(uri="${MONGODB_URI}")
    calls = []

    def expand(value, context):
        calls.append((value, context))
        return "mongodb://reader:secret@example.test:27017/analytics"

    normalized = connector.normalize_config(raw, expand=expand)
    assert normalized["uri"].startswith("mongodb://reader:")
    assert normalized["filter"] == {"active": True}
    assert normalized["projection"] == {"_id": 0, "email": 1}
    assert raw["uri"] == "${MONGODB_URI}"
    assert calls and calls[0][0] == "${MONGODB_URI}"


def test_mongodb_normalization_defaults_empty_filter_and_projection():
    connector = get_source_connector("mongodb")
    normalized = connector.normalize_config(
        source_config(filter=None, projection=None))
    assert normalized["filter"] == {}
    assert normalized["projection"] is None


def test_mongodb_extract_flattens_nested_documents_and_converts_object_id(
        monkeypatch):
    object_id = type("ObjectId", (), {
        "__module__": "bson.objectid",
        "__str__": lambda self: "65f012345678901234567890",
    })()
    docs = [
        {"_id": object_id, "name": "Ada", "profile": {"city": "Saida"}},
        {"_id": object_id, "name": "Lin", "profile": {"city": "Oran"}},
    ]
    clients = fake_factory(monkeypatch, docs)
    connector = get_source_connector("mongodb")
    result = connector.extract(source_config())

    assert isinstance(result.frame, pd.DataFrame)
    assert list(result.frame["profile.city"]) == ["Saida", "Oran"]
    assert result.frame.loc[0, "_id"] == "65f012345678901234567890"
    assert result.record_count == 2
    assert result.source_name == "mongo_events"
    assert result.source_type == "mongodb"
    assert result.metadata == {"database": "analytics", "collection": "events"}
    assert clients[0].admin.commands == ["ping"]
    assert clients[0].closed is True


def test_mongodb_extract_passes_configured_filter_and_projection(monkeypatch):
    docs = [{"email": "a@example.test"}]
    fake_factory(monkeypatch, docs)
    connector = get_source_connector("mongodb")
    connector.extract(source_config())
    # The query/projection are passed to find(), not interpolated into a URI.
    # Fake factories are isolated per connection, so inspect via explicit client.
    client = FakeClient({"events": FakeCollection(docs)})
    monkeypatch.setattr(mongo_module, "_new_client", lambda _uri: client)
    connector.extract(source_config())
    collection = client.database.collections["events"]
    assert collection.last_filter == {"active": True}
    assert collection.last_projection == {"_id": 0, "email": 1}


def test_mongodb_batches_are_bounded_and_do_not_emit_spurious_empty_batch(
        monkeypatch):
    docs = [{"n": value} for value in range(4)]
    clients = fake_factory(monkeypatch, docs)
    connector = get_source_connector("mongodb")
    batches = list(connector.iter_batches(source_config(), batch_size=2))
    assert [len(batch) for batch in batches] == [2, 2]
    assert [value for batch in batches for value in batch["n"].tolist()] == [0, 1, 2, 3]
    assert clients[0].closed is True


def test_mongodb_batches_yield_one_empty_frame_for_an_empty_collection(
        monkeypatch):
    fake_factory(monkeypatch, [])
    batches = list(get_source_connector("mongodb").iter_batches(
        source_config(), batch_size=10))
    assert len(batches) == 1
    assert batches[0].empty


def test_mongodb_batches_reject_invalid_size_and_watermark():
    connector = get_source_connector("mongodb")
    with pytest.raises(ExtractError, match="positive integer"):
        list(connector.iter_batches(source_config(), batch_size=0))
    with pytest.raises(ExtractError, match="watermark extraction is not implemented"):
        list(connector.iter_batches(source_config(), batch_size=10,
                                    watermark=123))


def test_mongodb_preview_is_limited_and_does_not_apply_filter_to_other_collection(
        monkeypatch):
    docs = [{"n": value} for value in range(8)]
    collections = {"events": docs, "audit": docs}
    clients = fake_factory(monkeypatch, collections=collections)
    connector = get_source_connector("mongodb")
    preview = connector.preview_collection(source_config(), "events", limit=3)
    assert len(preview) == 3
    assert clients[0].database.collections["events"].last_cursor.requested_limit == 3

    # A different collection selected in the read-only explorer must not
    # inherit the configured ETL collection's filter/projection.
    other = FakeClient({"events": FakeCollection(docs),
                        "audit": FakeCollection(docs)})
    monkeypatch.setattr(mongo_module, "_new_client", lambda _uri: other)
    connector.preview_collection(source_config(), "audit", limit=2)
    audit = other.database.collections["audit"]
    assert audit.last_filter == {}
    assert audit.last_projection is None


def test_mongodb_metadata_lists_collections_and_describes_sampled_fields(
        monkeypatch):
    docs = [{"email": "ada@example.test", "profile": {"city": "Saida"}},
            {"email": "lin@example.test", "profile": {"city": "Oran"}}]
    clients = fake_factory(monkeypatch, collections={"events": docs,
                                                      "system.views": []})
    metadata = get_source_connector("mongodb").get_metadata(source_config())
    assert metadata.available is True
    assert metadata.record_count == 2
    assert metadata.columns == ["email", "profile.city"]
    assert metadata.extra["collections"] == ["events"]
    assert clients[0].closed is True


def test_mongodb_metadata_reports_missing_configured_collection(monkeypatch):
    fake_factory(monkeypatch, collections={"other": [{"id": 1}]})
    metadata = get_source_connector("mongodb").get_metadata(source_config())
    assert metadata.available is False
    assert metadata.extra["collections"] == ["other"]
    assert "was not found" in metadata.error


def test_mongodb_connection_errors_never_expose_uri_credentials(monkeypatch):
    uri = "mongodb://reader:secret@example.test:27017/analytics"
    fake_factory(monkeypatch, ping_error=RuntimeError(f"cannot connect to {uri}"))
    result = get_source_connector("mongodb").test_connection(
        source_config(uri=uri))
    assert result["available"] is False
    assert "secret" not in result["error"]
    assert uri not in result["error"]


def test_mongodb_display_and_cli_details_never_include_literal_uri():
    connector = get_source_connector("mongodb")
    literal = source_config()
    display = connector.describe_for_display(literal)
    assert display["uri_variable"] is None
    assert display["uri_configured"] is True
    assert "reader" not in repr(display)
    lines = connector.cli_lines(literal, lambda value: "must not be called")
    assert "[URI hidden]" in lines[0]
    assert "secret" not in "\n".join(lines)
    env_display = connector.describe_for_display(
        source_config(uri="${MONGODB_URI}"))
    assert env_display["uri_variable"] == "MONGODB_URI"
    assert env_display["uri_configured"] is True


def test_mongodb_explorer_marks_only_the_configured_collection_as_etl_source():
    connector = get_source_connector("mongodb")
    assert connector.explorer_etl_tables(source_config()) == ["events"]


def test_mongodb_config_is_accepted_by_the_generic_etl_validator(tmp_path):
    config = {
        "pipeline": {
            "name": "mongo_source_demo",
            "sources": [source_config(uri="mongodb://localhost:27017")],
            "transforms": [],
            "target": {"type": "parquet", "path": str(tmp_path / "out.parquet")},
        }
    }
    normalized = etl.validate_config(config, tmp_path / "config.yaml")
    mongo_source = normalized["pipeline"]["sources"][0]
    assert mongo_source["type"] == "mongodb"
    assert mongo_source["uri"] == "mongodb://localhost:27017"


def test_generic_etl_validator_rejects_mongodb_incremental_config(tmp_path):
    config = {
        "pipeline": {
            "name": "mongo_source_demo",
            "sources": [source_config(
                uri="mongodb://localhost:27017",
                incremental={"enabled": True, "watermark_column": "updated_at"})],
            "transforms": [],
            "target": {"type": "parquet", "path": str(tmp_path / "out.parquet")},
        }
    }
    with pytest.raises(ConfigError, match="incremental"):
        etl.validate_config(config, tmp_path / "config.yaml")
