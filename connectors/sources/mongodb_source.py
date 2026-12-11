"""MongoDB source connector (read-only, PyMongo).

The connector reads one configured MongoDB collection into pandas DataFrames.
It supports ordinary extraction, bounded cursor batches, metadata inspection and
small read-only previews. The connector never writes to MongoDB.

Configuration example::

    - name: mongo_events
      type: mongodb
      uri: "${MONGODB_URI}"
      database: analytics
      collection: events
      filter: {active: true}       # optional MongoDB find filter
      projection: {email: 1}       # optional MongoDB projection

The URI belongs in the project .env file, not in config.yaml. ``mongodb+srv``
URIs require the ``dnspython`` dependency shipped with the project.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from decimal import Decimal
from typing import Any

import pandas as pd

from connectors.base import (ConfigError, ExtractionResult, ExtractError,
                             SourceConnector, SourceMetadata,
                             apply_string_columns, validate_string_columns)
from connectors.database import sanitize_connection_error

log = logging.getLogger("smartetl")

_ENV_REFERENCE = re.compile(r"^\$\{([A-Za-z_][A-Za-z0-9_]*)\}$")
_FORBIDDEN_QUERY_OPERATORS = frozenset({"$where", "$function", "$accumulator"})
_CONNECT_TIMEOUT_MS = 5_000
_SAMPLE_DOCUMENTS = 100


def _safe_error(exc: BaseException, uri: str | None = None) -> str:
    """Return a bounded driver error without echoing the configured URI."""
    message = str(exc)
    if uri:
        message = message.replace(uri, "[configured MongoDB URI]")
    return sanitize_connection_error(message or exc.__class__.__name__)


def _new_client(uri: str):
    """Create a short-timeout PyMongo client (imported lazily for clear errors)."""
    try:
        from pymongo import MongoClient
    except ImportError as exc:  # pragma: no cover - exercised without optional env
        raise ExtractError(
            "MongoDB sources require PyMongo. Run 'uv sync' to install the "
            "project dependencies."
        ) from exc
    try:
        return MongoClient(
            uri,
            serverSelectionTimeoutMS=_CONNECT_TIMEOUT_MS,
            connectTimeoutMS=_CONNECT_TIMEOUT_MS,
            appname="SmartETL",
        )
    except Exception as exc:
        raise ExtractError(
            f"Could not initialize the MongoDB client: {_safe_error(exc, uri)}"
        ) from exc


@contextmanager
def _connected_client(uri: str):
    """Open a client, verify connectivity, and always close its sockets."""
    client = _new_client(uri)
    try:
        client.admin.command("ping")
        yield client
    except ExtractError:
        raise
    except Exception as exc:
        raise ExtractError(
            f"MongoDB operation failed: {_safe_error(exc, uri)}"
        ) from exc
    finally:
        try:
            client.close()
        except Exception:
            # A close failure must not hide the actual extraction result/error.
            log.warning("MongoDB client cleanup reported an error")


def _contains_forbidden_operator(value: Any) -> str | None:
    """Reject query operators that execute JavaScript on the MongoDB server."""
    if isinstance(value, Mapping):
        for key, child in value.items():
            if str(key) in _FORBIDDEN_QUERY_OPERATORS:
                return str(key)
            found = _contains_forbidden_operator(child)
            if found:
                return found
    elif isinstance(value, (list, tuple)):
        for child in value:
            found = _contains_forbidden_operator(child)
            if found:
                return found
    return None


def _plain_bson_value(value: Any) -> Any:
    """Convert BSON-only scalar types to values pandas/loaders can handle."""
    cls = value.__class__
    module = getattr(cls, "__module__", "")
    name = cls.__name__
    if module.startswith("bson."):
        if name == "ObjectId":
            return str(value)
        if name == "Decimal128":
            try:
                return value.to_decimal()
            except Exception:
                return str(value)
        if name == "Binary":
            return bytes(value)
        if name in {"Timestamp", "Regex", "Code", "MinKey", "MaxKey"}:
            return str(value)
    if isinstance(value, Mapping):
        return {str(key): _plain_bson_value(child)
                for key, child in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain_bson_value(child) for child in value]
    return value


def documents_to_frame(documents: list[dict] | tuple[dict, ...],
                       string_columns: Any = None,
                       label: str = "?") -> pd.DataFrame:
    """Flatten nested MongoDB documents; convert ObjectId and BSON scalars.

    ``string_columns`` (Phase A) applies the configured explicit conversion
    to the FLATTENED column names (a configured 'address.city' refers to the
    flattened column, not the nested document). Native BSON strings such as
    "BD01" are already strings and stay untouched; nulls stay null. Nothing
    is inferred from field names.
    """
    if not documents:
        return pd.DataFrame()
    plain = [_plain_bson_value(document) for document in documents]
    frame = pd.json_normalize(plain, sep=".")
    return apply_string_columns(frame, string_columns, label=label,
                                location="the MongoDB collection")


def _configured_filter(source: dict, collection: str | None = None) -> dict:
    configured_collection = str(source.get("collection", ""))
    if collection is not None and str(collection) != configured_collection:
        return {}
    value = source.get("filter") or {}
    return dict(value) if isinstance(value, Mapping) else {}


def _configured_projection(source: dict, collection: str | None = None) -> dict | None:
    configured_collection = str(source.get("collection", ""))
    if collection is not None and str(collection) != configured_collection:
        return None
    value = source.get("projection")
    return dict(value) if isinstance(value, Mapping) and value else None


def _collection_handle(client, source: dict, collection: str | None = None):
    database = client[str(source["database"])]
    return database[str(collection or source["collection"])]


def _sample_type(values: pd.Series) -> str:
    types = sorted({type(value).__name__ for value in values
                    if value is not None and not _is_nan(value)})
    return " | ".join(types) if types else "unknown"


def _is_nan(value: Any) -> bool:
    return isinstance(value, float) and pd.isna(value)


class MongoDBSourceConnector(SourceConnector):
    """Read one MongoDB collection through a configured MongoDB URI."""

    type_name = "mongodb"
    display_name = "MongoDB"
    description = ("Read documents from a MongoDB database collection; "
                   "the connector is strictly read-only.")
    explorer_kind = "mongodb"
    explorer_title = "MongoDB database"
    required_options = frozenset({"uri", "database", "collection"})
    # 'string_columns' (Phase A): explicit business-key conversion on the
    # flattened document fields (native strings stay strings anyway).
    optional_options = frozenset({"filter", "projection", "string_columns"})
    # Phase 3: the URI value carries the MongoDB credentials - the
    # registry metadata marks the field as sensitive (masked input).
    sensitive_options = frozenset({"uri"})
    supports_batching = True
    supports_incremental = False
    incremental_limitation = (
        "MongoDB scalar watermark extraction is not implemented. Use a "
        "full or batch extraction; do not configure an incremental section.")
    config_form = (
        {"key": "uri", "label": "MongoDB URI environment variable",
         "kind": "env_var",
         "help": "Name of the environment variable holding mongodb:// or "
                 "mongodb+srv://. The URI stays in .env."},
        {"key": "database", "label": "Database", "kind": "text",
         "help": "MongoDB database name."},
        {"key": "collection", "label": "Collection", "kind": "text",
         "help": "Collection whose documents SmartETL reads."},
        {"key": "filter", "label": "Find filter (JSON object)",
         "kind": "json", "default": {}, "advanced": True,
         "help": "Optional MongoDB find filter, e.g. {\"active\": true}. "
                 "JavaScript query operators are rejected."},
        {"key": "projection", "label": "Projection (JSON object)",
         "kind": "json", "default": {}, "advanced": True,
         "help": "Optional fields to include/exclude, e.g. {\"email\": 1, "
                 "\"_id\": 0}."},
        {"key": "string_columns", "label": "String columns",
         "kind": "columns",
         "help": "Comma-separated FIELDS to keep as text (business "
                 "identifiers; dotted names address.city for nested "
                 "fields). Native strings like 'BD01' stay strings; nulls "
                 "stay null. No surrogate keys are generated."},
    )

    def validate_config(self, source: dict) -> list[str]:
        errors: list[str] = []
        label = str(source.get("name", "?"))
        uri = source.get("uri")
        if not isinstance(uri, str) or not uri.strip():
            errors.append(f"Source '{label}': 'uri' is required.")
        elif not _ENV_REFERENCE.fullmatch(uri.strip()) and not uri.strip().startswith(
                ("mongodb://", "mongodb+srv://")):
            errors.append(
                f"Source '{label}': 'uri' must be a mongodb:// or "
                "mongodb+srv:// URI, or an environment reference such as "
                "${MONGODB_URI}."
            )
        database = source.get("database")
        if not isinstance(database, str) or not database.strip():
            errors.append(f"Source '{label}': 'database' is required.")
        elif any(char in database for char in (
                "/", "\\", ".", '"', "$", "*", "<", ">", ":", "|", "?", "\x00")):
            errors.append(
                f"Source '{label}': 'database' contains a character "
                "MongoDB does not allow in database names."
            )
        collection = source.get("collection")
        if not isinstance(collection, str) or not collection.strip():
            errors.append(f"Source '{label}': 'collection' is required.")
        elif ("\x00" in collection or "$" in collection
              or collection.startswith("system.")):
            errors.append(
                f"Source '{label}': 'collection' must be a user collection "
                "name without '$' or NUL; system collections are not supported."
            )
        filter_doc = source.get("filter", {})
        if filter_doc is not None and not isinstance(filter_doc, Mapping):
            errors.append(f"Source '{label}': 'filter' must be a JSON/YAML object.")
        elif isinstance(filter_doc, Mapping):
            forbidden = _contains_forbidden_operator(filter_doc)
            if forbidden:
                errors.append(
                    f"Source '{label}': MongoDB filter operator {forbidden!r} "
                    "is not allowed because it can execute server-side JavaScript."
                )
        projection = source.get("projection")
        if projection is not None and not isinstance(projection, Mapping):
            errors.append(
                f"Source '{label}': 'projection' must be a JSON/YAML object."
            )
        elif isinstance(projection, Mapping):
            invalid = [key for key, value in projection.items()
                       if not isinstance(key, str)
                       or type(value) not in (int, bool)
                       or value not in (0, 1)]
            if invalid:
                errors.append(
                    f"Source '{label}': projection values must be integer 0/1 or booleans; "
                    f"invalid field(s): {', '.join(map(str, invalid))}."
                )
        if "incremental" in source:
            errors.append(
                f"Source '{label}': MongoDB does not currently support the "
                "pipeline incremental watermark option. Remove 'incremental'."
            )
        errors.extend(validate_string_columns(source))
        return errors

    def normalize_config(self, source, base_dir=None, expand=None):
        normalized = dict(source)
        raw_uri = str(source.get("uri", "")).strip()
        if expand is not None and raw_uri:
            normalized["uri"] = expand(raw_uri, f"MongoDB URI for source '{source.get('name', '?')}'")
        normalized["filter"] = dict(normalized.get("filter") or {})
        projection = normalized.get("projection")
        normalized["projection"] = dict(projection) if isinstance(projection, Mapping) else None
        return normalized

    def _uri(self, source: dict) -> str:
        uri = str(source.get("uri", "")).strip()
        if not uri.startswith(("mongodb://", "mongodb+srv://")):
            raise ConfigError(
                f"MongoDB URI for source '{source.get('name', '?')}' is not "
                "configured. Set the MONGODB_URI environment variable."
            )
        return uri

    def extract(self, source: dict) -> ExtractionResult:
        started = time.perf_counter()
        uri = self._uri(source)
        try:
            with _connected_client(uri) as client:
                collection = _collection_handle(client, source)
                cursor = collection.find(
                    _configured_filter(source),
                    _configured_projection(source),
                )
                frame = documents_to_frame(
                    list(cursor),
                    string_columns=source.get("string_columns"),
                    label=str(source.get("name", "?")))
        except ExtractError:
            raise
        except Exception as exc:
            raise ExtractError(
                f"Could not extract MongoDB collection '{source.get('collection', '?')}': "
                f"{_safe_error(exc, uri)}"
            ) from exc
        log.info("Extracted %d record(s) from MongoDB collection %s.%s",
                 len(frame), source.get("database"), source.get("collection"))
        return ExtractionResult(
            frame=frame,
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            duration_s=time.perf_counter() - started,
            metadata={"database": str(source.get("database", "")),
                      "collection": str(source.get("collection", ""))},
        )

    def iter_batches(self, source: dict, batch_size: int,
                     watermark=None) -> Iterator[pd.DataFrame]:
        if watermark is not None:
            raise ExtractError(self.incremental_limitation)
        if not isinstance(batch_size, int) or batch_size < 1:
            raise ExtractError("MongoDB batch size must be a positive integer.")
        uri = self._uri(source)
        try:
            with _connected_client(uri) as client:
                collection = _collection_handle(client, source)
                cursor = collection.find(
                    _configured_filter(source),
                    _configured_projection(source),
                ).batch_size(batch_size)
                batch: list[dict] = []
                emitted = 0
                for document in cursor:
                    batch.append(document)
                    if len(batch) >= batch_size:
                        yield documents_to_frame(
                            batch,
                            string_columns=source.get("string_columns"),
                            label=str(source.get("name", "?")))
                        emitted += 1
                        batch = []
                if batch:
                    yield documents_to_frame(
                        batch,
                        string_columns=source.get("string_columns"),
                        label=str(source.get("name", "?")))
                    emitted += 1
                if emitted == 0:
                    # Match other streaming connectors: an empty source still
                    # yields one empty batch so the engine sees an empty input.
                    yield pd.DataFrame()
        except ExtractError:
            raise
        except Exception as exc:
            raise ExtractError(
                f"Could not stream MongoDB collection '{source.get('collection', '?')}': "
                f"{_safe_error(exc, uri)}"
            ) from exc

    def get_metadata(self, source: dict) -> SourceMetadata:
        database = str(source.get("database", ""))
        collection_name = str(source.get("collection", ""))
        metadata = SourceMetadata(
            source_name=str(source.get("name", "")),
            source_type=self.type_name,
            available=False,
            extra={"database": database, "collection": collection_name,
                   "collections": []},
        )
        try:
            uri = self._uri(source)
            with _connected_client(uri) as client:
                database_handle = client[database]
                collections = sorted(
                    name for name in database_handle.list_collection_names()
                    if not str(name).startswith("system.")
                )
                metadata.extra["collections"] = collections
                if collection_name not in collections:
                    metadata.error = (
                        f"Collection '{collection_name}' was not found in "
                        f"database '{database}'."
                    )
                    return metadata
                description = self._describe_collection_with_client(
                    client, source, collection_name, sample_size=_SAMPLE_DOCUMENTS)
                if description.get("error"):
                    metadata.error = description["error"]
                    return metadata
                metadata.available = True
                metadata.columns = [entry["name"] for entry in description["columns"]]
                metadata.dtypes = [entry["type"] for entry in description["columns"]]
                metadata.record_count = description["record_count"]
                metadata.extra["column_details"] = description["columns"]
        except Exception as exc:
            metadata.error = _safe_error(exc, str(source.get("uri", "")))
        return metadata

    def test_connection(self, source: dict) -> dict:
        """Ping the configured MongoDB server; never reads collection data."""
        uri = ""
        try:
            uri = self._uri(source)
            with _connected_client(uri):
                pass
            return {"available": True, "error": None,
                    "detail": f"MongoDB server reachable; database '{source.get('database')}' selected."}
        except Exception as exc:
            return {"available": False, "error": _safe_error(exc, uri)}

    def preview(self, source: dict, limit: int = 10) -> pd.DataFrame:
        return self.preview_collection(source, str(source["collection"]), limit)

    def preview_collection(self, source: dict, collection: str,
                           limit: int = 10) -> pd.DataFrame:
        """Read at most ``limit`` records from one collection."""
        limit = max(0, min(int(limit), 10_000))
        if limit == 0:
            return pd.DataFrame()
        uri = self._uri(source)
        try:
            with _connected_client(uri) as client:
                cursor = _collection_handle(client, source, collection).find(
                    _configured_filter(source, collection),
                    _configured_projection(source, collection),
                ).limit(limit)
                # Same string-column rules as the real extraction: the
                # preview and the ETL never disagree about identifier types.
                return documents_to_frame(
                    list(cursor),
                    string_columns=source.get("string_columns"),
                    label=str(source.get("name", "?")))
        except Exception as exc:
            raise ExtractError(
                f"Could not preview MongoDB collection '{collection}': "
                f"{_safe_error(exc, uri)}"
            ) from exc

    def _describe_collection_with_client(self, client, source: dict,
                                         collection: str,
                                         sample_size: int = _SAMPLE_DOCUMENTS) -> dict:
        selected = _collection_handle(client, source, collection)
        query_filter = _configured_filter(source, collection)
        projection = _configured_projection(source, collection)
        count = selected.count_documents(query_filter)
        cursor = selected.find(query_filter, projection).limit(max(1, sample_size))
        sample = documents_to_frame(
            list(cursor),
            string_columns=source.get("string_columns"),
            label=str(source.get("name", "?")))
        columns = [{
            "name": str(name),
            "type": _sample_type(sample[name]),
            "nullable": bool(sample[name].isna().any()),
        } for name in sample.columns]
        return {"found": True, "error": None, "columns": columns,
                "record_count": int(count), "sample_size": len(sample)}

    def describe_collection(self, source: dict, collection: str) -> dict:
        """Infer a sample schema and filtered record count, never mutate data."""
        uri = self._uri(source)
        try:
            with _connected_client(uri) as client:
                database = client[str(source["database"])]
                if collection not in database.list_collection_names():
                    return {"found": False, "error": None, "columns": [],
                            "record_count": None}
                return self._describe_collection_with_client(
                    client, source, collection)
        except Exception as exc:
            return {"found": False,
                    "error": _safe_error(exc, uri),
                    "columns": [], "record_count": None}

    def describe_for_display(self, source: dict) -> dict:
        """Return non-secret source settings; never expose a literal URI."""
        uri = str(source.get("uri", ""))
        match = _ENV_REFERENCE.fullmatch(uri.strip())
        return {
            "uri_variable": match.group(1) if match else None,
            "uri_configured": bool(uri),
            "database": str(source.get("database", "")),
            "collection": str(source.get("collection", "")),
            "filter_configured": bool(source.get("filter")),
            "projection_configured": bool(source.get("projection")),
        }

    def explorer_resource(self, source, base_dir=None, expand=None):
        raw_uri = str(source.get("uri", ""))
        if not raw_uri:
            return None
        if expand is None:
            return raw_uri if raw_uri.startswith(("mongodb://", "mongodb+srv://")) else None
        try:
            expanded = expand(raw_uri, "MongoDB source URI")
        except Exception:
            return None
        return str(expanded) if str(expanded).startswith(
            ("mongodb://", "mongodb+srv://")) else None

    def explorer_etl_tables(self, source: dict) -> list[str]:
        return [str(source.get("collection"))] if source.get("collection") else []

    def cli_lines(self, source: dict, mask_dsn) -> list[str]:
        uri = str(source.get("uri", ""))
        match = _ENV_REFERENCE.fullmatch(uri.strip())
        reference = f"${{{match.group(1)}}}" if match else "[URI hidden]"
        return [
            f"  - {source.get('name')} (mongodb): {reference}",
            f"      database: {source.get('database')}",
            f"      collection: {source.get('collection')}",
        ]
