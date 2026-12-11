"""Connector registries (Phase 3.1, extended in Phases 3.2 / 3.3).

The registries are the ONE place where connector types are mapped to their
implementations:

    SOURCE_CONNECTORS       = {"mysql", "csv", "json", "excel", "parquet",
                               "postgres", "sqlite", "mongodb"}
    DESTINATION_CONNECTORS  = {"postgres", "sqlite", "duckdb", "parquet"}

Adding a connector later means: implement it, register it here (or in its own
module with ``@register_source`` / ``@register_destination``), define its
configuration validation and add tests. The ETL engine, the profiler, the
CLI and the Streamlit pages discover connectors through the registries - no
conditional block anywhere needs to learn the new type.

Note: "postgres" and "sqlite" appear in BOTH roles. ``PostgresSourceConnector``
reads from PostgreSQL (a source), ``PostgresDestinationConnector`` loads into
PostgreSQL (the destination); the SQLite pair works the same way. The two
roles are separate connectors with separate configurations; the registries
keep them apart.

This is a deliberately simple internal registry: plain dictionaries of
connector classes, populated at import time. No plugin discovery, no dynamic
code loading.
"""

from __future__ import annotations

from typing import Type

from connectors.base import (ConfigError, DestinationConnector,
                             SourceConnector)
from connectors.metadata import (ConfigField, ConnectorMetadata,
                                 validate_connector_registration)
from connectors.sources.csv_source import CsvSourceConnector
from connectors.destinations.duckdb_target import DuckDbDestinationConnector
from connectors.sources.excel_source import ExcelSourceConnector
from connectors.sources.json_source import JsonSourceConnector
from connectors.sources.mysql_source import MySQLSourceConnector
from connectors.sources.mongodb_source import MongoDBSourceConnector
from connectors.sources.parquet_source import ParquetSourceConnector
from connectors.destinations.parquet_target import ParquetDestinationConnector
from connectors.sources.postgres_source import PostgresSourceConnector
from connectors.destinations.postgres_target import PostgresDestinationConnector
from connectors.sources.sqlite_source import SqliteSourceConnector
from connectors.destinations.sqlite_target import SqliteDestinationConnector

#: Registered source connector classes, keyed by their ``type_name``
#: (the value of ``type:`` in the YAML ``pipeline.sources`` entries).
SOURCE_CONNECTORS: dict[str, Type[SourceConnector]] = {}

#: Registered destination connector classes, keyed by their ``type_name``
#: (the value of ``type:`` in the YAML ``pipeline.target`` entry).
DESTINATION_CONNECTORS: dict[str, Type[DestinationConnector]] = {}


def register_source(connector_class: Type[SourceConnector]
                    ) -> Type[SourceConnector]:
    """Register a source connector class under its ``type_name``.

    Usable as a decorator. Registering two different classes for the same
    type is a programming error and raises immediately.
    """
    name = connector_class.type_name
    if not name:
        raise ValueError(
            f"{connector_class.__name__} has no type_name - set it before "
            f"registering the connector.")
    existing = SOURCE_CONNECTORS.get(name)
    if existing is not None and existing is not connector_class:
        raise ValueError(
            f"A different source connector is already registered for type "
            f"'{name}': {existing.__name__}.")
    SOURCE_CONNECTORS[name] = connector_class
    return connector_class


def register_destination(connector_class: Type[DestinationConnector]
                         ) -> Type[DestinationConnector]:
    """Register a destination connector class under its ``type_name``."""
    name = connector_class.type_name
    if not name:
        raise ValueError(
            f"{connector_class.__name__} has no type_name - set it before "
            f"registering the connector.")
    existing = DESTINATION_CONNECTORS.get(name)
    if existing is not None and existing is not connector_class:
        raise ValueError(
            f"A different destination connector is already registered for "
            f"type '{name}': {existing.__name__}.")
    DESTINATION_CONNECTORS[name] = connector_class
    return connector_class


def get_source_connector(type_name: str) -> SourceConnector:
    """Resolve one configured source type to its connector instance.

    Raises a :class:`ConfigError` listing the registered types when the type
    is unknown - this is how an unsupported connector type in the YAML
    produces a clear error before anything runs. Connectors are stateless,
    so a fresh instance per lookup is cheap and keeps them free of shared
    mutable state.
    """
    connector_class = SOURCE_CONNECTORS.get(str(type_name))
    if connector_class is None:
        raise ConfigError(
            f"Unknown source type {type_name!r}. Registered source types: "
            f"{', '.join(source_type_names())}.")
    return connector_class()


def get_destination_connector(type_name: str) -> DestinationConnector:
    """Resolve one configured destination type to its connector instance."""
    connector_class = DESTINATION_CONNECTORS.get(str(type_name))
    if connector_class is None:
        raise ConfigError(
            f"Unknown destination type {type_name!r}. Registered "
            f"destination types: {', '.join(destination_type_names())}.")
    return connector_class()


def source_type_names() -> tuple[str, ...]:
    """All registered source type names, sorted alphabetically."""
    return tuple(sorted(SOURCE_CONNECTORS))


def destination_type_names() -> tuple[str, ...]:
    """All registered destination type names, sorted alphabetically."""
    return tuple(sorted(DESTINATION_CONNECTORS))


# --------------------------------------------------------------------------- #
# Phase 3: metadata and discovery APIs (additive - the functions above keep
# their exact behaviour; the engine and the interface keep using them).
#
# These APIs answer "WHAT is registered and HOW is it configured" without
# inspecting implementation modules: every call returns structured metadata
# built from the connector's own declarations. The future generic interface
# consumes them to build configuration forms - no connector-specific UI code.
# --------------------------------------------------------------------------- #

_ROLES = ("source", "destination")


def _connector_class(type_name: str, role: str):
    """Resolve one registered connector CLASS by role, with clear errors."""
    if role not in _ROLES:
        raise ValueError(
            f"Unknown connector role {role!r} - use 'source' or "
            f"'destination'.")
    registry = SOURCE_CONNECTORS if role == "source" else DESTINATION_CONNECTORS
    connector_class = registry.get(str(type_name))
    if connector_class is None:
        if role == "source":
            raise ConfigError(
                f"Unknown source type {type_name!r}. Registered source "
                f"types: {', '.join(source_type_names())}.")
        raise ConfigError(
            f"Unknown destination type {type_name!r}. Registered "
            f"destination types: {', '.join(destination_type_names())}.")
    return connector_class


def is_registered_source(type_name: str) -> bool:
    """True when ``type_name`` is a registered SOURCE identifier."""
    return str(type_name) in SOURCE_CONNECTORS


def is_registered_destination(type_name: str) -> bool:
    """True when ``type_name`` is a registered DESTINATION identifier."""
    return str(type_name) in DESTINATION_CONNECTORS


def get_connector(type_name: str, role: str):
    """One connector INSTANCE by stable identifier and role.

    ``role`` is ``"source"`` or ``"destination"`` (a connector type such as
    ``sqlite`` exists in BOTH roles as separate connectors). Unknown
    identifiers raise a :class:`ConfigError` listing the registered types;
    an unknown role raises a ``ValueError``.
    """
    return _connector_class(type_name, role)()


def get_source_metadata(type_name: str) -> ConnectorMetadata:
    """Structured metadata of one registered SOURCE connector.

    Raises a :class:`ConfigError` for an unknown identifier.
    """
    return _connector_class(type_name, "source")().metadata()


def get_destination_metadata(type_name: str) -> ConnectorMetadata:
    """Structured metadata of one registered DESTINATION connector."""
    return _connector_class(type_name, "destination")().metadata()


def list_source_metadata() -> tuple[ConnectorMetadata, ...]:
    """Metadata of EVERY registered source, in stable sorted order."""
    return tuple(get_source_metadata(name) for name in source_type_names())


def list_destination_metadata() -> tuple[ConnectorMetadata, ...]:
    """Metadata of EVERY registered destination, in stable sorted order."""
    return tuple(get_destination_metadata(name)
                 for name in destination_type_names())


def get_source_config_schema(type_name: str) -> tuple[ConfigField, ...]:
    """The configuration field descriptors of one SOURCE connector."""
    return _connector_class(type_name, "source")().config_schema()


def get_destination_config_schema(type_name: str) -> tuple[ConfigField, ...]:
    """The configuration field descriptors of one DESTINATION connector."""
    return _connector_class(type_name, "destination")().config_schema()


def get_source_capabilities(type_name: str) -> frozenset[str]:
    """The capabilities one SOURCE connector really implements."""
    return _connector_class(type_name, "source")().capabilities()


def get_destination_capabilities(type_name: str) -> frozenset[str]:
    """The capabilities one DESTINATION connector really implements."""
    return _connector_class(type_name, "destination")().capabilities()


def validate_registrations() -> list[str]:
    """Registration-validity report over ALL registered connectors.

    Returns human-readable problems (empty list = every registration is
    complete: identity, display strings, version and configuration-form
    declarations are consistent). Used by the architecture tests and handy
    as a first check when adding a connector.
    """
    problems: list[str] = []
    for name, connector_class in SOURCE_CONNECTORS.items():
        problems.extend(validate_connector_registration(connector_class))
    for name, connector_class in DESTINATION_CONNECTORS.items():
        problems.extend(validate_connector_registration(connector_class))
    return problems


# ---- The connectors that ship with SmartETL -------------------------------- #
# Registration order is also the display order of the visual flow strip and
# of the Data Sources page (MySQL and CSV first - the order the interface
# always showed - then the Phase 3.2 file formats and databases).
register_source(MySQLSourceConnector)
register_source(CsvSourceConnector)
# Phase 3.2: additional source connectors (JSON, Excel, Parquet, PostgreSQL,
# SQLite and MongoDB). Each one implements the same SourceConnector contract
# and is covered by its own contract tests.
register_source(JsonSourceConnector)
register_source(ExcelSourceConnector)
register_source(ParquetSourceConnector)
register_source(PostgresSourceConnector)
register_source(SqliteSourceConnector)
# MongoDB source uses PyMongo and has a document-collection explorer.
register_source(MongoDBSourceConnector)
# Phase 3.1: the original PostgreSQL destination.
register_destination(PostgresDestinationConnector)
# Phase 3.3: additional destination connectors (SQLite, DuckDB, Parquet).
# Each one implements the same DestinationConnector contract, declares its
# own supported loading modes and is covered by its own tests.
register_destination(SqliteDestinationConnector)
register_destination(DuckDbDestinationConnector)
register_destination(ParquetDestinationConnector)
