"""SmartETL connector architecture (Phase 3.1, extended in Phase 3.2).

One small package with two connector families and the registries that tie
them together:

- ``connectors.base``            - the SourceConnector / DestinationConnector
  contracts, the consistent result structures (SourceMetadata,
  ExtractionResult, LoadResult) and the shared error hierarchy.
- ``connectors.registry``        - SOURCE_CONNECTORS / DESTINATION_CONNECTORS
  and the resolver functions the engine, the CLI and the interface use.
- ``connectors.sources``         - the SOURCE connectors, one module per type:
  csv_source, json_source, excel_source, parquet_source, mysql_source,
  postgres_source, sqlite_source, mongodb_source.
- ``connectors.destinations``    - the DESTINATION connectors, one module per
  type: postgres_target, sqlite_target, duckdb_target, parquet_target.
- ``connectors.database``        - generic read-only SQLAlchemy helpers shared
  by the database connectors (plus the Data Sources explorer mixin).
- ``connectors.upsert``          - shared upsert helpers (key normalization).

Phase 2 architecture refactor: the connector implementations moved into the
``sources/`` and ``destinations/`` subpackages. The historical
``connectors.<name>_source`` / ``connectors.<name>_target`` import paths
still work through thin compatibility shims at the package root.

Nothing here imports ``etl``: the engine depends on the connectors, never
the other way round, so there is no import cycle.
"""

from __future__ import annotations

from connectors.base import (ConfigError, DestinationConnector, ETLError,
                             ExtractError, ExtractionResult, LoadError,
                             LoadResult, SourceConnector, SourceMetadata,
                             TransformError)
from connectors.registry import (DESTINATION_CONNECTORS,
                                 SOURCE_CONNECTORS,
                                 destination_type_names,
                                 get_destination_connector,
                                 get_source_connector, register_destination,
                                 register_source, source_type_names)

# Phase 3 (extensibility): structured metadata + discovery APIs, re-exported
# so callers have ONE import place. Additive only - everything above keeps
# its meaning.
from connectors.metadata import (DESTINATION_CAPABILITIES, ConfigField,
                                 ConnectorMetadata, SOURCE_CAPABILITIES)
from connectors.registry import (get_connector, get_destination_capabilities,
                                 get_destination_config_schema,
                                 get_destination_metadata,
                                 get_source_capabilities,
                                 get_source_config_schema,
                                 get_source_metadata,
                                 is_registered_destination,
                                 is_registered_source,
                                 list_destination_metadata,
                                 list_source_metadata, validate_registrations)

__all__ = [
    # Contracts
    "SourceConnector", "DestinationConnector",
    # Result structures
    "SourceMetadata", "ExtractionResult", "LoadResult",
    # Errors (re-exported here and by etl.py, same names as before Phase 3.1)
    "ETLError", "ConfigError", "ExtractError", "TransformError", "LoadError",
    # Registries
    "SOURCE_CONNECTORS", "DESTINATION_CONNECTORS",
    "get_source_connector", "get_destination_connector",
    "register_source", "register_destination",
    "source_type_names", "destination_type_names",
    # Phase 3: metadata + discovery
    "ConfigField", "ConnectorMetadata",
    "SOURCE_CAPABILITIES", "DESTINATION_CAPABILITIES",
    "get_connector", "is_registered_source", "is_registered_destination",
    "get_source_metadata", "get_destination_metadata",
    "list_source_metadata", "list_destination_metadata",
    "get_source_config_schema", "get_destination_config_schema",
    "get_source_capabilities", "get_destination_capabilities",
    "validate_registrations",
]
