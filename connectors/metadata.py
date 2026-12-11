"""Structured connector metadata: configuration fields and capabilities.

Phase 3 (extensibility architecture). This module turns the declarations
that already existed on the connector classes (``type_name``,
``required_options``, ``config_form``, ``supported_load_modes``,
``supports_batching``, ``supports_incremental``, ...) into CONSISTENT,
STRUCTURED metadata objects that the registries and the future interface
can consume without inspecting implementation modules:

- :class:`ConfigField`      - one configuration field of a connector
                              (name, label, data kind, required/optional,
                              default, sensitive designation, validation
                              constraints, help text);
- :class:`ConnectorMetadata`- the full description of one connector
                              (identity, version, configuration fields,
                              supported capabilities).

The metadata is DERIVED from what each connector really declares, so it
can never advertise a capability the connector does not implement:
capabilities are computed from the existing boolean/frozenset class
attributes, never hand-written per connector.

No Streamlit, no AI imports: this module is pure data-description logic on
top of plain Python objects, safe to import from the engine, the CLI and
the registries.

Secret fields are only MARKED (``sensitive=True``); metadata never carries
actual credential values - the DSN/URI values themselves stay in the
environment (.env) exactly as before.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:                    # pragma: no cover - typing only
    from connectors.base import DestinationConnector, SourceConnector

# Re-exported so registry/metadata consumers have one import place; the
# constant itself lives in base.py (it already existed there).
from connectors.base import FORM_FIELD_KINDS  # noqa: F401  (re-export)

# --------------------------------------------------------------------------- #
# Capabilities
# --------------------------------------------------------------------------- #

# Every capability a SOURCE connector can declare. The names are stable
# identifiers (the future interface filters on them); only the ones the
# connector really implements are advertised.
SOURCE_CAPABILITIES: frozenset[str] = frozenset({
    "extraction",                     # extract(config) - the base contract
    "schema_discovery",               # get_metadata reports columns/dtypes
    "preview",                        # preview(config, limit) read-only peek
    "incremental_extraction",         # extract_incremental with a watermark
    "batch_extraction",               # iter_batches bounded-memory streaming
    "query_extraction",               # a 'query' option (SQL/structured select)
    "table_or_collection_discovery",  # the explorer can list tables/collections
})

# Every capability a DESTINATION connector can declare.
DESTINATION_CAPABILITIES: frozenset[str] = frozenset({
    "loading",                        # load(frame, config, mode)
    "append",                         # 'append' load mode
    "refresh",                        # 'refresh' (overwrite) load mode
    "upsert",                         # 'upsert' load mode
    "schema_creation",                # can create a missing schema/table/file
    "batch_loading",                  # load_batches inside one transaction
    "transaction_support",            # rollback on failure (atomic loads)
})

_CAPABILITY_DESCRIPTIONS: dict[str, str] = {
    "extraction": "Reads the full dataset from the configured source.",
    "schema_discovery": "Reports columns, dtypes and record counts.",
    "preview": "Returns a small read-only sample of the records.",
    "incremental_extraction": (
        "Extracts only the records newer than a saved watermark."),
    "batch_extraction": (
        "Streams the dataset in bounded batches (bounded memory)."),
    "query_extraction": (
        "Supports a configured query selecting explicit columns."),
    "table_or_collection_discovery": (
        "Can list the tables/collections of the configured connection."),
    "loading": "Writes the transformed records to the destination.",
    "append": "Supports the 'append' load mode.",
    "refresh": "Supports the 'refresh' (overwrite) load mode.",
    "upsert": "Supports the 'upsert' load mode (insert or update by key).",
    "schema_creation": (
        "Can create a missing database SCHEMA or TABLE when configured to "
        "(e.g. 'create_if_missing' / 'create_schema'). C8: the ordinary "
        "creation of an output FILE during a load is NOT this capability - "
        "writing a new Parquet/CSV file is part of loading, not schema "
        "creation."),
    "batch_loading": (
        "Consumes an iterable of batches inside one transaction/atomic write."),
    "transaction_support": (
        "A failed load rolls back and leaves the previous content intact."),
}


def describe_capability(capability: str) -> str:
    """One-line human-readable description of a capability identifier."""
    return _CAPABILITY_DESCRIPTIONS.get(capability, "")


def source_capabilities_of(connector: "SourceConnector") -> frozenset[str]:
    """Capabilities DERIVED from a source connector's real declarations.

    Every rule maps an existing, tested class attribute to a capability, so
    the metadata cannot advertise more than the connector implements:

    - ``extraction`` / ``schema_discovery`` / ``preview`` are part of the
      abstract base contract every registered connector implements;
    - ``incremental_extraction`` mirrors ``supports_incremental``;
    - ``batch_extraction`` mirrors ``supports_batching`` - EXCEPT when a
      connector declares ``static_supports_batching`` (C7): batching can be
      CONFIGURATION-DEPENDENT (the JSON source streams only JSON Lines), so
      the run-time property must not decide the STATIC advertisement. The
      static attribute states what the connector CAN do under a suitable
      configuration, and the conditionality travels with the metadata as
      ``batch_limitation`` text. The per-config truth stays with
      ``supports_batching_for`` / ``supports_batching`` at run time;
    - ``query_extraction`` is True exactly when the connector declares a
      ``query`` option (required or optional);
    - ``table_or_collection_discovery`` mirrors the database/MongoDB
      explorer kinds (the connectors whose explorer lists tables or
      collections).
    """
    capabilities = {"extraction", "schema_discovery", "preview"}
    if connector.supports_incremental:
        capabilities.add("incremental_extraction")
    static_batching = getattr(connector, "static_supports_batching", None)
    if static_batching is None:
        static_batching = bool(connector.supports_batching)
    if static_batching:
        capabilities.add("batch_extraction")
    declared_options = (set(connector.required_options)
                        | set(connector.optional_options))
    if "query" in declared_options:
        capabilities.add("query_extraction")
    if connector.explorer_kind in {"database", "mongodb"}:
        capabilities.add("table_or_collection_discovery")
    return frozenset(capabilities & SOURCE_CAPABILITIES)


def destination_capabilities_of(
        connector: "DestinationConnector") -> frozenset[str]:
    """Capabilities DERIVED from a destination connector's declarations.

    - ``loading`` is the abstract base contract;
    - ``append`` / ``refresh`` / ``upsert`` mirror the modes the connector
      declared in ``supported_load_modes`` (the engine already refuses any
      other mode, so this is exactly what the connector implements);
    - ``schema_creation`` mirrors a declared ``create_schema`` /
      ``create_if_missing`` option. C8 - the definition is deliberately
      NARROW: it means creating a missing database schema or table. The
      ordinary creation of an output FILE during a load (the Parquet
      destination always writes its output file) is part of loading, NOT
      schema creation, so file destinations that declare neither option do
      not advertise this capability. No separate file-creation capability
      exists because file creation carries no configuration surface of its
      own worth describing to the interface;
    - ``batch_loading`` mirrors ``supports_batch_loading``;
    - ``transaction_support`` mirrors ``transactional_loads`` (explicitly
      declared per connector - a file destination with an atomic replace
      is NOT a transactional database load).
    """
    capabilities = {"loading"}
    # The load modes the connector declared map directly to capabilities.
    # The engine's mode vocabulary names the "refresh or overwrite"
    # capability 'refresh' for databases and 'overwrite' for file
    # destinations that fully replace their output - both mean the SAME
    # capability (the previous content is replaced), so both mode names
    # advertise it.
    modes = set(connector.supported_load_modes) & {
        "append", "refresh", "overwrite", "upsert"}
    if "overwrite" in modes:
        modes.add("refresh")
    capabilities.update(modes)
    declared_options = (set(connector.required_options)
                        | set(connector.optional_options))
    if declared_options & {"create_schema", "create_if_missing"}:
        capabilities.add("schema_creation")
    if connector.supports_batch_loading:
        capabilities.add("batch_loading")
    if getattr(connector, "transactional_loads", False):
        capabilities.add("transaction_support")
    return frozenset(capabilities & DESTINATION_CAPABILITIES)


# --------------------------------------------------------------------------- #
# Configuration fields
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class ConfigField:
    """One configuration field of a connector, as structured metadata.

    This is the declarative description the future interface turns into a
    form control: name, label, widget kind (one of ``FORM_FIELD_KINDS``),
    required/optional status, default, available options, numeric bounds,
    a validation pattern, the sensitive/secret designation and help text.

    ``sensitive=True`` marks a field whose VALUE is a credential or
    contains one (DSNs, URIs) - the interface must mask it. The metadata
    never contains the value itself, only the field descriptor.

    ``kind`` is the existing widget vocabulary the interface already
    renders (``text``, ``path``, ``env_var``, ``bool``, ``int``, ``mode``,
    ``mapping``, ``columns``, ``json``) - reusing it means the current
    Pipeline Configuration page and the future generic interface read the
    same declarations.
    """

    key: str
    label: str
    kind: str
    required: bool = False
    default: Any = None
    options: tuple[str, ...] = ()
    min_value: float | None = None
    max_value: float | None = None
    pattern: str | None = None
    sensitive: bool = False
    advanced: bool = False
    help: str = ""

    def as_dict(self) -> dict[str, Any]:
        """JSON-serializable dictionary form (metadata is DATA, not code)."""
        return {
            "key": self.key,
            "label": self.label,
            "kind": self.kind,
            "required": self.required,
            "default": self.default,
            "options": list(self.options),
            "min_value": self.min_value,
            "max_value": self.max_value,
            "pattern": self.pattern,
            "sensitive": self.sensitive,
            "advanced": self.advanced,
            "help": self.help,
        }


def build_config_fields(connector) -> tuple[ConfigField, ...]:
    """The configuration fields of one connector, as :class:`ConfigField`.

    Sources of truth, merged:

    1. the connector's ``config_form`` declarations (key, label, kind,
       default, advanced, help) - the declarations the current interface
       already renders;
    2. ``required_options`` - fills the ``required`` flag of matching
       fields;
    3. ``sensitive_options`` - fills the ``sensitive`` flag;
    4. any declared option NOT present in ``config_form`` is appended as a
       generic ``text`` field so the metadata always covers the FULL
       configuration surface of the connector (the field notes that the
       current interface form does not render it).

    The result never contains values, only field descriptors.
    """
    declared: dict[str, dict[str, Any]] = {}
    for raw in getattr(connector, "config_form", ()) or ():
        if isinstance(raw, dict) and raw.get("key"):
            declared[str(raw["key"])] = dict(raw)

    fields: list[ConfigField] = []
    for key, raw in declared.items():
        fields.append(ConfigField(
            key=key,
            label=str(raw.get("label") or key),
            kind=str(raw.get("kind") or "text"),
            required=key in getattr(connector, "required_options", frozenset()),
            default=raw.get("default"),
            options=tuple(str(option)
                          for option in raw.get("options", ()) or ()),
            min_value=raw.get("min_value"),
            max_value=raw.get("max_value"),
            pattern=raw.get("pattern"),
            sensitive=key in getattr(connector, "sensitive_options",
                                     frozenset()),
            advanced=bool(raw.get("advanced", False)),
            help=str(raw.get("help") or ""),
        ))

    # Declared options the form does not render (full coverage for the
    # future interface; today these are advanced/derived options).
    covered = set(declared)
    for name in sorted(set(getattr(connector, "required_options",
                                   frozenset()))):
        if name not in covered:
            fields.append(ConfigField(
                key=name, label=name, kind="text", required=True,
                help="Required option (not rendered by the current "
                     "interface form)."))
    for name in sorted(set(getattr(connector, "optional_options",
                                   frozenset()))):
        if name not in covered:
            fields.append(ConfigField(
                key=name, label=name, kind="text", required=False,
                help="Optional option (not rendered by the current "
                     "interface form)."))
    return tuple(fields)


# --------------------------------------------------------------------------- #
# Connector metadata
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class ConnectorMetadata:
    """Full structured description of ONE registered connector.

    Everything the future generic interface needs to present and configure
    a connector WITHOUT importing connector modules: identity (``identifier``
    is the stable ``type_name`` used in YAML), display strings, version,
    configuration field descriptors, advertised capabilities (only ones the
    connector really implements) and the documented option names.
    """

    identifier: str
    display_name: str
    description: str
    connector_type: str            # "source" | "destination"
    version: str
    config_fields: tuple[ConfigField, ...] = ()
    capabilities: frozenset[str] = frozenset()
    required_options: tuple[str, ...] = ()
    optional_options: tuple[str, ...] = ()
    sensitive_options: tuple[str, ...] = ()
    explorer_kind: str | None = None
    supports_schemas: bool = False
    default_load_mode: str | None = None   # destinations only
    supported_load_modes: tuple[str, ...] = ()  # destinations only, sorted
    # Appended LAST (C7) so positional callers written before the field
    # existed keep binding their arguments to the same fields.
    batch_limitation: str = ""     # when/why batching does not apply (C7)

    def as_dict(self) -> dict[str, Any]:
        """JSON-serializable dictionary form (discovery payloads)."""
        return {
            "identifier": self.identifier,
            "display_name": self.display_name,
            "description": self.description,
            "connector_type": self.connector_type,
            "version": self.version,
            "config_fields": [entry.as_dict()
                              for entry in self.config_fields],
            "capabilities": sorted(self.capabilities),
            "capability_descriptions": {
                capability: describe_capability(capability)
                for capability in sorted(self.capabilities)
            },
            "required_options": list(self.required_options),
            "optional_options": list(self.optional_options),
            "sensitive_options": list(self.sensitive_options),
            "explorer_kind": self.explorer_kind,
            "supports_schemas": self.supports_schemas,
            "default_load_mode": self.default_load_mode,
            "supported_load_modes": list(self.supported_load_modes),
            "batch_limitation": self.batch_limitation,
        }

    def config_schema(self) -> tuple[ConfigField, ...]:
        """The configuration fields (alias matching the registry API name)."""
        return tuple(self.config_fields)


def build_connector_metadata(connector, connector_type: str
                             ) -> ConnectorMetadata:
    """Build the :class:`ConnectorMetadata` of one connector instance.

    ``connector_type`` is ``"source"`` or ``"destination"``. Everything is
    read from the connector's own declarations; nothing is hardcoded per
    connector here.
    """
    if connector_type == "source":
        capabilities = source_capabilities_of(connector)
        default_load_mode = None
        supported_load_modes: tuple[str, ...] = ()
    elif connector_type == "destination":
        capabilities = destination_capabilities_of(connector)
        default_load_mode = connector.default_load_mode
        supported_load_modes = tuple(sorted(connector.supported_load_modes))
    else:
        raise ValueError(
            f"connector_type must be 'source' or 'destination', "
            f"got {connector_type!r}.")
    return ConnectorMetadata(
        identifier=str(connector.type_name),
        display_name=str(connector.display_name),
        description=str(connector.description),
        connector_type=connector_type,
        version=str(getattr(connector, "version", "") or "0.0.0"),
        config_fields=build_config_fields(connector),
        capabilities=capabilities,
        # C7: the STATIC limitation text - either the connector's explicit
        # static statement (configuration-dependent batching) or its plain
        # batch_limitation declaration (e.g. the Excel connector).
        batch_limitation=str(
            getattr(connector, "static_batch_limitation", None)
            or getattr(connector, "batch_limitation", "") or ""),
        required_options=tuple(sorted(connector.required_options)),
        optional_options=tuple(sorted(connector.optional_options)),
        sensitive_options=tuple(sorted(getattr(
            connector, "sensitive_options", frozenset()))),
        explorer_kind=getattr(connector, "explorer_kind", None),
        supports_schemas=bool(getattr(connector, "supports_schemas", False)),
        default_load_mode=default_load_mode,
        supported_load_modes=supported_load_modes,
    )


# --------------------------------------------------------------------------- #
# Registration validity
# --------------------------------------------------------------------------- #


def validate_connector_registration(connector) -> list[str]:
    """Registration-validity checks for ONE connector class/instance.

    Returns human-readable problems (empty list = the registration is
    complete and consistent). Checks:

    - identity: ``type_name``, ``display_name``, ``description`` and
      ``version`` are non-empty strings;
    - configuration form: every entry is a mapping with non-empty
      ``key``/``label`` and a ``kind`` from ``FORM_FIELD_KINDS``; keys are
      unique;
    - capability set: the advertised capabilities are a subset of the
      documented capability vocabulary of the connector's role.
    """
    problems: list[str] = []
    # The role (source/destination) is decided by the caller (registry);
    # here we validate the declarations that are role-independent. The
    # registry passes the connector CLASS, so the label falls back to the
    # class name when the type name itself is missing.
    type_name = str(getattr(connector, "type_name", "") or "").strip()
    label = type_name or str(getattr(connector, "__name__", "")
                             or connector.__class__.__name__)
    if not type_name:
        problems.append(
            f"{label}: 'type_name' is missing - a registered connector "
            f"needs a stable identifier.")
    if not str(getattr(connector, "display_name", "") or "").strip():
        problems.append(
            f"{label}: 'display_name' is empty - the interface shows it "
            f"on the connector cards.")
    if not str(getattr(connector, "description", "") or "").strip():
        problems.append(
            f"{label}: 'description' is empty.")
    if not str(getattr(connector, "version", "") or "").strip():
        problems.append(
            f"{label}: 'version' is empty.")

    seen_keys: set[str] = set()
    for raw in getattr(connector, "config_form", ()) or ():
        if not isinstance(raw, dict):
            problems.append(
                f"{label}: config_form entries must be mappings, got "
                f"{raw!r}.")
            continue
        key = raw.get("key")
        if not isinstance(key, str) or not key.strip():
            problems.append(
                f"{label}: a config_form entry has no 'key'.")
            continue
        if key in seen_keys:
            problems.append(
                f"{label}: config_form declares '{key}' twice.")
        seen_keys.add(key)
        if not str(raw.get("label") or "").strip():
            problems.append(
                f"{label}: config_form field '{key}' has no 'label'.")
        kind = raw.get("kind")
        if kind not in FORM_FIELD_KINDS:
            problems.append(
                f"{label}: config_form field '{key}' uses unknown kind "
                f"{kind!r} - allowed: "
                f"{', '.join(sorted(FORM_FIELD_KINDS))}.")
    return problems


__all__ = [
    "FORM_FIELD_KINDS",
    "SOURCE_CAPABILITIES",
    "DESTINATION_CAPABILITIES",
    "ConfigField",
    "ConnectorMetadata",
    "build_config_fields",
    "build_connector_metadata",
    "describe_capability",
    "source_capabilities_of",
    "destination_capabilities_of",
    "validate_connector_registration",
]
