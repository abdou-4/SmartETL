# SmartETL — Phase 3: Extensibility Architecture

Phase 3 turns the existing internal registries into a consistent
**extensibility architecture**: connectors and transformations can be
discovered, described, validated and used through structured metadata,
without touching the central ETL engine and without writing
connector-specific interface code. It prepares the codebase for Phase 4,
where a new generic pipeline-building interface will generate its
configuration forms from these registries.

This document records: what was audited and reused, the new contracts,
the registry API design, the configuration versioning strategy and the
known limitations.

---

## 1. Audit of the existing mechanisms (what Phase 3 reused)

Phase 3 was built ON TOP of the working Phase 2 / 2.1 mechanisms - nothing
was replaced:

| Mechanism | Where it lives | What Phase 3 did |
| --- | --- | --- |
| Connector registration | `connectors/registry.py` (`SOURCE_CONNECTORS`, `DESTINATION_CONNECTORS`, `register_source` / `register_destination`, duplicate detection via `ValueError`) | Reused unchanged; ADDED query/metadata APIs (see §3) |
| Connector contract | `connectors/base.py` (`SourceConnector`, `DestinationConnector`: `validate_config`, `normalize_config`, `extract`, `load`, `test_connection`, `get_metadata`, `preview`, batch/incremental declarations) | Reused; ADDED `version`, `sensitive_options`, `transactional_loads` declarations and the `metadata()` / `config_schema()` / `capabilities()` accessors |
| Engine discovery | `core/engine/settings.py` derives `SUPPORTED_SOURCE_TYPES` / `SUPPORTED_TARGET_TYPES` / `SUPPORTED_LOAD_MODES` from the registries; `core/engine/validation.py` resolves every configured source/target through the registries | Unchanged - no engine code needed a modification for extensibility |
| Configuration validation | `core/engine/validation.py` (`validate_config` - the ONE authoritative validator, used by CLI and interface) | Unchanged, plus the optional top-level `version` key check (§5) |
| Connector configuration forms | The existing declarative `config_form` tuples (`key`, `label`, `kind`, `help`, `default`, `advanced`) rendered by `ui/services/forms.py` | Reused as the source of truth for the new `ConfigField` metadata |
| Transformation registration | `transformations/registry.py` (`TRANSFORMS` name -> (function, allowed options, validator), `@register_transform(...)`, `apply_transforms`) | Reused unchanged; ADDED the parallel description layer `TRANSFORM_METADATA` |
| Transformation parameter validation | Per-transform validators (`_check_columns_option`, `_check_filter_params`, ...) run by `apply_transforms`, `validate_config` and the AI layer | Reused unchanged |
| Tests covering registration/configuration | `tests/test_connectors.py`, `tests/test_transforms.py`, `tests/test_multi_flow_config.py`, ... | All preserved (full suite green) |

Key audit findings:

- Registration, discovery and validation were already registry-driven and
  engine-independent; the engine has NO connector conditionals.
- What was missing was a UNIFORM metadata surface: identity/version,
  structured configuration fields with required/sensitive designations,
  capability descriptions and transformation parameter descriptors - the
  information a generic form builder needs - plus configuration format
  versioning. Phase 3 adds exactly that.

---

## 2. Formal connector contracts

### 2.1 New declarations on every connector (`connectors/base.py`)

| Declaration | Meaning |
| --- | --- |
| `version: str = "1.0.0"` | The connector's own semantic version (exposed in metadata) |
| `sensitive_options: frozenset[str]` | Options whose VALUE is/contains a credential (DSNs, URIs). Marked so interfaces mask them. Values themselves stay in `.env` - metadata never carries them |
| `transactional_loads: bool = False` (destinations) | A failed load rolls back and leaves previous content intact (database destinations). An atomically-replaced file destination declares `False` |

Shipped values: `dsn` sensitive on MySQL/PostgreSQL connectors, `uri`
sensitive on MongoDB; `transactional_loads = True` on PostgreSQL, SQLite
and DuckDB destinations (Parquet stays `False` - atomic replace, not a
database transaction).

### 2.2 Structured metadata (`connectors/metadata.py`)

- **`ConfigField`** - one configuration field: `key`, `label`, `kind`
  (the existing widget vocabulary: `text`, `path`, `env_var`, `bool`,
  `int`, `mode`, `mapping`, `columns`, `json`), `required`, `default`,
  `options`, `min_value`, `max_value`, `pattern`, `sensitive`,
  `advanced`, `help`. Built from the connector's `config_form` plus its
  `required_options` / `sensitive_options`; any declared option without a
  form entry is still included (full configuration coverage).
- **`ConnectorMetadata`** - one connector: stable `identifier`,
  `display_name`, `description`, `connector_type` (`source` /
  `destination`), `version`, `config_fields`, `capabilities`,
  required/optional/sensitive option names, explorer kind, default and
  supported load modes. `as_dict()` is JSON-serializable.
- **Capabilities** - a fixed vocabulary derived from what the connector
  REALLY declares (never hand-written per connector):
  - sources: `extraction`, `schema_discovery`, `preview`,
    `incremental_extraction`, `batch_extraction`, `query_extraction`,
    `table_or_collection_discovery`;
  - destinations: `loading`, `append`, `refresh`, `upsert`,
    `schema_creation`, `batch_loading`, `transaction_support`.

  Rules: incremental/batch/query/explorer capabilities mirror the
  existing boolean and option declarations; the destination modes mirror
  `supported_load_modes` (the file mode `overwrite` maps to the
  `refresh` capability - both mean "the previous content is replaced").
  Only implemented-and-tested capabilities are advertised.

  Precise definitions (Phase 3 review):

  - `schema_creation` means creating a missing DATABASE schema or table
    (`create_schema` / `create_if_missing` options). The ordinary
    creation of an output FILE during a load (e.g. the Parquet
    destination always writes its output file) is part of loading, NOT
    schema creation, and file destinations do not advertise it.
  - `batch_extraction` for a connector whose batching is
    configuration-dependent (the JSON source streams only JSON Lines) is
    advertised from the connector's explicit static declaration
    (`static_supports_batching`), never from the stateful run-time
    property; the condition travels with the metadata as the
    `batch_limitation` text of `ConnectorMetadata`.

---

## 3. Registry API design (`connectors/registry.py`)

All existing APIs keep their exact behaviour; the following were added
(additive only):

```python
# Existence checks
is_registered_source(type_name) / is_registered_destination(type_name)

# Resolution (role-aware; sqlite/postgres exist in BOTH roles)
get_connector(type_name, role)            # instance; ConfigError if unknown

# Metadata (ConnectorMetadata objects, JSON-serializable via as_dict())
get_source_metadata(type_name) / get_destination_metadata(type_name)
list_source_metadata() / list_destination_metadata()   # sorted, stable

# Configuration schemas (tuple[ConfigField, ...])
get_source_config_schema(type_name) / get_destination_config_schema(type_name)

# Capabilities (frozenset of capability identifiers)
get_source_capabilities(type_name) / get_destination_capabilities(type_name)

# Registration validity (human-readable problems; [] = all complete)
validate_registrations()
```

Guarantees: stable identifiers (the YAML `type:` values), explicit
duplicate-registration errors (existing `ValueError`), predictable
listing order (sorted), clear `ConfigError`s for unknown identifiers, no
circular imports, no Streamlit, no AI dependency. Adding a built-in
connector = implement the contract, register it once - no engine change,
no new interface form code.

---

## 4. Transformation metadata (`transformations/`)

`register_transform` gained an OPTIONAL `metadata=` keyword; the
execution side (`TRANSFORMS`, `apply_transforms`, validators, YAML
semantics) is untouched:

```python
@register_transform("columns", validate=_check_columns_option,
                   metadata=_SELECT_COLUMNS_METADATA)
def select_columns(frame, columns=None): ...
```

- `TransformParam` - one parameter: `name`, `label`, `type`
  (`string`, `string_list`, `mapping`, `value`, `bool`, `int`, `float`),
  `required`, `default`, `options`, `constraint` (the validation rule),
  `description`.
- `TransformMetadata` - one transformation: `name`, `display_name`,
  `description`, `category` (`columns` / `rows` / `text`, plus the
  neutral `unknown` of synthesized entries),
  `parameters`, `deterministic`, `modifies_data`, `creates_columns`,
  `batch_safe` (DERIVED by the registry from the authoritative
  `BATCH_SAFE_TRANSFORMS` set - a descriptor cannot claim batch safety
  the batch executor does not implement),
  `input_requirements`, `output_type` - describing what the
  implementation actually does. The behaviour flags are `bool | None`:
  `None` means unknown.
- Every registered transformation is discoverable: one registered
  WITHOUT explicit metadata gets a synthesized entry (docstring + allowed
  options) with NEUTRAL values - category `unknown`, behaviour flags
  `None` - so nothing can be invisible to the discovery APIs and no
  behaviour is asserted that was never declared.
- `TRANSFORM_METADATA` is the description half of the ONE registry - not
  a second registry. New APIs: `get_transform_metadata(name)`
  (`TransformError` for unknown names, listing the available ones) and
  `list_transform_metadata()` (name-sorted).

Preserved: all 7 built-in transformations, the positional
`@register_transform("option", ...)` style, the `TRANSFORMS` public API
shape `(function, allowed_options, validator)`, `apply_transforms()`
behaviour, and every existing YAML transformation configuration.

---

## 5. Configuration schema and versioning (`core/configuration/schema.py`)

Strategy (documented decision):

- Versions are `MAJOR.MINOR` strings. The current format version is
  **`1.0`**. A configuration **without** a `version` key is the legacy
  format - and legacy currently equals the current version, so every
  existing configuration (project `config.yaml`, Multi-Flow files, the
  University DW example) loads and validates unchanged. No field is
  added to any existing YAML file.
- A configuration MAY carry a top-level `version:` key. `validate_config`
  checks it READ-ONLY: malformed (`"v1"`, `1`, `"1..0"`) or unknown
  (`"9.9"` - written for a newer SmartETL) versions are explicit
  configuration errors; `"1.0"` is valid. An EXPLICIT `version: null` is
  malformed too (the key was supplied, it carries no version) - only the
  ABSENT key means legacy. Loading/validation NEVER rewrites a user file.
- Migrations are explicit: registered per step with
  `register_migration(from, to, fn)`; `migrate_document(document,
  target)` walks the registered chain and returns a NEW document (the
  input is never mutated; steps receive copies). No path -> a
  `ConfigError` naming the missing step. A broken step (non-mapping
  result) aborts the migration with a clear error. Saving a migrated
  document is the CALLER's explicit decision through the existing
  backup + atomic-write path (`config_service.save_config`) - never a
  side effect of loading.

---

## 6. Unified component discovery (`core/discovery.py`)

One dependency-light layer (imports only the registries - never `etl`,
never `ai`, never the interface) that application services - and in
Phase 4 the new generic interface - call:

```python
available_sources() -> list[dict]        # every registered source
available_destinations() -> list[dict]   # every registered destination
available_transformations() -> list[dict]
describe_component(kind, identifier) -> dict        # full metadata
component_config_schema(kind, identifier) -> list[dict]  # form fields
validate_component_config(kind, identifier, config) -> list[str]
component_catalog() -> {"sources": ..., "destinations": ...,
                        "transformations": ...}      # one bulk payload
```

Everything returns structured, JSON-serializable metadata; unknown kinds
or identifiers raise `UnknownComponentError` (a `LookupError`) with a
message listing the registered components. Component lists live in the
registries - never in `app.py` or page modules. The facade `etl.py`
re-exports all of these for the historical single-import pattern.

**How Phase 4 forms will consume the metadata:** pick a component from
`component_catalog()`; render its form from
`component_config_schema(kind, id)` (`kind` selects the widget,
`sensitive` masks the input, `required`/`default`/`options`/`min`/`max`
drive validation, `help` becomes field help); validate the draft with
`validate_component_config` BEFORE saving through the existing
configuration service. No component-specific UI code anywhere.

---

## 7. Testing and compatibility

- 100 new offline tests (`tests/test_connector_metadata.py`,
  `tests/test_transform_metadata.py`, `tests/test_component_discovery.py`,
  `tests/test_config_versioning.py`, `tests/test_phase3_architecture.py`):
  registration/discovery/metadata/capabilities/sensitive fields, duplicate
  and invalid registration, transformation parameter metadata and
  validators, legacy/University DW/Multi-Flow compatibility, version
  detection, migration mechanics and failure handling, YAML comment
  preservation, and static layering checks (core packages never import
  Streamlit or `ui`; registries never depend on interface modules; fresh
  interpreter import succeeds - no circular imports).
- Full suite: **1410 passed, 34 skipped** (the 34 skips are the
  `SMARTETL_TEST_POSTGRES_DSN`-gated live PostgreSQL integration tests -
  no live database was touched). Baseline before Phase 3 was 1310 passed,
  34 skipped: no existing test was removed or weakened.
- CLI, University DW 16-flow validation and Streamlit startup verified
  (see the Phase 3 report).

## 8. Known limitations

- Capabilities describe the connector contracts as declared; per-source
  runtime variations (e.g. JSON batching only for JSON Lines input) are
  still answered by the existing per-config `supports_batching_for` /
  connector validation - the static capability set is the metadata-level
  view, not a per-instance runtime probe. For the JSON source the static
  `batch_extraction` advertisement comes from the connector's explicit
  `static_supports_batching` declaration and the condition is documented
  in the metadata's `batch_limitation` text.
- The current Streamlit interface still uses its existing forms (driven
  by the same `config_form` declarations); it does not yet consume
  `ConfigField`/`TransformMetadata` directly - that switch is exactly the
  Phase 4 work. Project selection / arbitrary config loading in the UI
  remains out of scope (Phase 4).
- No migrations are registered yet (legacy == current version); the
  mechanism is tested with explicit test migrations.
- Version metadata defaults to `1.0.0` for connectors that do not
  override `version`.
