# Phase 2 - Architecture Refactor: mapping, removals, compatibility, tests

This document is the deliverable record of the Phase 2 refactoring. The
objective was NOT to change behaviour: it reorganizes the codebase into
modules with one clear responsibility each, so future work (connector /
transformation plugin contracts, the new interface) does not have to touch
oversized central files. Every existing capability, configuration format,
environment variable and import path is preserved.

## 1. What was refactored

### 1.1 `etl.py` (4,687 lines) -> `core/engine/` + `transformations/`

The single engine file was split by responsibility. There is still exactly
ONE engine; `etl.py` is now a thin facade that re-exports the public API and
forwards attribute assignments to the owning module.

| Old location (`etl.py`) | New location |
|---|---|
| engine settings, registry-derived frozensets (`SUPPORTED_*`, `DEFAULT_*`, `PREVIEW_ROWS`, `PROJECT_ROOT`, `LOG_*`) | `core/engine/settings.py` |
| progress callback plumbing (`ProgressCallback`, `_emit`) | `core/engine/events.py` |
| logging (`setup_logging`, `log`, log file) | `core/engine/logging_setup.py` |
| YAML loading + `${VAR}` expansion (`load_config`, `_expand_env`) | `core/engine/config_loading.py` |
| configuration validation (`validate_config` and every `_validate_*`, `_normalized_*`, flow/target/file-collision rule) | `core/engine/validation.py` (incl. `_select_flows`) |
| source extraction + incremental watermarks (`_extract_source`, `_incremental_sources`, `flow_state_key`, `_watermark_*`) | `core/engine/extraction.py` |
| pre-load quality gate (`QualityGateError`, `_run_quality_gate`, `_evaluate_quality`, ...) | `core/engine/quality_gate.py` |
| loading modes (`resolve_load_mode`, refresh/overwrite confirmations) | `core/engine/load_modes.py` |
| execution (`run`, `_run_flows`, `_run_full`, `_run_batch`, multi-destination, multi-flow) | `core/engine/execution.py` |
| read-only orchestration (`profile_pipeline`, `quality_check_pipeline`, `extract_for_dry_run`, `inspect_source`) | `core/engine/profiling_runner.py` |
| terminal rendering (`_print_*`, `_describe_config`, ...) | `core/engine/reporting.py` |
| CLI (`build_parser`, `main`) | `core/engine/cli.py` |
| transformations (built-ins, `register_transform`, `TRANSFORMS`, `apply_transforms`) | `transformations/registry.py` |

### 1.2 `config_service.py` (1,366 lines) -> `core/configuration/`

| Old location | New location |
|---|---|
| round-trip YAML I/O, `validate_yaml_text`/`validate_document`, `backup_config`, `atomic_write_text`, `save_config` | `core/configuration/document_io.py` |
| document helpers (`_pipeline_of`, `_as_commented_mapping`, `_harvest_trailing_comments`) | `core/configuration/common.py` |
| destination management (`get_target`, `set_target`, `get_targets`, `add/update/remove_target`, `set_target_column_mapping`) | `core/configuration/targets.py` |
| source management (`get_sources`, `add/update/remove_source`, `update_source_incremental`) | `core/configuration/sources.py` |
| Multi-Flow management (flow CRUD, flow sources/targets/transforms/execution, `rename_flow`, `duplicate_flow`) | `core/configuration/flows.py` |
| sections (`get/set_transforms`, quality checks, execution, AI section) | `core/configuration/sections.py` |

`config_service.py` is a thin facade; `ConfigError` is still re-exported.

### 1.3 `app.py` (8,069 lines) -> `ui/`

| Old location (`app.py`) | New location |
|---|---|
| theme constants + CSS + status helpers (`CHIP_LABELS`, `STATUS_*`, `CSS`, `_status_class`, `contains_emoji`) | `ui/theme.py` |
| session state (`STATE_KEY`, `new_state`, `get_state`, `apply_event`, Multi-Flow / quality / mapping / transformation states, `CONFIG_PATH`, `PROJECT_ROOT`) | `ui/state.py` |
| display/derivation helpers (`describe_config`, `describe_flow`, `describe_event`, `event_line`, `transform_display`, connector labels, `sanitize_error`, ...) | `ui/services/display.py` |
| connector forms (`form_initial_values`, `build_target_from_form`, `build_source_from_form`, credential masking, availability tests, `_save_configuration`) | `ui/services/forms.py` |
| execution wiring (`execute_pipeline`, `run_pipeline_live`, `run_flows_live`, progress computation) | `ui/services/execution.py` |
| read-only explorers (`render_database_explorer`, `render_file_explorer`, `render_mongodb_explorer`, caching) | `ui/services/explorers.py` |
| deterministic quality widgets (`render_quality_*`, `run_data_profiling`, DQ constants) | `ui/services/quality_widgets.py` |
| reusable widgets (`section_label`, `page_header`, `render_metrics`, `render_flow_strip`, `render_result_summary`, cards, `render_run_control`) | `ui/components/widgets.py` |
| Multi-Flow widgets (`render_multi_flow_*`) | `ui/components/multiflow.py` |
| pages (`render_overview_page`, `render_data_sources_page`, `render_data_quality_page`, `render_pipeline_config_page`, `render_ai_settings_page`, `render_ai_schema_mapping_page`, `render_ai_transformation_page`) | `ui/pages/overview.py`, `ui/pages/data_sources.py`, `ui/pages/quality.py`, `ui/pages/pipeline_config.py`, `ui/pages/ai_settings.py`, `ui/pages/ai_mapping.py`, `ui/pages/ai_transformation.py` |
| entry point (`build_pages`, `main`) | `ui/app.py` |

`app.py` is a thin facade (`streamlit run app.py` unchanged) that also keeps
the `.env` wiring order: `ensure_project_env()` / `load_project_env()` run
before `import etl`, exactly as before (asserted by
`tests/test_env_loading.py`).

Two genuine cross-module cycles inherited from the single-module design are
broken with function-level imports (a standard pattern):
`render_run_control -> run_pipeline_live` and
`render_multi_flow_run_control -> run_flows_live`. Behaviour is unchanged.

### 1.4 Small root modules -> `core/`

| Old location | New location |
|---|---|
| `smartetl_env.py` | `core/environment.py` (`PROJECT_ROOT` points at the repository root) |
| `recovery.py` | `core/recovery/retry.py` |
| `state_store.py` | `core/state/watermarks.py` |

All three keep compatibility facades at the old paths, including the
`monkeypatch.setattr(smartetl_env, "PROJECT_ROOT", ...)` forwarding used by
`tests/test_env_loading.py`.

### 1.5 `connectors/` reorganization

The connector implementations moved into two subpackages:

- `connectors/sources/`: `csv_source`, `json_source`, `excel_source`,
  `parquet_source`, `mysql_source`, `postgres_source`, `sqlite_source`,
  `mongodb_source`;
- `connectors/destinations/`: `postgres_target`, `sqlite_target`,
  `duckdb_target`, `parquet_target`.

`connectors/registry.py` imports the new locations. The historical
`connectors.<name>_source` / `connectors.<name>_target` paths remain as thin
shims that re-export every name AND forward attribute assignments, so the
tests that patch `connectors.postgres_source.inspect_database_schemas`
(style unchanged) keep working. `connectors/base.py`, `database.py`,
`upsert.py` and `sql_destination.py` stay where they are.

## 2. Removed files

| Removed | Why |
|---|---|
| `university_dw_viz.py` (1,522 lines) | Explicit Phase 2 requirement: the University DW must not be a permanent feature of SmartETL. It was a University-specific read-only dashboard (hardcoded KPIs, schemas and SQL) imported and wired by the main interface. |
| `tests/test_phase6_university_dw_viz.py` | Its dedicated page tests test only the removed module. |
| `import university_dw_viz` in the interface, the `University DW` navigation entry, the `render_university_dw_page` wrapper in `app.py` | No broken imports, no dead navigation entries. |
| University DW assertions in `tests/test_interface.py` and `tests/test_phase_d_multiflow_ui.py` | Updated to assert the interface has SEVEN generic pages and NO University-specific entry (test intent preserved). |

NOT removed (explicit requirement): `examples/university_dw/` - the complete
example (`university_dw.yaml` with its 16 flows, `sql/`, `source_setup/`,
`data/`, README). It validates cleanly through the generic engine
(`etl.py validate-config --config examples/university_dw/university_dw.yaml`
with the documented DSN environment variables set) and remains fully usable
through the GENERIC ENGINE AND CLI (`etl.py run --config ...`), like any
other configuration. Business-key preservation and Multi-Flow execution
compatibility are untouched.

Scope note (Phase 2.1 clarification): this compatibility is about the ETL
engine, the CLI and the configuration service. The Streamlit INTERFACE does
NOT yet support loading an arbitrary example-project configuration file:
the pages still open the fixed default `config.yaml` path
(`ui/state.py: CONFIG_PATH = PROJECT_ROOT / "config.yaml"`), which is why
tests patch `app.CONFIG_PATH` to exercise other files. Project selection
and configuration loading in the interface are part of the FUTURE interface
phase - do not read the sentences above as "the UI can open the University
DW configuration today".

## 3. Preserved features (all 19 requirement items)

1. All connectors (MySQL, PostgreSQL, SQLite, MongoDB, CSV, JSON, Excel,
   Parquet sources; PostgreSQL, SQLite, DuckDB, Parquet destinations).
2. Multiple source extraction.
3. Multiple destination loading (per-destination transactions).
4. Batch/chunk processing (per-flow batch settings, cross-batch dedup
   keystores).
5. Incremental extraction + watermark management (`core/state/watermarks.py`,
   same `state/watermarks.json` file format).
6. Upsert (business keys, string identifiers, leading zeros preserved).
7. Refresh + append modes with confirmation gates.
8. Business-key preservation behaviour (string identifiers and leading zeros).
9. Retry and recovery (`core/recovery/retry.py`, same defaults).
10. Multi-Flow configuration + sequential execution with per-flow results.
11. Data profiling (`profiling/` package, unchanged).
12. Deterministic data-quality rules (incl. the pre-load quality gate).
13. AI schema mapping (validated, human-approved).
14. AI transformation assistance (registry-grounded, dry-run preview).
15. AI quality assistance.
16. Provider integrations (Gemini, Groq, OpenRouter) - unchanged, optional.
17. CLI execution (`etl.py run | validate-config | profile | quality-check |
    inspect-source`) - same flags, same output, same exit codes.
18. Configuration management (round-trip YAML + comments, backups, atomic
    writes) - same YAML format.
19. Existing generic Streamlit functionality (same seven generic pages).

## 4. Compatibility measures

- **Import-path compatibility.** `etl.py`, `app.py`, `config_service.py`,
  `smartetl_env.py`, `recovery.py`, `state_store.py` and the twelve
  `connectors.*` module paths remain importable with the same names. Every
  public AND private top-level name of the old modules is re-exported.
- **Attribute-write forwarding.** The facades implement module-level
  `__setattr__` forwarding: assignments like `etl._extract_source = ...`,
  `etl.run = ...`, `app.CONFIG_PATH = ...`,
  `app._ai_service = ...`, `app.execute_pipeline = ...`,
  `smartetl_env.PROJECT_ROOT = ...` or
  `connectors.postgres_source.inspect_database_schemas = ...` are forwarded
  to the module that now owns the name. The historical test-patching pattern
  works unchanged.
- **Late-bound hot names inside the core.** Call sites that tests patch
  (`run`, `_extract_source`, `apply_transforms`, `setup_logging`,
  `profile_pipeline`, `quality_check_pipeline`, `inspect_source`,
  `ensure_project_env`, `load_project_env`) resolve through their owning
  module at call time, so CLI-level tests that patch `etl.run` /
  `etl._extract_source` and invoke `etl.main(...)` still intercept the real
  execution path.
- **`.env` wiring order preserved.** `app.py` still calls
  `ensure_project_env()` / `load_project_env()` before `import etl`
  (asserted by `test_app_loads_env_before_importing_etl`, which reads the
  facade's source); `etl.main()` and `ui/app.py` do the same.
- **Configuration format untouched.** Same YAML structure (legacy
  `pipeline.target` AND `pipeline.targets`/`flows`), same
  `${VAR}` expansion rules, same backups (`backups/`), same atomic saves,
  same state files (`state/watermarks.json`).
- **Environment variables untouched.** `MYSQL_DSN`, `POSTGRES_DSN`,
  `MONGODB_URI`, `GEMINI_API_KEY`, `GROQ_API_KEY`, `OPENROUTER_API_KEY`,
  `SMARTETL_TEST_POSTGRES_DSN`, ... - no renames, no new required variables.
- **AI stays optional and disabled by default** (`ai.enabled: false` in the
  shipped `config.yaml`; the AI package imports no SDK at module level).
- **CLI behaviour untouched** - same commands, flags, exit codes, printing.

## 5. Test results

Environment: Python 3.13.18 (uv-managed), Linux sandbox; databases other
than embedded file databases are NOT available and are never contacted.

| Check | Result |
|---|---|
| `uv run pytest -q` (BEFORE refactor) | 1333 passed, 34 skipped, **1 failed** (`tests/test_ai_quality_config.py::test_save_appended_rule_passes_engine_validation_and_keeps_everything` - pre-existing; see below) |
| `uv run pytest -q` (AFTER refactor) | **1310 passed, 34 skipped, 0 failed** |
| `uv run python etl.py --help` | works (same commands) |
| `uv run python etl.py validate-config --config config.yaml` | "Configuration is valid." |
| `etl.py validate-config --config examples/university_dw/university_dw.yaml` | "Configuration is valid." (with the example's documented DSN/Mongo env vars set to placeholders) |
| Streamlit startup smoke test (`streamlit run app.py`, headless) | HTTP 200, no errors in the log |
| Interface pages (`streamlit.testing.v1.AppTest` suite) | all pass; `build_pages()` returns exactly 7 generic pages |

Skipped tests (34): the live PostgreSQL integration tests
(`test_refresh_integration.py`, `test_postgres_source_integration.py`,
`test_postgres_target_schema.py`, parts of `test_upsert.py`) require
`SMARTETL_TEST_POSTGRES_DSN` pointing at a dedicated test database. This
sandbox has no external database and no credentials; per the project rules
no real database was contacted. These tests were not deleted and are
unaffected by the refactor (their offline SQLite/DuckDB counterparts all
pass).

### The pre-existing failure and its fix

`test_save_appended_rule_passes_engine_validation_and_keeps_everything`
failed BEFORE the refactor (with the uploaded archive as-is): it asserted
`saved["ai"]["enabled"] is True`, which only holds when the developer's
LOCAL `config.yaml` has AI enabled. The shipped default configuration keeps
AI disabled (`ai.enabled: false` - a requirement), so the assertion is wrong
for any fresh checkout. The test's intent is that the AI section round-trips
UNCHANGED through a save. The fix keeps the whole test and asserts exactly
that: `assert saved["ai"] == original_ai` (the AI section captured from the
document before the save). This is a test correction, not a deletion, and it
does not weaken the tested guarantee.

## 6. How to navigate and extend the refactored project

**Find things**

- Engine behaviour (extraction, transforms, loading, batch, flows):
  `core/engine/` - start at `execution.py` (`run`), then follow the
  module docstrings. Configuration validation lives alone in
  `core/engine/validation.py`.
- Configuration editing (programmatically or via the interface):
  `core/configuration/` - `document_io.save_config` is the ONLY writer.
- Connectors: `connectors/sources/` + `connectors/destinations/`;
  registration in `connectors/registry.py`.
- Transformations: `transformations/registry.py` (decorator-registered).
- Interface: `ui/app.py` (navigation) -> `ui/pages/<page>.py`;
  shared behaviour lives in `ui/services/` and `ui/components/`; page state
  lives in `ui/state.py`.
- AI (optional): `ai/` - validated suggestions only, human approval required.

**Extend**

- Add a connector: implement the contract in
  `connectors/sources/<type>_source.py` (or `destinations/`), register it in
  `connectors/registry.py`, define its option validation, add tests. Nothing
  else changes - the engine, the CLI and the pages discover it through the
  registries.
- Add a transformation: implement + decorate with `@register_transform(...)`
  in `transformations/registry.py`, add tests.
- Add a page: create `ui/pages/<name>.py`, wire it in `ui/app.py`
  (`build_pages`), re-export the render function in the `app.py` facade if
  tests should reach it as `app.<name>`.
- Extend the engine: add a focused module under `core/engine/` and import it
  from `execution.py`/`cli.py`; keep `etl.py` the compatibility facade.

**Layering rules (enforced by convention, verified by imports)**

- `core/`, `connectors/`, `transformations/`, `profiling/`, `ai/` NEVER
  import `app.py` / `ui/`.
- `core/` does not import the `etl.py` facade (except
  `core/configuration/document_io.py`, which validates through
  `etl.validate_config` - the same validator the engine and CLI use; `etl`
  does not import `core.configuration`, so there is no cycle).
- Interface modules may import `etl` / `config_service` facades (dynamic
  attribute access), never the reverse.

## 7. Deliberate non-changes (scope discipline)

- No new connectors, AI providers or ETL features.
- No interface redesign - same pages, same theme, same behaviour.
- No plugin contracts yet (Phase 3), no new interface (Phase 4).
- `profiling/` stays one package: it already separates statistics, the
  profiler, the quality engine (rules/execution), results and reports; its
  public API (`from profiling import ...`) is used by the engine, the CLI
  and the interface and is unchanged.
- The `state/watermarks.json` and `logs/etl.log` formats are unchanged.

## 8. Phase 2.1 corrections (import cleanup review)

A follow-up review pass (Phase 2.1) tightened the Phase 2 result without
changing any behaviour:

- **Dead imports removed.** The large import blocks copied from the old
  monolithic files were pruned to what each module actually uses: 974
  unused imports removed across `core/engine/`, `core/configuration/`,
  `core/recovery/retry.py`, `transformations/registry.py`, `ui/` (found
  with pyflakes; each removal cross-checked against every re-export shim,
  facade and test patch target). No extraction, transformation, loading,
  connector or configuration behaviour changed.
- **Imports kept on purpose (documented contracts).** Eleven flagged
  imports remain intentionally: the eight top-level names that the twelve
  `connectors.*` compatibility shims re-export from the implementation
  modules (`typing.Any`, `DEFAULT_LOAD_MODE`, `normalize_key_columns`,
  `normalize_string_columns`, `Decimal`, `re`, `inspect_database_tables`,
  `check_database_connection`), the two registry getters re-exported by
  `transformations/registry.py` (`get_source_connector`,
  `get_destination_connector` - documented re-export for existing callers),
  and `TransformationResult` re-exported by the `app.py` facade from
  `ui/pages/ai_transformation.py`.
- **Environment-initialization order fixed in `ui/app.py`.**
  `ensure_project_env()` / `load_project_env()` now run BEFORE the
  interface pages are imported (the pages import the shared engine and
  connectors). The supported entry point stays the root `app.py` facade,
  which already had the correct order (asserted by
  `tests/test_env_loading.py`).
- **Documentation corrected.** The claim that the University DW example is
  "inspected through the same generic pages" was misleading: the example is
  fully usable through the generic engine and CLI, while loading an
  arbitrary configuration file from the Streamlit interface is FUTURE
  interface-phase work (the UI still uses the fixed default
  `config.yaml` path).

Test results after Phase 2.1: `uv run pytest -q` -> 1310 passed, 34
skipped, 0 failed (identical to the Phase 2 result); CLI checks and the
Streamlit startup smoke test pass unchanged.
