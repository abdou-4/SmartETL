"""SmartETL engine - thin compatibility facade over the ``core.engine`` package.

Phase 2 architecture refactor: this file used to contain the whole ETL
engine. It is now a thin entry point that re-exports the public API of the
engine modules, so EVERY existing caller keeps working unchanged:

    import etl
    etl.run(config_path, progress=...)          # -> core.engine.execution
    etl.validate_config(config, path)           # -> core.engine.validation
    etl.apply_transforms(frame, steps)          # -> transformations.registry

The engine responsibilities now live in dedicated modules (one
responsibility per module):

- ``core.engine.settings``         - settings + registry-derived constants
- ``core.engine.events``           - progress-callback plumbing
- ``core.engine.logging_setup``    - logs/etl.log + console logging
- ``core.engine.config_loading``   - YAML loading + ``${VAR}`` expansion
- ``core.engine.validation``       - the ONE authoritative config validator
- ``core.engine.extraction``       - source extraction + watermark helpers
- ``core.engine.quality_gate``     - pre-load quality gate
- ``core.engine.load_modes``       - loading modes + confirmations
- ``core.engine.execution``        - run / batch / multi-flow engine
- ``core.engine.profiling_runner`` - profiling / quality-check / dry-run
- ``core.engine.reporting``        - terminal rendering
- ``core.engine.cli``              - the CLI (``python etl.py ...``)
- ``transformations.registry``     - configurable transformations

There is still exactly ONE engine. The CLI entry point behaves exactly as
before; attributes assigned on ``etl`` (the historical integration and
test-patching pattern) are forwarded to the module that owns the name.

Command line interface (unchanged)
----------------------------------
    uv run python etl.py run --config config.yaml              # run the pipeline
    uv run python etl.py validate-config --config config.yaml  # check the config only
"""

from __future__ import annotations

import sys as _sys
from types import ModuleType as _ModuleType

# --------------------------------------------------------------------------- #
# Engine public API (re-exported unchanged)
# --------------------------------------------------------------------------- #

from core.engine.settings import (DEFAULT_BATCH_SIZE, DEFAULT_LOAD_MODE,
                                  DEFAULT_STATE_PATH, LOG_DIR, LOG_FILE,
                                  PREVIEW_ROWS, PROJECT_ROOT,
                                  SUPPORTED_LOAD_MODES,
                                  SUPPORTED_SOURCE_TYPES,
                                  SUPPORTED_TARGET_TYPES,
                                  _FILE_PATH_DESTINATION_TYPES,
                                  _FILE_PATH_SOURCE_TYPES)
from core.engine.events import ProgressCallback, _emit
from core.engine.logging_setup import log, setup_logging
from core.engine.config_loading import _ENV_PATTERN, _expand_env, load_config
from core.engine.validation import (_FLOW_ALLOWED_KEYS, _FLOW_LEGACY_KEYS,
                                    _analysis_pipeline_view,
                                    _destination_identity,
                                    _normalized_execution,
                                    _normalized_file_path, _normalized_flow,
                                    _pipeline_targets, _select_flows,
                                    _reject_cross_flow_duplicate_destinations,
                                    _reject_duplicate_destinations,
                                    _reject_flow_execution,
                                    _reject_source_destination_file_collision,
                                    _target_label, _validate_destination_entry,
                                    _validate_execution, _validate_flow,
                                    _validate_flow_destinations,
                                    _validate_flows_pipeline,
                                    _validate_single_destination,
                                    _validate_source_entries,
                                    _validate_transforms, validate_config)
from core.engine.extraction import (_extract_source, _flow_state_key,
                                    _incremental_sources,
                                    _max_watermark_value,
                                    _open_watermark_store,
                                    _watermark_before, flow_state_key)
from core.engine.quality_gate import (QualityGateError, _evaluate_quality,
                                      _quality_enforcement_error,
                                      _quality_rules_of, _quality_section,
                                      _run_quality_gate)
from core.engine.load_modes import (check_overwrite_confirmation,
                                    check_refresh_confirmation,
                                    resolve_load_mode)
from core.engine.execution import (_execute_single_flow, _execution_summary,
                                   _flow_batch_settings, _flow_progress,
                                   _run_batch, _run_flows, _run_full, run)
from core.engine.profiling_runner import (PROFILE_REPORT_FORMATS,
                                          PROFILE_STAGES,
                                          QUALITY_CHECK_STAGES,
                                          _extract_all_for_profiling,
                                          _extract_for_profiling,
                                          extract_for_dry_run,
                                          inspect_source, profile_pipeline,
                                          quality_check_pipeline)
from core.engine.reporting import (_append_pipeline_description,
                                   _describe_config, _print_multi_flow_summary,
                                   _print_profile_summary,
                                   _print_quality_results,
                                   _print_source_inspection, _print_summary,
                                   _safe_display)
from core.engine.cli import build_parser, main

# Transformations (own top-level package, re-exported here as before).
from transformations.registry import (BATCH_SAFE_TRANSFORMS, TRANSFORMS,
                                      _SeenKeyStore, _as_column_list,
                                      _canonical_value,
                                      _check_add_column_params,
                                      _check_columns_option,
                                      _check_deduplicate_params,
                                      _check_filter_params,
                                      _check_rename_params, _dedup_digest,
                                      _map_strings, _no_param_errors,
                                      _require_columns, add_column,
                                      apply_transforms, deduplicate, filter,
                                      lower, register_transform, rename,
                                      select_columns, trim)

# Connector architecture: resolved through the registries (Phase 3.1).
from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        get_destination_connector, get_source_connector)
from connectors.base import (ConfigError, ETLError, ExtractError, LoadError,
                             TransformError)
from connectors.csv_source import extract_csv
from connectors.database import (describe_database_table,
                                 inspect_database_tables, mask_dsn,
                                 preview_database_table,
                                 sanitize_connection_error,
                                 sanitize_error_text)
from connectors.mysql_source import extract_mysql
from connectors.postgres_target import (load_postgres, load_postgres_refresh,
                                        preview_table)

# Profiling and quality engine (pure pandas, no database access).
from profiling import (build_dataset_quality, compare_profiles,
                       compute_quality_metrics, failed_error_rules,
                       profile_dataframe, run_quality_checks, stage_rules,
                       validate_quality_section, write_quality_report_files,
                       write_report_files)

# Runtime environment configuration (.env at the project root).
from core.environment import ensure_project_env, load_project_env

# Bounded retry handling and the persistent watermark state store.
from core.recovery.retry import (RetryExhaustedError, RetryPolicy,
                                 is_transient_error, run_with_retries,
                                 validate_retry_config)
from core.state.watermarks import StateStoreError, WatermarkStore

# Optional AI section validation (dependency-free module).
from ai.config import validate_ai_section as _validate_ai_section

# --------------------------------------------------------------------------- #
# Phase 3: extensibility architecture (additive public API)
# --------------------------------------------------------------------------- #
# Unified component discovery + structured registry metadata. Existing
# callers are unaffected; the new generic interface (Phase 4) builds its
# forms from these APIs instead of inspecting modules.

from core.discovery import (COMPONENT_KINDS, UnknownComponentError,
                            available_destinations,
                            available_sources,
                            available_transformations, component_catalog,
                            component_config_schema, describe_component,
                            validate_component_config)
from connectors import (ConfigField, ConnectorMetadata,
                        get_connector, get_destination_capabilities,
                        get_destination_config_schema,
                        get_destination_metadata,
                        get_source_capabilities, get_source_config_schema,
                        get_source_metadata, list_destination_metadata,
                        list_source_metadata, validate_registrations)
from transformations.registry import (TRANSFORM_METADATA,
                                      get_transform_metadata,
                                      list_transform_metadata)

# --------------------------------------------------------------------------- #
# Attribute forwarding
# --------------------------------------------------------------------------- #
# The engine used to live in this single module, so tests and integrations
# patch attributes on it (``etl._extract_source = ...``). Assignments on this
# facade are forwarded to the module that owns the name now, so those
# integrations keep working while the engine stays modular.

_FORWARD: dict[str, ModuleType] = {}
for _mod_path, _names in (
        ("core.engine.settings",
         ("DEFAULT_BATCH_SIZE", "DEFAULT_LOAD_MODE", "DEFAULT_STATE_PATH", "LOG_DIR", "LOG_FILE", "PREVIEW_ROWS", "PROJECT_ROOT", "SUPPORTED_LOAD_MODES", "SUPPORTED_SOURCE_TYPES", "SUPPORTED_TARGET_TYPES", "_FILE_PATH_DESTINATION_TYPES", "_FILE_PATH_SOURCE_TYPES")),
        ("core.engine.events", ("ProgressCallback", "_emit")),
        ("core.engine.logging_setup", ("log", "setup_logging")),
        ("core.engine.config_loading", ("_ENV_PATTERN", "_expand_env", "load_config")),
        ("core.engine.validation",
         ("_FLOW_ALLOWED_KEYS", "_FLOW_LEGACY_KEYS", "_analysis_pipeline_view", "_destination_identity", "_normalized_execution", "_normalized_file_path", "_normalized_flow", "_pipeline_targets", "_select_flows", "_reject_cross_flow_duplicate_destinations", "_reject_duplicate_destinations", "_reject_flow_execution", "_reject_source_destination_file_collision", "_target_label", "_validate_destination_entry", "_validate_execution", "_validate_flow", "_validate_flow_destinations", "_validate_flows_pipeline", "_validate_single_destination", "_validate_source_entries", "_validate_transforms", "validate_config")),
        ("core.engine.extraction",
         ("_extract_source", "_flow_state_key", "_incremental_sources", "_max_watermark_value", "_open_watermark_store", "_watermark_before", "flow_state_key")),
        ("core.engine.quality_gate",
         ("QualityGateError", "_evaluate_quality", "_quality_enforcement_error", "_quality_rules_of", "_quality_section", "_run_quality_gate")),
        ("core.engine.load_modes", ("check_overwrite_confirmation", "check_refresh_confirmation", "resolve_load_mode")),
        ("core.engine.execution",
         ("_execute_single_flow", "_execution_summary", "_flow_batch_settings", "_flow_progress", "_run_batch", "_run_flows", "_run_full", "run")),
        ("core.engine.profiling_runner",
         ("PROFILE_REPORT_FORMATS", "PROFILE_STAGES", "QUALITY_CHECK_STAGES", "_extract_all_for_profiling", "_extract_for_profiling", "extract_for_dry_run", "inspect_source", "profile_pipeline", "quality_check_pipeline")),
        ("core.engine.reporting",
         ("_append_pipeline_description", "_describe_config", "_print_multi_flow_summary", "_print_profile_summary", "_print_quality_results", "_print_source_inspection", "_print_summary", "_safe_display")),
        ("core.engine.cli", ("build_parser", "main")),
        ("transformations.registry",
         ("BATCH_SAFE_TRANSFORMS", "TRANSFORMS", "_SeenKeyStore", "_as_column_list", "_canonical_value", "_check_add_column_params", "_check_columns_option", "_check_deduplicate_params", "_check_filter_params", "_check_rename_params", "_dedup_digest", "_map_strings", "_no_param_errors", "_require_columns", "add_column", "apply_transforms", "deduplicate", "filter", "lower", "register_transform", "rename", "select_columns", "trim")),
        ("core.environment", ("ensure_project_env", "load_project_env")),
        ("core.recovery.retry",
         ("RetryExhaustedError", "RetryPolicy", "is_transient_error", "run_with_retries", "validate_retry_config")),
        ("core.state.watermarks", ("StateStoreError", "WatermarkStore")),
):
    _module = __import__(_mod_path, fromlist=["__name__"])
    for _name in _names:
        _FORWARD[_name] = _module


class _FacadeModule(_ModuleType):
    """Module class that forwards attribute assignments to the owner."""

    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


_sys.modules[__name__].__class__ = _FacadeModule

if __name__ == "__main__":  # CLI entry point (unchanged behaviour)
    raise SystemExit(main())
