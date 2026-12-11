"""Configuration-management service - thin compatibility facade.

Phase 2 architecture refactor: the configuration service used to be one
1,300-line module. It now lives in the ``core.configuration`` package with
one clear responsibility per module:

- ``core.configuration.document_io`` - round-trip YAML I/O, validation,
  backups and atomic saves
- ``core.configuration.common``      - shared document helpers
- ``core.configuration.targets``     - destination management
- ``core.configuration.sources``     - source management
- ``core.configuration.flows``       - Multi-Flow management
- ``core.configuration.sections``    - transforms / quality / execution / AI

This facade re-exports the whole public API, so EVERY existing caller
(``import config_service`` in the interface and the tests) keeps working
unchanged. The YAML configuration format, the backup behaviour and all
current capabilities are preserved. New code should import from
``core.configuration``.
"""

from __future__ import annotations

from core.configuration.common import (_as_commented_mapping,
                                        _harvest_trailing_comments,
                                        _pipeline_of)
from core.configuration.document_io import (BACKUP_DIR_NAME, _new_yaml,
                                             atomic_write_text,
                                             backup_config, dump_document,
                                             load_document, save_config,
                                             validate_document,
                                             validate_yaml_text)
from core.configuration.targets import (_TARGET_ORDER_FIRST,
                                         _as_target_mapping,
                                         _legacy_targets_format, add_target,
                                         find_target_index, get_target,
                                         get_targets, remove_target,
                                         set_target,
                                         set_target_column_mapping,
                                         set_targets, update_target,
                                         uses_targets_list)
from core.configuration.sources import (_as_source_mapping,
                                         _ensure_unique_source_name,
                                         add_source, find_source_index,
                                         get_sources, remove_source,
                                         update_source,
                                         update_source_incremental)
from core.configuration.flows import (_FLOW_ORDER, _FLOW_PIPELINE_KEYS,
                                      _as_flow_mapping,
                                      _ensure_unique_flow_source_name,
                                      _flow_map_of, _legacy_flow_of,
                                      _suffix_destination_entry,
                                      add_flow, add_flow_source,
                                      add_flow_target, duplicate_flow,
                                      find_flow_index,
                                      find_flow_source_index,
                                      find_flow_target_index, get_flow,
                                      get_flow_execution,
                                      get_flow_transforms, get_flows,
                                      remove_flow, remove_flow_source,
                                      remove_flow_target, rename_flow,
                                      set_flow_execution,
                                      set_flow_target_column_mapping,
                                      set_flow_transforms, update_flow,
                                      update_flow_source,
                                      update_flow_source_incremental,
                                      update_flow_target, uses_flows,
                                      flow_sources, flow_targets)
from core.configuration.sections import (_AI_SECTION_ORDER,
                                          _EXECUTION_ORDER,
                                          _QUALITY_CHECK_ORDER,
                                          _as_quality_check_mapping, get_ai,
                                          get_execution, get_quality,
                                          get_quality_checks, get_transforms,
                                          set_ai, set_execution,
                                          set_quality_checks, set_transforms,
                                          update_provider)

# Re-exported for callers that catch configuration errors from the service
# (historical attribute of this module - same object as connectors.base).
from connectors.base import ConfigError  # noqa: E402  (re-export)
