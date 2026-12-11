"""SmartETL Streamlit interface - thin compatibility facade over ``ui/``.

Phase 2 architecture refactor: the interface used to be one 8,000-line
module (``app.py``). It is now a package with one responsibility per
module:

- ``ui.app``              - entry point: navigation and page wiring
- ``ui.state``            - Streamlit session state (incl. CONFIG_PATH)
- ``ui.theme``            - dark theme CSS and status chip styling
- ``ui.components``       - reusable widgets (flow strip, cards, chips)
- ``ui.services``         - execution, display, forms, explorers,
  quality widgets - all shared, all reuse the ONE shared engine
- ``ui/pages``            - one module per navigation page

The dedicated University DW dashboard module was removed in this phase;
the University Data Warehouse example lives on as a normal multi-flow
example project under ``examples/university_dw`` and stays fully usable
through the generic pages.

This facade re-exports the whole interface API, so ``import app`` keeps
working unchanged (tests and integrations included); attributes assigned
on ``app`` are forwarded to the owning module. The interface still
contains no independent ETL engine - everything goes through ``etl.run``
and the shared configuration service.

Start the interface with ``uv run streamlit run app.py``.
"""

from __future__ import annotations

import html as _html
import itertools
import json
import re
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

import pandas as pd
import streamlit as st
# Altair ships with Streamlit (declared transitive dependency) and is used for
# the rule pass/fail chart, which needs one color per status *category*:
# st.bar_chart() can only color one series per DataFrame column.
import altair as alt

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Runtime environment configuration: .env at the project root is created
# when missing (placeholder credentials) and loaded before any module that
# reads MYSQL_DSN / POSTGRES_DSN is imported or executed. Exported
# variables keep precedence (override=False); no credential value is ever
# printed or logged.
from core.environment import ensure_project_env, load_project_env

ensure_project_env()
load_project_env()

import etl  # noqa: E402  (imported only after .env has been loaded)
import config_service  # noqa: E402  (shared configuration service)
from connectors import (DESTINATION_CONNECTORS, SOURCE_CONNECTORS,
                        get_destination_connector,
                        get_source_connector)  # noqa: E402
from connectors.base import FORM_FIELD_KINDS  # noqa: E402
from connectors.database import sanitize_error_text  # noqa: E402
from connectors.mysql_source import source_tables_from_query  # noqa: E402
from profiling import report_to_json, report_to_markdown  # noqa: E402
from state_store import WatermarkStore  # noqa: E402  (watermark state)

from ui.components.multiflow import (  # noqa: F401
    render_multi_flow_cards,
    render_multi_flow_metrics,
    render_multi_flow_overview,
    render_multi_flow_run_control,
)
from ui.components.widgets import (  # noqa: F401
    _KV_ROW,
    _STATUS_CHIP_HTML,
    _aggregate,
    _arrow,
    _destination_card_rows,
    _file_availability,
    _format_scalar,
    _inline,
    _node,
    _on_confirmation_change,
    _resolved_state_path,
    _source_card_rows,
    _source_preview,
    config_read_error,
    kv_grid,
    page_header,
    render_final_output,
    render_flow_strip,
    render_metrics,
    render_result_summary,
    render_run_control,
    render_sources,
    render_transforms,
    section_label,
    status_chip,
)
from ui.pages.ai_mapping import (  # noqa: F401
    ASM_COMBINED,
    ASM_TRANSFORMED,
    _asm_build_payload,
    _asm_dataset_options,
    _asm_destination_key,
    _asm_existing_mapping,
    _asm_inspect_destination,
    _asm_load_source_dataset,
    _asm_profile_for,
    _asm_source_dtypes,
    _asm_status_kind,
    _asm_status_label,
    destination_module,
    render_ai_schema_mapping_page,
    request_module,
    source_module,
    validate_final_mapping,
)
from ui.pages.ai_settings import (  # noqa: F401
    _AI_STATUS_WORDS,
    _AI_TEST_WORDS,
    _StructuredTestPayload,
    _ai_provider_card,
    _ai_service,
    _remove_provider_key,
    _save_ai_settings,
    _save_provider_key,
    render_ai_settings_page,
)
from ui.pages.ai_transformation import (  # noqa: F401
    TransformationAssistantService,
    TransformationResult,
    _ata_dataset_options,
    _ata_load_source_dataset,
    _ata_profile_for,
    _ata_status_kind,
    _ata_status_label,
    _ata_step_label,
    render_ai_transformation_page,
    state_decision,
    transform_preview,
    transform_registry,
    transform_request,
    transform_validation,
)
from ui.pages.connections import (  # noqa: E401
    build_entry_from_form,
    initial_form_values,
    render_connections_page,
    split_config_fields,
    supports_connection_test,
    supports_source_preview,
)
from ui.pages.flow_editor import (  # noqa: E401
    render_flow_editor_page,
)
from ui.pages.overview import render_overview_page  # noqa: E401,F401
from ui.pages.pipeline_config import (  # noqa: F401
    render_flow_manager,
    render_flow_transforms_editor,
    render_pipeline_config_page,
)
from ui.pages.project_settings import (  # noqa: F401
    render_project_settings_page,
)
from ui.pages.quality import (  # noqa: F401
    AQA_DECISION_OPTIONS,
    AQA_DECISION_VALUES,
    AQA_PRIORITY_CHIP,
    AQA_PRIORITY_LABEL,
    QualityAssistantService,
    _aqa_decision_for,
    _aqa_record_decision,
    _aqa_render_finding,
    _aqa_reset_analysis,
    _aqa_stage_and_label,
    quality_history,
    quality_request,
    quality_validation,
    render_data_quality_page,
    render_quality_ai_assistant,
)
from ui.pages.runs_activity import (  # noqa: F401
    MAX_ACTIVITY_ENTRIES,
    record_finished_runs,
    render_activity_section,
    render_runs_activity_page,
)
from ui.services.display import (  # noqa: F401
    DESTINATION_LABELS,
    LOAD_MODE_LABELS,
    SOURCE_EXPLANATIONS,
    SOURCE_LABELS,
    TRANSFORM_HELP,
    UNKNOWN_TRANSFORM,
    _MAPPING_PATTERN,
    _columns_text,
    _env_var_name,
    _quality_rules_count,
    _transform_detail,
    configured_flow_names,
    csv_source_info,
    describe_config,
    describe_event,
    describe_flow,
    describe_target_summary,
    destructive_flow_targets,
    etl_source_tables,
    event_line,
    flow_raw_sections,
    format_column_list,
    format_column_mapping,
    is_multi_flow,
    mysql_source_dsn,
    parse_column_list_text,
    parse_column_mapping_text,
    parse_database_name,
    proposed_target_changes,
    raw_flows_of,
    sanitize_error,
    transform_display,
)
from ui.services.execution import (  # noqa: F401
    _mark_running_flows_failed,
    _progress_for_event,
    _progress_total_units,
    execute_pipeline,
    progress_value_placeholder,
    run_flows_live,
    run_pipeline_live,
)
from ui.services.explorers import (  # noqa: F401
    SOURCE_EXPLORERS,
    _FILE_EXTRA_LABELS,
    _cached_database_inspection,
    _cached_table_details,
    _dsn_variable_name,
    _explorer_resource,
    _raw_configured_source,
    render_database_explorer,
    render_file_explorer,
    render_mongodb_explorer,
)
from ui.services.forms import (  # noqa: F401
    DEST_FORM_PREFIX,
    SRC_NEW_FORM_PREFIX,
    SRC_REMOVE_CONFIRM_PREFIX,
    SRC_SAVE_CONFIRM_PREFIX,
    _mask_source_config,
    _mask_target_config,
    _render_connector_fields,
    _save_configuration,
    _test_destination_availability,
    _test_source_availability,
    build_source_from_form,
    build_target_from_form,
    form_initial_values,
)
from ui.services.quality_widgets import (  # noqa: F401
    DQ_COMBINED,
    DQ_ISSUE_LABELS,
    DQ_SEVERITY_CHIP,
    DQ_SEVERITY_LABEL,
    DQ_STATUS_COLORS,
    DQ_STATUS_ORDER,
    DQ_TRANSFORMED,
    _dq_column_frame,
    _dq_dataset_options,
    _dq_finding_counts,
    _dq_selected_profile,
    _dq_severity_chip,
    _dq_status_chart_data,
    render_quality_charts,
    render_quality_column_table,
    render_quality_comparison,
    render_quality_export,
    render_quality_issues,
    render_quality_overview,
    render_quality_rules,
    run_data_profiling,
)
from ui.state import (  # noqa: F401
    AQA_STATE_KEY,
    ACTIVE_CONFIG_KEY,
    CONFIG_DEPENDENT_STATE_KEYS,
    CONFIG_PATH,
    DQ_STATE_KEY,
    MF_STATE_KEY,
    PROJECT_ROOT,
    RA_STATE_KEY,
    ProgressCallback,
    STATE_KEY,
    _mark_in_progress_load_failed,
    _register_flows,
    _sync_load_from_destinations,
    active_config_path,
    apply_event,
    get_activity_state,
    get_mapping_state,
    get_multi_flow_state,
    get_quality_ai_state,
    get_quality_state,
    get_state,
    get_transformation_state,
    new_activity_state,
    new_mapping_state,
    new_multi_flow_state,
    new_quality_ai_state,
    new_quality_state,
    new_state,
    new_transformation_state,
    reset_project_context,
    set_active_config_path,
)
from ui.theme import (  # noqa: F401
    CHIP_LABELS,
    CSS,
    EMOJI_PATTERN,
    STATUS_COLORS,
    STATUS_WORDS,
    VALID_STATUSES,
    _status_class,
    contains_emoji,
)
from ui.app import active_config_label, build_pages, main  # noqa: F401

# --------------------------------------------------------------------------- #
# Attribute forwarding
# --------------------------------------------------------------------------- #
# ``app`` used to be one module; tests and integrations patch attributes on
# it (``app.CONFIG_PATH = ...``). Assignments are forwarded to the module
# that owns the name now, so those integrations keep working while the
# interface stays modular.

_FORWARD: dict = {}
for _mod_path, _names in (
        ("ui.theme", ("CHIP_LABELS", "STATUS_COLORS", "STATUS_WORDS", "VALID_STATUSES", "CSS", "EMOJI_PATTERN", "_status_class", "contains_emoji")),
        ("ui.state", ("STATE_KEY", "MF_STATE_KEY", "DQ_STATE_KEY", "AQA_STATE_KEY", "RA_STATE_KEY", "ACTIVE_CONFIG_KEY", "CONFIG_DEPENDENT_STATE_KEYS", "PROJECT_ROOT", "CONFIG_PATH", "ProgressCallback", "active_config_path", "set_active_config_path", "reset_project_context", "new_state", "get_state", "_sync_load_from_destinations", "apply_event", "_mark_in_progress_load_failed", "new_multi_flow_state", "get_multi_flow_state", "_register_flows", "new_activity_state", "get_activity_state", "new_quality_state", "get_quality_state", "new_quality_ai_state", "get_quality_ai_state", "new_mapping_state", "get_mapping_state", "new_transformation_state", "get_transformation_state")),
        ("ui.services.display", ("sanitize_error", "parse_database_name", "mysql_source_dsn", "etl_source_tables", "csv_source_info", "_columns_text", "_transform_detail", "transform_display", "describe_config", "parse_column_mapping_text", "format_column_mapping", "_env_var_name", "_MAPPING_PATTERN", "format_column_list", "parse_column_list_text", "describe_target_summary", "proposed_target_changes", "describe_event", "event_line", "raw_flows_of", "is_multi_flow", "configured_flow_names", "flow_raw_sections", "describe_flow", "destructive_flow_targets", "_quality_rules_count", "TRANSFORM_HELP", "UNKNOWN_TRANSFORM", "SOURCE_LABELS", "SOURCE_EXPLANATIONS", "DESTINATION_LABELS", "LOAD_MODE_LABELS")),
        ("ui.services.forms", ("form_initial_values", "build_target_from_form", "build_source_from_form", "_render_connector_fields", "_mask_source_config", "_mask_target_config", "_test_destination_availability", "_test_source_availability", "_save_configuration", "DEST_FORM_PREFIX", "SRC_NEW_FORM_PREFIX", "SRC_REMOVE_CONFIRM_PREFIX", "SRC_SAVE_CONFIRM_PREFIX")),
        ("ui.services.execution", ("execute_pipeline", "_progress_total_units", "_progress_for_event", "run_pipeline_live", "run_flows_live", "progress_value_placeholder", "_mark_running_flows_failed")),
        ("ui.services.explorers", ("_cached_database_inspection", "_cached_table_details", "_dsn_variable_name", "_explorer_resource", "render_database_explorer", "render_file_explorer", "_raw_configured_source", "render_mongodb_explorer", "_FILE_EXTRA_LABELS", "SOURCE_EXPLORERS")),
        ("ui.services.quality_widgets", ("_dq_severity_chip", "_dq_dataset_options", "_dq_selected_profile", "_dq_column_frame", "_dq_finding_counts", "render_quality_overview", "render_quality_column_table", "render_quality_issues", "render_quality_rules", "_dq_status_chart_data", "render_quality_charts", "render_quality_comparison", "render_quality_export", "run_data_profiling", "DQ_COMBINED", "DQ_TRANSFORMED", "DQ_SEVERITY_CHIP", "DQ_SEVERITY_LABEL", "DQ_ISSUE_LABELS", "DQ_STATUS_ORDER", "DQ_STATUS_COLORS")),
        ("ui.components.widgets", ("section_label", "config_read_error", "status_chip", "_inline", "page_header", "kv_grid", "render_metrics", "_node", "_arrow", "_aggregate", "render_flow_strip", "_resolved_state_path", "_format_scalar", "render_result_summary", "_source_preview", "_file_availability", "_source_card_rows", "render_sources", "render_transforms", "_destination_card_rows", "render_final_output", "_on_confirmation_change", "render_run_control", "_KV_ROW", "_STATUS_CHIP_HTML")),
        ("ui.components.multiflow", ("render_multi_flow_metrics", "render_multi_flow_cards", "render_multi_flow_overview", "render_multi_flow_run_control")),
        ("ui.pages.overview", ("render_overview_page")),
        ("ui.pages.connections", ("render_connections_page", "supports_connection_test", "supports_source_preview", "initial_form_values", "build_entry_from_form", "split_config_fields")),
        ("ui.pages.flow_editor", ("render_flow_editor_page", "render_flow_management", "render_source_stage", "render_transformation_stage", "render_destination_stage", "render_execution_stage", "_batch_unsafe_steps", "_params_from_form", "_yaml_scalar", "_scope_for", "_transformation_metadata", "_component_errors", "_build_execution_values", "_flow_rows")),
        ("ui.pages.quality", ("render_data_quality_page", "_aqa_reset_analysis", "_aqa_stage_and_label", "_aqa_decision_for", "_aqa_record_decision", "_aqa_render_finding", "render_quality_ai_assistant", "AQA_PRIORITY_CHIP", "AQA_PRIORITY_LABEL", "AQA_DECISION_OPTIONS", "AQA_DECISION_VALUES", "quality_request", "quality_validation", "quality_history", "QualityAssistantService")),
        ("ui.pages.runs_activity", ("render_runs_activity_page", "render_activity_section", "record_finished_runs", "MAX_ACTIVITY_ENTRIES")),
        ("ui.pages.pipeline_config", ("render_flow_manager", "render_flow_transforms_editor", "render_pipeline_config_page")),
        ("ui.pages.project_settings", ("render_project_settings_page",)),
        ("ui.pages.ai_mapping", ("_asm_dataset_options", "_asm_profile_for", "_asm_load_source_dataset", "_asm_destination_key", "_asm_inspect_destination", "_asm_existing_mapping", "_asm_build_payload", "_asm_source_dtypes", "_asm_status_label", "_asm_status_kind", "render_ai_schema_mapping_page", "ASM_TRANSFORMED", "ASM_COMBINED", "source_module", "destination_module", "request_module", "validate_final_mapping")),
        ("ui.pages.ai_transformation", ("_ata_dataset_options", "_ata_profile_for", "_ata_load_source_dataset", "_ata_status_label", "state_decision", "_ata_status_kind", "_ata_step_label", "render_ai_transformation_page", "TransformationAssistantService", "TransformationResult", "transform_registry", "transform_request", "transform_validation", "transform_preview")),
        ("ui.pages.ai_settings", ("_ai_service", "_save_ai_settings", "_save_provider_key", "_remove_provider_key", "_ai_provider_card", "render_ai_settings_page", "_AI_STATUS_WORDS", "_AI_TEST_WORDS", "_StructuredTestPayload")),
        ("ui.app", ("build_pages", "main", "active_config_label", "etl", "config_service", "ensure_project_env", "load_project_env")),
        ("ui.services.registry", ("get_source_connector", "get_destination_connector")),
        ("ui.app", ("build_pages", "main")),
):
    _module = __import__(_mod_path, fromlist=["__name__"])
    for _name in _names:
        _FORWARD[_name] = _module


class _FacadeModule(type(sys)):
    """Module class that forwards attribute assignments to the owner."""

    def __setattr__(self, attr, value):
        super().__setattr__(attr, value)
        owner = _FORWARD.get(attr)
        if owner is not None:
            setattr(owner, attr, value)


sys.modules[__name__].__class__ = _FacadeModule


if __name__ == "__main__":
    main()
